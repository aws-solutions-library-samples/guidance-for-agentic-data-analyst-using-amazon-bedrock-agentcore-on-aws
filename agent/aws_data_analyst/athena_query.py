"""Athena client of the agent: runs SQL on the dataset tables and returns pandas DataFrames.

Two engines are supported, selected by the SSM parameter /data-analyst/athena-engine (read at start-up):
  - "duckdb": Amazon Athena, powered by DuckDB. Results are streamed as Apache Arrow (GetQueryResultStream),
    so columns keep their types. SQL uses the DuckDB dialect.
  - "v3": Athena engine version 3 (Trino dialect). Results are paged with GetQueryResults, every value is text.
"""
import re
import time

import boto3
import pandas as pd
import pyarrow as pa

from aws_data_analyst.infrastructure import ATHENA_ENGINE, ATHENA_WORKGROUPS


ATHENA_CLIENT = boto3.client('athena')
GLUE_CLIENT = boto3.client('glue')
ATHENA_DATABASE = "datasets"

POLL_INTERVAL_S = 0.05      # Poll every 50 ms while a query is short...
POLL_FAST_PERIOD_S = 5      # ...then back off exponentially
POLL_MAX_INTERVAL_S = 1.0
QUERY_TIMEOUT_S = 120

# Default result format of each engine. Arrow streaming needs a workgroup with managed query results.
RESULT_FORMATS = {'duckdb': 'arrow', 'v3': 'rows'}

NUMERIC_TYPES = {'tinyint', 'smallint', 'int', 'integer', 'bigint', 'float', 'real', 'double', 'decimal'}


class DatasetQueryError(ValueError):
    """The query is invalid (unknown column, wrong value type, forbidden statement...).

    The message is shown to the agent, so it states how to fix the call.
    """


def run_athena_query(query, stats=None, engine=None, result_format=None, max_rows=None):
    """Run one SQL statement on Athena and return the result as a DataFrame.

    engine: "duckdb" or "v3" (default: the configured engine). result_format: "arrow" or "rows"
    (default: the engine's default). max_rows: read at most this many rows of the result; when the result
    has more, the DataFrame holds the first `max_rows` and `df.attrs['truncated']` is True.

    If `stats` is a dict it is filled with a latency breakdown (milliseconds, monotonic clock) plus the
    statistics reported by Athena:
        submit_ms   start_query_execution round trip
        wait_ms     polling until the query reaches a terminal state
        polls       number of get_query_execution calls
        fetch_ms    result download (get_query_result_stream, or all get_query_results pages incl. row parsing)
        convert_ms  DataFrame construction
        total_ms    submit + wait + fetch + convert
        athena_*    QueryExecution.Statistics fields (engine, queue, planning, service, total, DPU...)
    The dict is also populated (with `error`) when the query fails.
    """
    engine = engine or ATHENA_ENGINE
    result_format = result_format or RESULT_FORMATS[engine]
    if stats is None:
        stats = {}
    stats.update({'query': query, 'engine': engine, 'result_format': result_format, 'engine_version': None, 'workgroup': None})
    t_start = time.perf_counter()
    try:
        return _run_athena_query(query, stats, t_start, engine, result_format, max_rows)
    except Exception as e:
        stats['error'] = str(e)
        stats['total_ms'] = (time.perf_counter() - t_start) * 1000
        raise


def _run_athena_query(query, stats, t_start, engine, result_format, max_rows):
    response = ATHENA_CLIENT.start_query_execution(
        QueryString=query,
        QueryExecutionContext={'Database': ATHENA_DATABASE},
        WorkGroup=ATHENA_WORKGROUPS[engine],
    )
    query_execution_id = response['QueryExecutionId']
    t_submitted = time.perf_counter()
    stats['query_execution_id'] = query_execution_id
    stats['submit_ms'] = (t_submitted - t_start) * 1000

    execution, polls = _wait(query_execution_id, t_submitted)
    t_done = time.perf_counter()
    status = execution['Status']
    stats['wait_ms'] = (t_done - t_submitted) * 1000
    stats['polls'] = polls
    stats['state'] = status['State']
    stats['engine_version'] = execution.get('EngineVersion', {}).get('EffectiveEngineVersion')
    stats['workgroup'] = execution.get('WorkGroup')
    for key, value in execution.get('Statistics', {}).items():
        stats[f"athena_{key}"] = value

    if status['State'] == 'FAILED':
        reason = status.get('StateChangeReason', 'Unknown error')
        if reason.startswith('Something went wrong'):
            # DuckDB reports some type errors this way, e.g. a text column compared with a number
            reason += (" Check the column types (DESCRIBE <table>): compare text columns with quoted strings"
                       " and numeric columns with numbers.")
        raise Exception(f"Athena query failed: {reason}")
    elif status['State'] == 'CANCELLED':
        raise Exception("Athena query was cancelled")
    elif status['State'] != 'SUCCEEDED':
        ATHENA_CLIENT.stop_query_execution(QueryExecutionId=query_execution_id)
        raise Exception(f"Athena query timed out after {QUERY_TIMEOUT_S} s")

    if result_format == 'arrow':
        table, truncated, wire_bytes = _read_arrow(query_execution_id, max_rows)
        t_fetched = time.perf_counter()
        df = arrow_to_pandas(table)
        stats['pages'] = 1
        stats['result_wire_bytes'] = wire_bytes
    else:
        columns, data, truncated, pages = _read_rows(query_execution_id, max_rows)
        t_fetched = time.perf_counter()
        df = pd.DataFrame(data, columns=columns)
        stats['pages'] = pages
    t_converted = time.perf_counter()
    df.attrs['truncated'] = truncated
    stats['fetch_ms'] = (t_fetched - t_done) * 1000
    stats['convert_ms'] = (t_converted - t_fetched) * 1000
    stats['rows'] = len(df)
    stats['columns'] = len(df.columns)
    stats['truncated'] = truncated
    stats['total_ms'] = (t_converted - t_start) * 1000
    return df


def _wait(query_execution_id, t_submitted):
    """Poll until the query reaches a terminal state or the timeout expires. Returns (QueryExecution, polls)."""
    interval, polls = POLL_INTERVAL_S, 0
    while True:
        execution = ATHENA_CLIENT.get_query_execution(QueryExecutionId=query_execution_id)['QueryExecution']
        polls += 1
        elapsed = time.perf_counter() - t_submitted
        if execution['Status']['State'] in ('SUCCEEDED', 'FAILED', 'CANCELLED') or elapsed > QUERY_TIMEOUT_S:
            return execution, polls
        if elapsed > POLL_FAST_PERIOD_S:
            interval = min(interval * 1.5, POLL_MAX_INTERVAL_S)
        time.sleep(interval)


def _read_arrow(query_execution_id, max_rows):
    """Read the result as an Arrow table, stopping after `max_rows` rows. Returns (table, truncated, bytes read)."""
    body = ATHENA_CLIENT.get_query_result_stream(QueryExecutionId=query_execution_id)['Body']
    try:
        reader = pa.ipc.open_stream(body)
        batches, rows, truncated = [], 0, False
        for batch in reader:
            if max_rows is not None and rows + batch.num_rows > max_rows:
                batches.append(batch.slice(0, max_rows - rows))
                truncated = True
                break
            batches.append(batch)
            rows += batch.num_rows
        table = pa.Table.from_batches(batches, schema=reader.schema)
        wire_bytes = getattr(body, '_amount_read', None)
    finally:
        body.close()
    return table, truncated, wire_bytes


def _read_rows(query_execution_id, max_rows):
    """Page through GetQueryResults (every value is text). Returns (columns, rows, truncated, pages)."""
    kwargs, pages, data, columns = {'QueryExecutionId': query_execution_id}, 0, [], None
    while True:
        response = ATHENA_CLIENT.get_query_results(**kwargs)
        pages += 1
        rows = response['ResultSet']['Rows']
        if columns is None:
            # The first row of the first page is the header
            columns = [c['Name'] for c in response['ResultSet']['ResultSetMetadata']['ColumnInfo']]
            rows = rows[1:]
        data.extend([col.get('VarCharValue') for col in row['Data']] for row in rows)
        if max_rows is not None and len(data) > max_rows:
            return columns, data[:max_rows], True, pages
        if 'NextToken' not in response:
            return columns, data, False, pages
        kwargs['NextToken'] = response['NextToken']


def arrow_to_pandas(table):
    """Arrow table -> DataFrame with plain numeric dtypes.

    DuckDB returns SUM() of integers as HUGEINT (Arrow decimal128(38, 0)) and fixed-point numbers as
    decimals: pandas would hold them as Python Decimal objects, so they become int64 or float64.
    """
    columns = []
    for field, column in zip(table.schema, table.columns):
        if pa.types.is_decimal(field.type):
            if field.type.scale == 0 and _fits_int64(column):
                column = column.cast(pa.int64())
            else:
                column = column.cast(pa.float64(), safe=False)
        columns.append(column)
    return pa.Table.from_arrays(columns, names=table.column_names).to_pandas()


def _fits_int64(column):
    import pyarrow.compute as pc
    if column.null_count == len(column):
        return True
    bounds = pc.min_max(column)
    limit = 2 ** 63 - 1
    return -limit <= int(bounds['min'].as_py()) and int(bounds['max'].as_py()) <= limit


# ---------------------------------------------------------------- Free-form SQL from the agent
READ_ONLY_STATEMENTS = ('select', 'with', 'from', 'values', 'describe', 'summarize', 'show', 'explain', 'pivot', 'unpivot')
# Reading files by S3 path bypasses the Glue catalog (and runs on a single DuckDB worker): only tables are allowed
FORBIDDEN_SQL = re.compile(r"""s3://|\b(read_\w+|parquet_scan|iceberg_scan|delta_scan|glob)\s*\(""", re.IGNORECASE)


def _strip_comments_and_literals(sql):
    """Replace string literals, quoted identifiers and comments by placeholders, keeping the SQL structure."""
    return re.sub(r"'(?:[^']|'')*'|\"(?:[^\"]|\"\")*\"|--[^\n]*|/\*.*?\*/", " _ ", sql, flags=re.DOTALL)


def validate_sql(sql):
    """Reject anything but one read-only statement on catalog tables. Returns the statement without a final ';'."""
    sql = sql.strip().rstrip(';').strip()
    skeleton = _strip_comments_and_literals(sql)
    if not skeleton.strip():
        raise DatasetQueryError("Empty SQL statement.")
    if ';' in skeleton:
        raise DatasetQueryError("Only one SQL statement per call is allowed: run each statement separately.")
    first = skeleton.split(None, 1)[0].lower().lstrip('(')
    if first not in READ_ONLY_STATEMENTS:
        raise DatasetQueryError(f"Only read-only statements are allowed ({', '.join(s.upper() for s in READ_ONLY_STATEMENTS)}).")
    if FORBIDDEN_SQL.search(sql):
        raise DatasetQueryError("Query the dataset tables by name (dataset_<namespace>_<id>): reading files or S3 paths is not allowed.")
    return sql


def run_sql(sql, max_rows=None, stats=None):
    """Run a read-only SQL statement written by the agent (validated first)."""
    return run_athena_query(validate_sql(sql), stats=stats, max_rows=max_rows)


# ---------------------------------------------------------------- Structured dataset queries
_SCHEMAS = {}


def table_name_of(dataset_id):
    try:
        namespace, ds_id = dataset_id.split('.', 1)
    except ValueError:
        raise DatasetQueryError(f"Invalid Dataset-ID '{dataset_id}': expected '<namespace>.<id>', e.g. 'ons.cpih01'.") from None
    return f"dataset_{namespace}_{ds_id.replace('-', '_').replace('.', '_')}".lower()


def table_schema(table_name):
    """Column name (lower case) -> Glue type of a dataset table. Cached: datasets are immutable once uploaded."""
    if table_name not in _SCHEMAS:
        try:
            table = GLUE_CLIENT.get_table(DatabaseName=ATHENA_DATABASE, Name=table_name)['Table']
        except GLUE_CLIENT.exceptions.EntityNotFoundException:
            raise DatasetQueryError(f"Dataset table '{table_name}' does not exist: check the Dataset-ID.") from None
        columns = table['StorageDescriptor']['Columns'] + table.get('PartitionKeys', [])
        _SCHEMAS[table_name] = {c['Name'].lower(): c['Type'].lower() for c in columns}
    return _SCHEMAS[table_name]


def _is_numeric(column_type):
    return column_type.split('(')[0] in NUMERIC_TYPES


def sql_literal(column, column_type, value):
    """Render a filter value as an SQL literal of the column's type."""
    if isinstance(value, bool):
        return 'true' if value else 'false'
    if _is_numeric(column_type):
        try:
            number = float(value)
        except (TypeError, ValueError):
            raise DatasetQueryError(
                f"Column '{column}' is numeric ({column_type}): filter value {value!r} is not a number.") from None
        if number != number or number in (float('inf'), float('-inf')):
            raise DatasetQueryError(f"Column '{column}': filter value {value!r} is not a finite number.")
        if column_type.split('(')[0] not in ('float', 'real', 'double', 'decimal') and number != int(number):
            raise DatasetQueryError(f"Column '{column}' is an integer ({column_type}): filter value {value!r} is not.")
        return str(int(number)) if number == int(number) else repr(number)
    escaped = str(value).replace("'", "''")
    return f"'{escaped}'"


def where_clause(table_name, dimension_filters):
    schema = table_schema(table_name)
    clauses = []
    for column, value in dimension_filters.items():
        column_type = schema.get(column.lower())
        if column_type is None:
            raise DatasetQueryError(f"Unknown column '{column}'. Available columns: {', '.join(schema)}.")
        if value is None:
            clauses.append(f"{column} IS NULL")
        elif isinstance(value, (list, tuple, set)):
            literals = ', '.join(sql_literal(column, column_type, v) for v in value)
            clauses.append(f"{column} IN ({literals})")
        else:
            clauses.append(f"{column} = {sql_literal(column, column_type, value)}")
    return ' AND '.join(clauses)


def athena_query(dataset_id, dimension_filters=None, limit=None, stats=None, engine=None, result_format=None):
    """Load a dataset (optionally filtered on its dimensions) into a DataFrame.

    Filter values are rendered according to the column type: strings are quoted, numeric columns accept
    numbers or numeric strings, a list becomes an IN clause and None becomes IS NULL. The generated SQL is
    valid on both engines.
    The `observation` column is numeric when the dataset stores it as a number
    (a few datasets hold qualitative observations, e.g. "yes"/"no", which are left as text).
    """
    table_name = table_name_of(dataset_id)
    schema = table_schema(table_name)  # also validates that the dataset exists
    query = f"SELECT * FROM {table_name}"
    if dimension_filters:
        query += " WHERE " + where_clause(table_name, dimension_filters)
    if limit is not None:
        query += f" LIMIT {int(limit)}"

    df = run_athena_query(query, stats=stats, engine=engine, result_format=result_format)
    t_cast = time.perf_counter()
    if 'observation' in df.columns and _is_numeric(schema.get('observation', '')) and df['observation'].dtype == object:
        df['observation'] = pd.to_numeric(df['observation'])  # text results (GetQueryResults)
    if stats is not None:
        stats['cast_ms'] = (time.perf_counter() - t_cast) * 1000
        stats['total_ms'] += stats['cast_ms']
    return df
