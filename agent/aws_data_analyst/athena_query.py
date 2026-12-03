import time

import pandas as pd
import boto3

from aws_data_analyst.infrastructure import ATHENA_WORKGROUP


ATHENA_CLIENT = boto3.client('athena')
GLUE_CLIENT = boto3.client('glue')
ATHENA_DATABASE = "datasets"
ATHENA_SLEEP = 0.05 # 50 ms
ATHENA_MAX_ATTEMPTS = 600 # Max 30 sec

NUMERIC_TYPES = {'tinyint', 'smallint', 'int', 'integer', 'bigint', 'float', 'real', 'double'}


class DatasetQueryError(ValueError):
    """The dataset query is invalid (unknown column, value not compatible with the column type...).

    The message is shown to the agent, so it states how to fix the call.
    """


def run_athena_query(query, stats=None):
    """Run `query` on Athena and return the results as a DataFrame.

    The query runs in the dataset workgroup, which enforces the results location and the engine.

    If `stats` is a dict it is filled with a latency breakdown (milliseconds, measured
    client-side with a monotonic clock) plus the statistics reported by Athena:
        submit_ms   start_query_execution round trip
        wait_ms     polling until the query reaches a terminal state
        polls       number of get_query_execution calls
        fetch_ms    get_query_results (all pages) incl. row parsing
        convert_ms  DataFrame construction
        total_ms    submit + wait + fetch + convert
        athena_*    QueryExecution.Statistics fields (engine, queue, planning, service, total)
    The dict is also populated (with `error`) when the query fails.
    """
    if stats is None:
        stats = {}
    stats.update({'query': query, 'engine_version': None, 'workgroup': None})
    t_start = time.perf_counter()
    try:
        return _run_athena_query(query, stats, t_start)
    except Exception as e:
        stats['error'] = str(e)
        stats['total_ms'] = (time.perf_counter() - t_start) * 1000
        raise


def _run_athena_query(query, stats, t_start):
    response = ATHENA_CLIENT.start_query_execution(
        QueryString=query,
        QueryExecutionContext={'Database': ATHENA_DATABASE},
        WorkGroup=ATHENA_WORKGROUP,
    )
    query_execution_id = response['QueryExecutionId']
    t_submitted = time.perf_counter()
    stats['query_execution_id'] = query_execution_id
    stats['submit_ms'] = (t_submitted - t_start) * 1000
    
    # Poll query status until completion (max 30 seconds)
    attempt = 0
    status = None
    while attempt < ATHENA_MAX_ATTEMPTS:
        status_response = ATHENA_CLIENT.get_query_execution(
            QueryExecutionId=query_execution_id
        )
        status = status_response['QueryExecution']['Status']['State']
        if status in ['SUCCEEDED', 'FAILED', 'CANCELLED']:
            break
        
        time.sleep(ATHENA_SLEEP)
        attempt += 1

    t_done = time.perf_counter()
    stats['wait_ms'] = (t_done - t_submitted) * 1000
    stats['polls'] = attempt + 1
    stats['state'] = status
    execution = status_response['QueryExecution']
    stats['engine_version'] = execution.get('EngineVersion', {}).get('EffectiveEngineVersion')
    stats['workgroup'] = execution.get('WorkGroup')
    for key, value in execution.get('Statistics', {}).items():
        stats[f"athena_{key}"] = value

    if status == 'FAILED':
        reason = status_response['QueryExecution']['Status'].get('StateChangeReason', 'Unknown error')
        raise Exception(f"Athena query failed: {reason}")
    elif status == 'CANCELLED':
        raise Exception("Athena query was cancelled")
    elif status != 'SUCCEEDED':
        raise Exception("Athena query timed out")
    
    response = ATHENA_CLIENT.get_query_results(
        QueryExecutionId=query_execution_id
    )
    pages = 1
    
    # Extract column names from the first row (header)
    columns = [col['VarCharValue'] for col in response['ResultSet']['Rows'][0]['Data']]
    
    # Extract data rows (skip the header row)
    data = []
    for row in response['ResultSet']['Rows'][1:]:
        data.append([col.get('VarCharValue', None) for col in row['Data']])
    # Handle pagination if there are more results
    while 'NextToken' in response:
        pages += 1
        response = ATHENA_CLIENT.get_query_results(
            QueryExecutionId=query_execution_id,
            NextToken=response['NextToken']
        )
        for row in response['ResultSet']['Rows']:
            data.append([col.get('VarCharValue', None) for col in row['Data']])

    t_fetched = time.perf_counter()
    df = pd.DataFrame(data, columns=columns)
    t_converted = time.perf_counter()
    stats['fetch_ms'] = (t_fetched - t_done) * 1000
    stats['convert_ms'] = (t_converted - t_fetched) * 1000
    stats['pages'] = pages
    stats['rows'] = len(df)
    stats['columns'] = len(columns)
    stats['total_ms'] = (t_converted - t_start) * 1000
    return df


_SCHEMAS = {}


def table_name_of(dataset_id):
    try:
        namespace, ds_id = dataset_id.split('.', 1)
    except ValueError:
        raise DatasetQueryError(f"Invalid Dataset-ID '{dataset_id}': expected '<namespace>.<id>', e.g. 'ons.cpih01'.") from None
    return f"dataset_{namespace}_{ds_id.replace('-', '_')}"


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


def sql_literal(column, column_type, value):
    """Render a filter value as an SQL literal of the column's type."""
    if isinstance(value, bool):
        return 'true' if value else 'false'
    base_type = column_type.split('(')[0]
    if base_type in NUMERIC_TYPES or base_type == 'decimal':
        try:
            number = float(value)
        except (TypeError, ValueError):
            raise DatasetQueryError(
                f"Column '{column}' is numeric ({column_type}): filter value {value!r} is not a number.") from None
        if number != number or number in (float('inf'), float('-inf')):
            raise DatasetQueryError(f"Column '{column}': filter value {value!r} is not a finite number.")
        if base_type not in ('float', 'real', 'double', 'decimal') and number != int(number):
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


def athena_query(dataset_id, dimension_filters=None, limit=None, stats=None):
    """Load a dataset (optionally filtered on its dimensions) into a DataFrame.

    Filter values are rendered according to the column type: strings are quoted, numeric columns accept
    numbers or numeric strings, a list becomes an IN clause and None becomes IS NULL.
    The `observation` column is converted to numbers when the dataset stores it as a number
    (a few datasets hold qualitative observations, e.g. "yes"/"no", which are left as text).
    """
    table_name = table_name_of(dataset_id)
    schema = table_schema(table_name)  # also validates that the dataset exists
    query = f"SELECT * FROM {table_name}"
    if dimension_filters:
        query += " WHERE " + where_clause(table_name, dimension_filters)
    if limit is not None:
        query += f" LIMIT {int(limit)}"
    
    df = run_athena_query(query, stats=stats)
    t_cast = time.perf_counter()
    observation_type = schema.get('observation', '').split('(')[0]
    if 'observation' in df.columns and (observation_type in NUMERIC_TYPES or observation_type == 'decimal'):
        df['observation'] = pd.to_numeric(df['observation'])
    if stats is not None:
        stats['cast_ms'] = (time.perf_counter() - t_cast) * 1000
        stats['total_ms'] += stats['cast_ms']
    return df
