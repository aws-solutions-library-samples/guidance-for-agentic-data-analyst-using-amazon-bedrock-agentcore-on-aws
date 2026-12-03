"""Athena client: typed filters, both engines and result formats, agent SQL validation, query handler."""
import pytest

import offline_aws
from aws_data_analyst import athena_query as aq

TABLE = offline_aws.SCENARIO_TABLE
DATASET = "ons.labour-market-test"


@pytest.fixture(scope="module", autouse=True)
def tables():
    """A table with text, integer and double columns, and one with qualitative (text) observations."""
    offline_aws.register_table("dataset_oecd_typed", [("ref_area", "string"), ("time_period", "bigint"),
                                                      ("share", "double"), ("observation", "double")],
                               [("Italy", 2021, 0.5, 4.5), ("Italy", 2022, 0.25, 5.5), ("Spain", 2022, 0.5, 9.0)])
    offline_aws.register_table("dataset_oecd_qualitative", [("ref_area", "string"), ("observation", "string")],
                               [("Japan", "yes"), ("Italy", "no")])
    offline_aws.register_table("dataset_oecd_big", [("n", "bigint")], [(i,) for i in range(2500)])


# ---------------------------------------------------------------- Filters
def test_string_filter_is_quoted_and_escaped():
    assert aq.where_clause(TABLE, {"geography": "Cote d'Ivoire"}) == "geography = 'Cote d''Ivoire'"


def test_numeric_column_accepts_number_or_numeric_string():
    assert aq.where_clause("dataset_oecd_typed", {"time_period": 2022}) == "time_period = 2022"
    assert aq.where_clause("dataset_oecd_typed", {"time_period": "2022"}) == "time_period = 2022"
    assert aq.where_clause("dataset_oecd_typed", {"share": 0.5}) == "share = 0.5"


def test_string_column_accepts_a_number():
    assert aq.where_clause("dataset_oecd_typed", {"ref_area": 7}) == "ref_area = '7'"


def test_list_and_none():
    assert aq.where_clause("dataset_oecd_typed", {"time_period": [2021, 2022], "ref_area": None}) == \
        "time_period IN (2021, 2022) AND ref_area IS NULL"


def test_column_names_are_case_insensitive():
    assert aq.where_clause("dataset_oecd_typed", {"REF_AREA": "Italy"}) == "REF_AREA = 'Italy'"


def test_invalid_filters_explain_how_to_fix():
    with pytest.raises(aq.DatasetQueryError, match="Available columns: ref_area, time_period"):
        aq.where_clause("dataset_oecd_typed", {"country": "Italy"})
    with pytest.raises(aq.DatasetQueryError, match="not a number"):
        aq.where_clause("dataset_oecd_typed", {"time_period": "latest"})
    with pytest.raises(aq.DatasetQueryError, match="is an integer"):
        aq.where_clause("dataset_oecd_typed", {"time_period": 2022.5})
    with pytest.raises(aq.DatasetQueryError, match="expected '<namespace>.<id>'"):
        aq.athena_query("labour-market")
    with pytest.raises(aq.DatasetQueryError, match="does not exist"):
        aq.athena_query("ons.missing")


def test_table_names():
    assert aq.table_name_of("ons.mid-year-pop-est") == "dataset_ons_mid_year_pop_est"
    assert aq.table_name_of("ons.TS008") == "dataset_ons_ts008"


# ---------------------------------------------------------------- Engines and result formats
@pytest.mark.parametrize("engine,result_format,workgroup", [
    ("duckdb", "arrow", offline_aws.ATHENA_DUCKDB_WORKGROUP),
    ("duckdb", "rows", offline_aws.ATHENA_DUCKDB_WORKGROUP),
    ("v3", "rows", offline_aws.ATHENA_WORKGROUP),
])
def test_engines_return_the_same_typed_dataframe(engine, result_format, workgroup):
    stats = {}
    df = aq.athena_query("oecd.typed", {"ref_area": "Italy"}, limit=10, stats=stats, engine=engine, result_format=result_format)
    assert stats["query"] == "SELECT * FROM dataset_oecd_typed WHERE ref_area = 'Italy' LIMIT 10"
    assert stats["workgroup"] == workgroup and stats["result_format"] == result_format
    assert sorted(df["observation"]) == [4.5, 5.5] and df["observation"].dtype.kind == "f"
    for key in ("submit_ms", "wait_ms", "fetch_ms", "convert_ms", "total_ms", "rows", "athena_EngineExecutionTimeInMillis"):
        assert key in stats, key


def test_default_engine_is_the_configured_one():
    stats = {}
    aq.athena_query(DATASET, {"geography": "France"}, stats=stats)
    assert stats["engine"] == aq.ATHENA_ENGINE and stats["result_format"] == aq.RESULT_FORMATS[aq.ATHENA_ENGINE]


def test_qualitative_observations_stay_text():
    for engine in ("duckdb", "v3"):
        df = aq.athena_query("oecd.qualitative", {"ref_area": ["Japan", "Italy"]}, engine=engine)
        assert sorted(df["observation"]) == ["no", "yes"]


def test_arrow_results_keep_types_and_convert_decimals():
    df = aq.run_athena_query("SELECT SUM(time_period) AS total, CAST(1.25 AS DECIMAL(10,2)) AS d, COUNT(*) AS n, "
                             "MAX(ref_area) AS name FROM dataset_oecd_typed", engine="duckdb", result_format="arrow")
    assert df["total"].dtype.kind == "i" and df["total"][0] == 6065  # HUGEINT (decimal128(38,0)) -> int64
    assert df["d"].dtype.kind == "f" and df["d"][0] == 1.25
    assert df["n"][0] == 3 and df["name"][0] == "Spain"


@pytest.mark.parametrize("engine,result_format", [("duckdb", "arrow"), ("v3", "rows")])
def test_max_rows_truncates_large_results(engine, result_format):
    stats = {}
    df = aq.run_athena_query("SELECT n FROM dataset_oecd_big ORDER BY n", stats=stats, engine=engine,
                             result_format=result_format, max_rows=1500)
    assert len(df) == 1500 and df.attrs["truncated"] and stats["truncated"]
    df = aq.run_athena_query("SELECT n FROM dataset_oecd_big", engine=engine, result_format=result_format)
    assert len(df) == 2500 and not df.attrs["truncated"]


def test_failed_queries_report_the_reason():
    stats = {}
    with pytest.raises(Exception, match="Athena query failed: .*missing_col"):
        aq.run_athena_query("SELECT missing_col FROM dataset_oecd_typed", stats=stats)
    assert stats["state"] == "FAILED" and "error" in stats


# ---------------------------------------------------------------- Agent SQL
@pytest.mark.parametrize("sql", [
    "SELECT 1",
    "  with t AS (SELECT 1) SELECT * FROM t;",
    "FROM dataset_oecd_typed SELECT ref_area",
    "DESCRIBE dataset_oecd_typed",
    "SUMMARIZE dataset_oecd_typed",
    "SELECT ';' AS semicolon, 'it''s' AS quote -- a comment; with a semicolon",
    "SELECT 'drop table x' AS s",
])
def test_read_only_single_statements_are_accepted(sql):
    assert aq.validate_sql(sql)


@pytest.mark.parametrize("sql,message", [
    ("SELECT 1; SELECT 2", "Only one SQL statement"),
    ("DROP TABLE dataset_oecd_typed", "read-only"),
    ("INSERT INTO dataset_oecd_typed VALUES (1)", "read-only"),
    ("COPY (SELECT 1) TO 's3://bucket/x.csv'", "read-only"),
    ("SELECT * FROM read_parquet('s3://bucket/data.parquet')", "reading files or S3 paths"),
    ("SELECT * FROM 's3://bucket/data.parquet'", "reading files or S3 paths"),
    ("SELECT * FROM READ_CSV ('x.csv')", "reading files or S3 paths"),
    ("", "Empty"),
])
def test_other_statements_are_rejected(sql, message):
    with pytest.raises(aq.DatasetQueryError, match=message):
        aq.validate_sql(sql)


# ---------------------------------------------------------------- Query handler
def test_query_handler_runs_sql_and_reports_tables():
    from aws_data_analyst.cloud_datasets import CloudQueryHandler

    handler = CloudQueryHandler()
    df = handler.run_sql("SELECT ref_area, AVG(observation) AS mean FROM dataset_oecd_typed GROUP BY ref_area ORDER BY ref_area")
    assert list(df["ref_area"]) == ["Italy", "Spain"] and list(df["mean"]) == [5.0, 9.0]
    metrics = handler.metrics()
    assert metrics["datasets"] == {"dataset_oecd_typed": 1}
    assert metrics["calls"][0]["dataset_id"] == "sql" and metrics["calls"][0]["tables"] == ["dataset_oecd_typed"]


def test_query_handler_warns_when_sql_result_is_truncated(monkeypatch, capsys):
    from aws_data_analyst import cloud_datasets

    monkeypatch.setattr(cloud_datasets, "LIMIT_RESULTS", 100)
    df = cloud_datasets.CloudQueryHandler().run_sql("SELECT * FROM dataset_oecd_big")
    assert len(df) == 100 and "truncated" in capsys.readouterr().out


def test_query_handler_reports_only_loaded_datasets():
    """An invalid dataset id must not break the answer: it is not reported as a queried dataset."""
    from aws_data_analyst.cloud_datasets import CloudQueryHandler

    handler = CloudQueryHandler()
    with pytest.raises(aq.DatasetQueryError):
        handler.query_dataset("labour-market-test")  # no namespace
    with pytest.raises(aq.DatasetQueryError):
        handler.run_sql("DELETE FROM dataset_oecd_typed")
    handler.query_dataset(DATASET)
    metrics = handler.metrics()
    assert metrics["datasets"] == {DATASET: 1}
    assert [("error" in c) for c in metrics["calls"]] == [True, True, False]
    assert metrics["calls"][0]["error"].startswith("DatasetQueryError: Invalid Dataset-ID")


def test_per_call_records_are_capped():
    from aws_data_analyst.cloud_datasets import CloudQueryHandler, MAX_CALL_RECORDS

    handler = CloudQueryHandler()
    for _ in range(MAX_CALL_RECORDS + 5):
        with pytest.raises(aq.DatasetQueryError):
            handler.query_dataset("invalid")
    metrics = handler.metrics()
    assert len(metrics["calls"]) == MAX_CALL_RECORDS and metrics["calls_total"] == MAX_CALL_RECORDS + 5
