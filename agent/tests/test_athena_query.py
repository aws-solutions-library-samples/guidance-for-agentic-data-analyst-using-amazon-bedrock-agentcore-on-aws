"""Dataset query building: typed filters, schema errors, observation casting and the workgroup."""
import boto3
import pytest

import offline_aws
from aws_data_analyst import athena_query as aq

TABLE = "dataset_ons_labour_market_test"
DATASET = "ons.labour-market-test"


@pytest.fixture(scope="module")
def glue_table():
    """Table with a text, an integer and a double dimension plus a qualitative (text) observation."""
    def create(name, columns):
        boto3.client("glue", region_name=offline_aws.REGION).create_table(DatabaseName="datasets", TableInput={
            "Name": name, "StorageDescriptor": {"Columns": [{"Name": n, "Type": t} for n, t in columns]}})
    create("dataset_oecd_typed", [("ref_area", "string"), ("time_period", "bigint"), ("share", "double"), ("observation", "double")])
    create("dataset_oecd_qualitative", [("ref_area", "string"), ("observation", "string")])


def test_string_filter_is_quoted_and_escaped():
    assert aq.where_clause(TABLE, {"geography": "Cote d'Ivoire"}) == "geography = 'Cote d''Ivoire'"


def test_numeric_column_accepts_number_or_numeric_string(glue_table):
    assert aq.where_clause("dataset_oecd_typed", {"time_period": 2022}) == "time_period = 2022"
    assert aq.where_clause("dataset_oecd_typed", {"time_period": "2022"}) == "time_period = 2022"
    assert aq.where_clause("dataset_oecd_typed", {"share": 0.5}) == "share = 0.5"


def test_string_column_accepts_a_number(glue_table):
    assert aq.where_clause("dataset_oecd_typed", {"ref_area": 7}) == "ref_area = '7'"


def test_list_and_none(glue_table):
    assert aq.where_clause("dataset_oecd_typed", {"time_period": [2021, 2022], "ref_area": None}) == \
        "time_period IN (2021, 2022) AND ref_area IS NULL"


def test_column_names_are_case_insensitive(glue_table):
    assert aq.where_clause("dataset_oecd_typed", {"REF_AREA": "Italy"}) == "REF_AREA = 'Italy'"


def test_invalid_filters_explain_how_to_fix(glue_table):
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


def test_observation_is_numeric_only_when_the_dataset_stores_numbers(glue_table, athena_results):
    athena_results(["ref_area", "observation"], [["Italy", "4.5"]])
    assert aq.athena_query("oecd.typed").dtypes["observation"].kind == "f"

    athena_results(["ref_area", "observation"], [["Japan", "yes"], ["Italy", "no"]])
    df = aq.athena_query("oecd.qualitative", {"ref_area": ["Japan", "Italy"]})
    assert list(df["observation"]) == ["yes", "no"]


def test_query_runs_in_the_dataset_workgroup(athena_results):
    athena_results(["time", "observation"], [["2020", "4.5"]])
    stats = {}
    aq.athena_query(DATASET, {"geography": "UK"}, limit=10, stats=stats)
    assert stats["query"] == f"SELECT * FROM {TABLE} WHERE geography = 'UK' LIMIT 10"
    assert stats["workgroup"] == offline_aws.ATHENA_WORKGROUP


def test_query_handler_reports_only_loaded_datasets(athena_results):
    """An invalid dataset id must not break the answer: it is not reported as a queried dataset."""
    from aws_data_analyst.cloud_datasets import CloudQueryHandler

    handler = CloudQueryHandler()
    with pytest.raises(aq.DatasetQueryError):
        handler.query_dataset("labour-market-test")  # no namespace
    athena_results(["time", "observation"], [["2020", "4.5"]])
    handler.query_dataset(DATASET)
    metrics = handler.metrics()
    assert metrics["datasets"] == {DATASET: 1}
    assert [("error" in c) for c in metrics["calls"]] == [True, False]
    assert metrics["calls"][0]["error"].startswith("DatasetQueryError: Invalid Dataset-ID")


def test_per_call_records_are_capped():
    from aws_data_analyst.cloud_datasets import CloudQueryHandler, MAX_CALL_RECORDS

    handler = CloudQueryHandler()
    for _ in range(MAX_CALL_RECORDS + 5):
        with pytest.raises(aq.DatasetQueryError):
            handler.query_dataset("invalid")
    metrics = handler.metrics()
    assert len(metrics["calls"]) == MAX_CALL_RECORDS and metrics["calls_total"] == MAX_CALL_RECORDS + 5
