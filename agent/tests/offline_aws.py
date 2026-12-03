"""Offline harness for running the Data Analyst agent service without AWS.

Used by the pytest suite (via conftest.py) and by `e2e_agent_server.py`, which
serves the agent to the web UI end-to-end tests.

The agent normally talks to SSM, S3, Athena, S3 Vectors and Bedrock. In CI none
of those exist, so importing this module:

* points every AWS SDK at fake credentials (no request can ever reach real AWS),
* starts `moto` and seeds it with the SSM parameters / S3 metadata / Glue tables
  the agent reads,
* answers the calls moto cannot emulate (S3 Vectors `QueryVectors`, the Bedrock
  embedding `InvokeModel`, and Athena) through botocore `before-call` hooks.
  Athena queries run on an in-process DuckDB database holding the test tables
  (`register_table`), so the agent's SQL really executes, and results come back
  as `GetQueryResults` pages or as an Apache Arrow stream. Those
  hooks run *after* botocore has validated and serialized the request against
  the installed service model, so a boto3/botocore bump that breaks the call
  shape still fails.

It also provides `ScriptedModel`, a deterministic stand-in for the Bedrock LLM
that drives the real Strands / strands-code-agent loop with pre-defined tool calls.

This module must be imported before `aws_data_analyst`, because several of its
modules create AWS clients and read SSM parameters at import time.
"""
import io
import json
import os

# --- 1. Isolate from any real AWS configuration (must happen before boto3 import)
for _var in ("AWS_PROFILE", "AWS_SESSION_TOKEN", "AWS_SECURITY_TOKEN"):
    os.environ.pop(_var, None)
os.environ.update({
    "AWS_ACCESS_KEY_ID": "testing",
    "AWS_SECRET_ACCESS_KEY": "testing",
    "AWS_DEFAULT_REGION": "us-east-1",
    "AWS_REGION": "us-east-1",
    "AWS_CONFIG_FILE": os.devnull,
    "AWS_SHARED_CREDENTIALS_FILE": os.devnull,
    "AWS_EC2_METADATA_DISABLED": "true",
    # Keep OpenTelemetry quiet/offline if the distro is auto-loaded.
    "OTEL_SDK_DISABLED": "true",
})

import boto3  # noqa: E402
import botocore.handlers  # noqa: E402
from botocore.awsrequest import AWSResponse  # noqa: E402
from botocore.response import StreamingBody  # noqa: E402
import duckdb  # noqa: E402
import pyarrow as pa  # noqa: E402
from moto import mock_aws  # noqa: E402
from moto.core import DEFAULT_ACCOUNT_ID  # noqa: E402

from strands.models import Model  # noqa: E402


REGION = "us-east-1"
DATA_BUCKET = "datasets-test"
ATHENA_RESULTS_BUCKET = "athena-results-test"
ATHENA_WORKGROUP = "datasets-workgroup-test"
ATHENA_DUCKDB_WORKGROUP = "datasets-duckdb-workgroup-test"
ATHENA_ENGINE_VERSIONS = {ATHENA_WORKGROUP: "Athena engine version 3", ATHENA_DUCKDB_WORKGROUP: "DuckDB"}
VECTOR_BUCKET = "vectors-test"
VECTOR_INDEX = "datasets-test"
EMBEDDING_DIMENSION = 1024

DATASET_KEY = "ons.labour-market-test"
DATASET_METADATA = {
    "namespace": "ons",
    "id": "labour-market-test",
    "title": "Labour market test dataset",
    "url": "https://example.com/datasets/labour-market-test",
    "indexing-description": "ONS Dataset - Labour market (unemployment rate)",
    "usage-description": (
        "# ID [ons.labour-market-test]\n"
        "ONS Dataset - Labour market (unemployment rate)\n"
        "Dimensions:\n\t- time: Year"
    ),
}

SCENARIO_TABLE = "dataset_ons_labour_market_test"
SCENARIO_COLUMNS = [("observation", "double"), ("time", "string"), ("geography", "string")]
SCENARIO_ROWS = [(4.5, "2020", "United Kingdom"), (5.1, "2021", "United Kingdom"), (3.9, "2022", "United Kingdom"),
                 (7.0, "2021", "France")]

SSM_PARAMETERS = {
    "data-bucket": DATA_BUCKET,
    "athena-query-results-bucket": ATHENA_RESULTS_BUCKET,
    "athena-workgroup": ATHENA_WORKGROUP,
    "athena-duckdb-workgroup": ATHENA_DUCKDB_WORKGROUP,
    "athena-engine": os.environ.get("TEST_ATHENA_ENGINE", "duckdb"),
    "agent-runtime-arn": f"arn:aws:bedrock-agentcore:{REGION}:{DEFAULT_ACCOUNT_ID}:runtime/test",
    "vectordb_embedder": "nova",
    "vectordb_dimension": str(EMBEDDING_DIMENSION),
    "vectordb_bucket": VECTOR_BUCKET,
    "vectordb_index": VECTOR_INDEX,
}


# --- 2. Hooks for the AWS calls moto cannot emulate ---------------------------
# Every request reaching these hooks has been validated and serialized by
# botocore; it is recorded so tests can assert on what the agent sent.
AWS_CALLS = []


def _ok():
    # Same (http_response, parsed) contract used by botocore.stub.Stubber.
    return AWSResponse(None, 200, {}, None)


def _fake_query_vectors(params, **_):
    # `params` is the serialized HTTP request (rest-json): the body is the JSON payload.
    AWS_CALLS.append(("s3vectors.QueryVectors", {"url_path": params["url_path"], "body": json.loads(params["body"])}))
    response = {"vectors": [{"key": DATASET_KEY, "distance": 0.1, "metadata": {}}], "distanceMetric": "cosine"}
    return _ok(), response


def _fake_invoke_model(params, **_):
    # The model ID is serialized into the URL path, the request blob is the body.
    AWS_CALLS.append(("bedrock-runtime.InvokeModel", {"url_path": params["url_path"], "body": json.loads(params["body"])}))
    body = json.dumps({"embeddings": [{"embeddingType": "TEXT", "embedding": [0.01] * EMBEDDING_DIMENSION}]}).encode()
    response = {"body": StreamingBody(io.BytesIO(body), len(body)), "contentType": "application/json"}
    return _ok(), response


# Athena on DuckDB: a query runs when it is submitted, the result is kept as an Arrow table
DUCKDB = duckdb.connect()
DUCKDB.execute("CREATE SCHEMA datasets; USE datasets")
QUERIES = {}


def _query_id(params):
    """Athena uses rest-json: the query execution id is in the URL path (/query-executions/<id>[/...])."""
    return params["url_path"].split("/")[2]


def _athena_error(code, message):
    return AWSResponse(None, 400, {}, None), {"Error": {"Code": code, "Message": message}}


def _fake_start_query_execution(params, **_):
    body = json.loads(params["body"])
    AWS_CALLS.append(("athena.StartQueryExecution", body))
    workgroup = body.get("WorkGroup")
    if workgroup not in ATHENA_ENGINE_VERSIONS:
        return _athena_error("InvalidRequestException", f"WorkGroup {workgroup} is not found.")
    query_id = f"query-{len(QUERIES)}"
    query = {"workgroup": workgroup, "sql": body["QueryString"]}
    try:
        cursor = DUCKDB.cursor()  # one cursor per query: requests can run on several threads
        cursor.execute("USE datasets")  # the query execution context (Database=datasets)
        query["table"] = cursor.execute(body["QueryString"]).to_arrow_table()
    except duckdb.Error as e:
        query["error"] = str(e)
    QUERIES[query_id] = query
    return _ok(), {"QueryExecutionId": query_id}


def _fake_get_query_execution(params, **_):
    query_id = _query_id(params)
    query = QUERIES[query_id]
    status = {"State": "FAILED", "StateChangeReason": query["error"]} if "error" in query else {"State": "SUCCEEDED"}
    return _ok(), {"QueryExecution": {
        "QueryExecutionId": query_id, "Query": query["sql"], "Status": status, "WorkGroup": query["workgroup"],
        "EngineVersion": {"EffectiveEngineVersion": ATHENA_ENGINE_VERSIONS[query["workgroup"]]},
        "Statistics": {"EngineExecutionTimeInMillis": 1, "TotalExecutionTimeInMillis": 2, "DataScannedInBytes": 0},
    }}


def _text(value):
    return None if value is None else str(value)


def _fake_get_query_results(params, **_):
    table = QUERIES[_query_id(params)]["table"]
    start = int(params["query_string"].get("NextToken") or 0)
    page = table.slice(start, 1000 if start else 999).to_pylist()  # the first page also holds the header row
    rows = [{"Data": [{"VarCharValue": name} for name in table.column_names]}] if not start else []
    rows += [{"Data": [{} if (v := _text(r[c])) is None else {"VarCharValue": v} for c in table.column_names]} for r in page]
    response = {"ResultSet": {"Rows": rows, "ResultSetMetadata": {"ColumnInfo": [
        {"Name": f.name, "Type": str(f.type)} for f in table.schema]}}}
    if start + len(page) < table.num_rows:
        response["NextToken"] = str(start + len(page))
    return _ok(), response


def _fake_get_query_result_stream(params, **_):
    query = QUERIES[_query_id(params)]
    if query["workgroup"] != ATHENA_DUCKDB_WORKGROUP:
        return _athena_error("InvalidRequestException", "GetQueryResultStream requires managed query results.")
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, query["table"].schema) as writer:
        writer.write_table(query["table"], max_chunksize=1000)
    data = sink.getvalue().to_pybytes()
    return _ok(), {"Body": StreamingBody(io.BytesIO(data), len(data)), "ContentType": "application/vnd.apache.arrow.stream"}


def _fake_stop_query_execution(params, **_):
    return _ok(), {}


def register_table(name, columns, rows=()):
    """Create the dataset table `name` (in the Glue catalog and in DuckDB). columns: [(name, glue_type)]."""
    duckdb_types = {"string": "VARCHAR", "double": "DOUBLE", "bigint": "BIGINT", "int": "INTEGER", "boolean": "BOOLEAN"}
    boto3.client("glue", region_name=REGION).create_table(DatabaseName="datasets", TableInput={
        "Name": name, "StorageDescriptor": {"Columns": [{"Name": c, "Type": t} for c, t in columns]}})
    DUCKDB.execute(f"CREATE TABLE datasets.{name} ({', '.join(f'{c} {duckdb_types[t]}' for c, t in columns)})")
    if rows:
        DUCKDB.executemany(f"INSERT INTO datasets.{name} VALUES ({', '.join('?' for _ in columns)})", list(rows))


# BUILTIN_HANDLERS are copied into every botocore session created afterwards,
# including sessions created internally by s3fs / strands / bedrock-agentcore.
botocore.handlers.BUILTIN_HANDLERS.extend([
    ("before-call.s3vectors.QueryVectors", _fake_query_vectors),
    ("before-call.bedrock-runtime.InvokeModel", _fake_invoke_model),
    ("before-call.athena.StartQueryExecution", _fake_start_query_execution),
    ("before-call.athena.GetQueryExecution", _fake_get_query_execution),
    ("before-call.athena.GetQueryResults", _fake_get_query_results),
    ("before-call.athena.GetQueryResultStream", _fake_get_query_result_stream),
    ("before-call.athena.StopQueryExecution", _fake_stop_query_execution),
])


# --- 3. Start moto and seed the resources read at import time -----------------
MOCK = mock_aws()
MOCK.start()


def _seed_aws():
    ssm = boto3.client("ssm", region_name=REGION)
    for name, value in SSM_PARAMETERS.items():
        ssm.put_parameter(Name=f"/data-analyst/{name}", Value=value, Type="String")

    s3 = boto3.client("s3", region_name=REGION)
    s3.create_bucket(Bucket=DATA_BUCKET)
    s3.create_bucket(Bucket=ATHENA_RESULTS_BUCKET)
    s3.put_object(
        Bucket=DATA_BUCKET,
        Key=f"metadata/ons/{DATASET_METADATA['id']}/dataset.json",
        Body=json.dumps(DATASET_METADATA).encode(),
    )

    # The dataset table of the scenario (its Glue column types drive the query filters)
    boto3.client("glue", region_name=REGION).create_database(DatabaseInput={"Name": "datasets"})
    register_table(SCENARIO_TABLE, SCENARIO_COLUMNS, SCENARIO_ROWS)


_seed_aws()


# --- 4. Deterministic LLM ------------------------------------------------------
def tool_use(name, tool_input, tool_use_id=None):
    return {"toolUse": {"name": name, "input": tool_input, "toolUseId": tool_use_id or f"tooluse_{name}"}}


def text(content):
    return {"text": content}


class ScriptedModel(Model):
    """A Strands `Model` that replays one scripted assistant turn per `stream()` call.

    Each turn is a list of content blocks built with `tool_use(...)` / `text(...)`.
    The real Strands event loop executes the requested tools and calls `stream()`
    again with the tool results, which are recorded in `self.requests`.
    """

    def __init__(self, turns):
        self.turns = list(turns)
        self.requests = []
        self.config = {"model_id": "scripted"}

    def update_config(self, **model_config):
        self.config.update(model_config)

    def get_config(self):
        return self.config

    async def structured_output(self, output_model, prompt, system_prompt=None, **kwargs):
        raise NotImplementedError
        yield  # pragma: no cover - makes this an async generator

    async def stream(self, messages, tool_specs=None, system_prompt=None, **kwargs):
        self.requests.append({"messages": messages, "tool_specs": tool_specs, "system_prompt": system_prompt})
        if not self.turns:
            raise AssertionError("ScriptedModel ran out of scripted turns")
        blocks = self.turns.pop(0)

        yield {"messageStart": {"role": "assistant"}}
        stop_reason = "end_turn"
        for block in blocks:
            if "toolUse" in block:
                stop_reason = "tool_use"
                tu = block["toolUse"]
                yield {"contentBlockStart": {"start": {"toolUse": {"name": tu["name"], "toolUseId": tu["toolUseId"]}}}}
                yield {"contentBlockDelta": {"delta": {"toolUse": {"input": json.dumps(tu["input"])}}}}
            else:
                yield {"contentBlockStart": {"start": {}}}
                yield {"contentBlockDelta": {"delta": {"text": block["text"]}}}
            yield {"contentBlockStop": {}}
        yield {"messageStop": {"stopReason": stop_reason}}
        yield {"metadata": {"usage": {"inputTokens": 100, "outputTokens": 20, "totalTokens": 120}, "metrics": {"latencyMs": 1}}}


# --- 5. Shared end-to-end analysis scenario -----------------------------------
SCENARIO_INTERMEDIATE_TEXT = "Let me look for more datasets."
SCENARIO_ANSWER = "The unemployment rate peaked at 5.1% in 2021."


def analysis_scenario(work_dir):
    """Return (turns, analysis_code) for a realistic run touching every agent capability:
    agentic dataset search, sandboxed pandas analysis over Athena, a Plotly chart,
    a matplotlib/seaborn image and a final JSON answer.

    The Athena query reads SCENARIO_TABLE.
    """
    chart_path = os.path.join(str(work_dir), "chart.json")
    image_path = os.path.join(str(work_dir), "chart.png")
    analysis_code = f"""
df = query_handler.query_dataset('{DATASET_KEY}', {{'geography': "United Kingdom"}})
print(f"ROWS={{len(df)}} MAX={{df['observation'].max()}}")
fig = px.line(df, x='time', y='observation', title='Unemployment rate')
fig.write_json('{chart_path}')
ax = sns.lineplot(data=df, x='time', y='observation')
plt.savefig('{image_path}')
"""
    final_answer = json.dumps({"answer": SCENARIO_ANSWER, "supported_by_data": True})
    turns = [
        [text(SCENARIO_INTERMEDIATE_TEXT), tool_use("search_datasets", {"query": "unemployment rate"})],
        [tool_use("python_repl", {"code": analysis_code})],
        [tool_use("visualize_interactive_chart", {"chart_path": chart_path, "chart_type": "plotly"}, "tooluse_chart"),
         tool_use("visualize_image", {"image_path": image_path}, "tooluse_image")],
        [text(final_answer)],
    ]
    return turns, analysis_code
