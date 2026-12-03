# Data Analyst Agent using Hundreds of Datasets on Amazon Athena

## Table of Contents

- [Data Analyst Agent using Hundreds of Datasets on Amazon Athena](#data-analyst-agent-using-hundreds-of-datasets-on-amazon-athena)
  - [Table of Contents](#table-of-contents)
  - [Overview](#overview)
    - [Demo Video](#demo-video)
    - [Notes](#notes)
    - [Cost](#cost)
    - [Sample Cost Table](#sample-cost-table)
  - [Architecture](#architecture)
    - [Ingestion Flow](#ingestion-flow)
    - [Query Flow](#query-flow)
  - [Design Decisions](#design-decisions)
    - [1. Coding Agent over Tool-Calling Agent](#1-coding-agent-over-tool-calling-agent)
    - [2. Agentic Search over Naïve RAG](#2-agentic-search-over-naïve-rag)
    - [3. Self-Explanatory Data via Parquet Dictionary Encoding](#3-self-explanatory-data-via-parquet-dictionary-encoding)
    - [4. Athena, Powered by DuckDB, with Arrow Results](#4-athena-powered-by-duckdb-with-arrow-results)
  - [Prerequisites](#prerequisites)
  - [Deployment Steps](#deployment-steps)
  - [Deployment Validation](#deployment-validation)
  - [Adding Your Own Datasets](#adding-your-own-datasets)
  - [Athena Engine](#athena-engine)
  - [Local Development](#local-development)
    - [Query the Datasets from a Local DuckDB](#query-the-datasets-from-a-local-duckdb)
    - [Run the Agent Locally](#run-the-agent-locally)
    - [Run the UI Locally](#run-the-ui-locally)
    - [Continuous Integration](#continuous-integration)
  - [Evaluation](#evaluation)
    - [What is measured](#what-is-measured)
    - [Running the evaluation](#running-the-evaluation)
    - [Evaluation data](#evaluation-data)
    - [Comparing two versions](#comparing-two-versions)
    - [Dataset search](#dataset-search)
    - [Engine comparison](#engine-comparison)
    - [Model comparison](#model-comparison)
  - [Next Steps](#next-steps)
  - [Cleanup](#cleanup)
  - [Notices](#notices)
  - [Authors](#authors)

## Overview
Organizations often manage hundreds of datasets across their data lakes, making it difficult for analysts to discover which datasets contain the information they need. Traditional keyword-based search falls short when users don't know the exact terminology or structure of available data. This creates a bottleneck where valuable data remains underutilized simply because it's hard to find.

This guidance provides a scalable approach for deploying a Data Analyst Agent that can query hundreds of datasets hosted on **Amazon Athena, powered by DuckDB** (Preview). Built on the **Strands Agents** framework and the **[Strands Code Agent](https://pypi.org/project/strands-code-agent/)** library, and deployed on **AWS AgentCore**, the agent leverages semantic search powered by **Amazon S3 Vectors** to automatically identify and retrieve the most relevant datasets based on user queries.

For each new dataset added to the system, the admin must upload two files:
1. A **Parquet file** with the raw data, which initialises the corresponding Athena table.
2. A **JSON metadata file** with a dataset description, which creates a vector database entry enabling semantic discovery by the agent.

To showcase the solution's ability to handle hundreds of datasets, this guidance includes a ready-to-use script that downloads all `1,775` publicly available datasets from the Organisation for Economic Co-operation and Development (OECD) and the UK Office for National Statistics (ONS) and generates the corresponding Parquet data and JSON metadata files, ready to be uploaded. Additionally, a demo React Web-Application is provided, allowing users to interact with and query the agent through an intuitive interface.

![Reference Architecture Diagram](./data/media/architecture-diagram.png)

### Demo Video

[![Demo Video](https://img.youtube.com/vi/iD2zr2wUj6A/0.jpg)](https://youtu.be/iD2zr2wUj6A)

### Notes

The sample datasets used in this guidance are sourced from the [UK Office for National Statistics (ONS)](https://www.ons.gov.uk/) and the [Organisation for Economic Co-operation and Development (OECD)](https://www.oecd.org/), publicly available open data providers. These datasets are independent of Amazon and do not represent Amazon data, customers, or business operations. They are used solely to demonstrate the solution's capability to handle hundreds of datasets at scale.

### Cost

You are responsible for the cost of the AWS services used while running this Guidance. As of December 2026, the cost for running this Guidance with the default settings in the US East (N. Virginia) is approximately $27.50 per month for processing 1,000 queries.

We recommend creating a [Budget](https://docs.aws.amazon.com/cost-management/latest/userguide/budgets-managing-costs.html) through [AWS Cost Explorer](https://aws.amazon.com/aws-cost-management/aws-cost-explorer/) to help manage costs. Prices are subject to change. For full details, refer to the pricing webpage for each AWS service used in this Guidance.

### Sample Cost Table

The following table provides a sample cost breakdown for deploying this Guidance with the default parameters in the US East (N. Virginia) Region for one month.

| AWS service  | Dimensions | Cost [USD] |
| ----------- | ------------ | ------------ |
| Amazon Bedrock foundation model (Anthropic Claude Haiku 5.5) | 1,000 Agent invocations per month  | $ 7.02 |
| Amazon Bedrock AgentCore runtime | 1,000 sessions per month | $ 14.06 |
| AWS Lambda | 317 dataset ingestion per month | $ 6.03 |
| Amazon Athena, powered by DuckDB | 1,000 agent answers per month (about 3 queries each, measured) | $ 0.12 |
| Amazon Simple Storage Service (S3) | 1 GB per month | $ 0.16 |
| Amazon CloudFront | 1000 requests per month | $ 0.11 |

## Architecture

The Data Analyst Agent answers natural-language questions over a corpus of structured datasets through two flows: an **ingestion flow** that registers datasets for query and discovery, and a **query flow** that runs whenever a user asks a question.

### Ingestion Flow

For each dataset, an admin uploads two files to the ingestion bucket: a Parquet file with the rows, and a JSON metadata file describing the dataset. S3 events trigger two Lambda functions:
1. One registers the Parquet file as an external table in the **AWS Glue Data Catalog** (queryable through Athena).
2. One embeds the metadata's `indexing-description` field into an **S3 Vectors** index.

From that point on, the dataset is both queryable and discoverable by the agent.

### Query Flow

A user signs in to the React web app (served behind Amazon CloudFront with AWS WAF and authenticated by Amazon Cognito) and asks a question in plain English. The web app invokes the agent on Amazon Bedrock AgentCore. The agent searches the relevant datasets from the S3 Vectors index, then reasons through the question by writing and executing Python code. It queries Athena, powered by DuckDB, either loading a filtered dataset or running its own SQL (aggregations and joins across datasets), receives the results as Apache Arrow, finishes the analysis in pandas, generates a chart, and streams the final answer back to the UI.

## Design Decisions

Four architectural choices distinguish this solution from a generic RAG-over-tables pattern.

### 1. Coding Agent over Tool-Calling Agent

The conventional agent pattern is **tool calling**: the LLM emits structured calls to a fixed set of functions, and each result is JSON-encoded back into the prompt. This does not survive contact with real datasets — a single Athena query can return thousands of rows, burning most of the available tokens before reasoning starts.

Our agent is a **coding agent** built on the [strands-code-agent](https://pypi.org/project/strands-code-agent/) library. Instead of invoking structured tools, the agent writes Python code in a sandboxed REPL where domain capabilities are exposed as importable library functions. A 10,000-row pandas DataFrame stays as a native Python object in memory; only what the agent explicitly prints re-enters the LLM context.

In empirical evaluations, the code-generation paradigm achieves **+7% higher accuracy** while consuming **78% fewer input tokens**, completing tasks **56% faster**, and requiring **35% fewer reasoning cycles** compared to an equivalent tool-calling agent.

### 2. Agentic Search over Naïve RAG

Naïve RAG embeds the user's question, retrieves the top-K closest dataset descriptions, and includes them in the prompt. This breaks in two ways at scale:

- **Multi-topic questions.** *"Is there a relationship between healthcare spending per capita and avoidable mortality?"* has two topics whose descriptions sit in different regions of the embedding space. A single embedding misses half the data.
- **Vocabulary mismatch.** A user asks *"how many people are out of work?"*; the relevant dataset is described as *"labour market statistics"*.

We expose dataset discovery as a **tool the agent can call any number of times**. The agent receives the top-3 datasets up front, but if those are insufficient it calls `search_datasets` again with a reformulated query and recovers the missing datasets.

### 3. Self-Explanatory Data via Parquet Dictionary Encoding

Many institutional datasets store dimension values as internal codes (e.g., `PT_P5L` for *"Percentage of investment"*). An LLM cannot interpret these without a lookup table.

We replace codes with human-readable labels at ingestion time. The obvious objection is data bloat, but **Parquet's dictionary encoding** stores each unique string exactly once in a per-column dictionary — rows store small integer indices. Whether the dictionary entry reads `PT_P5L` or `Percentage of investment`, every row is the same tiny index. With column compression on top, the on-disk size barely moves.

Self-explanatory data is essentially free in Parquet, and expensive in CSV.

### 4. Athena, Powered by DuckDB, with Arrow Results

An agent issues many short queries while it explores the data, so the fixed cost of each query matters more than raw scan speed. The agent runs its queries on [Amazon Athena, powered by DuckDB](https://docs.aws.amazon.com/athena/latest/ug/use-duckdb.html) and reads the results with `GetQueryResultStream` as one Apache Arrow stream, with typed columns, instead of paging through text rows 1,000 at a time. On the guidance's query corpus, measured inside the agent runtime, this makes queries 1.7 times faster (median 2.6 s to 1.3 s; 3.2 s to 1.3 s for a 10,000-row lookup, where most of the saving is the result transfer) and 3.6 times cheaper (compute billed per millisecond instead of a 10 MB minimum of data scanned). The agent can also run its own read-only SQL, in the DuckDB dialect, to push filters, aggregations and joins into the query instead of loading whole datasets into pandas: a question that needed 32 sequential dataset loads now takes 3 or 4 queries. The LLM remains most of the answer time, so the median time to answer is unchanged (about 22 s); see [Engine comparison](#engine-comparison).

Athena engine version 3 remains available: one SSM parameter switches the engine, see [Athena Engine](#athena-engine).

## Prerequisites
- AWS CLI configured with appropriate permissions
- Docker installed and running
- Python 3.10+
- AWS CDK bootstrapped (if first time):
  ```bash
  npm install -g aws-cdk
  cdk bootstrap
  ```

**Note:** This solution has been tested in the us-east-1 region but should work in other regions where all required services (Amazon Bedrock with the specified models, AgentCore, S3 Vectors, Athena, etc.) are available. Verify service availability in your target region before deployment. Web Application Firewall (WAF) will always be deployed to us-east-1 region.

**Athena, powered by DuckDB (Preview)** is available in us-east-1, us-east-2, us-west-2, eu-west-1 and ap-northeast-1. In other Regions, deploy with `cdk deploy --all -c athenaEngine=v3`. The first DuckDB workgroup in an account creates the service-linked role `AWSServiceRoleForAmazonAthena`, so the deploying credentials need `iam:CreateServiceLinkedRole` (the default CDK deployment role has it), or an administrator can create the role once with `aws iam create-service-linked-role --aws-service-name ops.athena.amazonaws.com`.

## Deployment Steps

1. Clone the repository and install dependencies:
   ```bash
   pip install -r requirements.txt
   ```

2. From the `infrastructure` directory, deploy the stacks:
   ```bash
   cd infrastructure
   cdk deploy --all
   ```

3. From the `agent` directory, download and upload datasets:
   ```bash
   cd agent

   # Download and preprocess 337 ONS datasets
   python aws_data_analyst/datasets/ons/download_datasets.py
   python aws_data_analyst/datasets/ons/preprocess_datasets.py

   # Download 1,438 OECD datasets
   python aws_data_analyst/datasets/oecd/oecd_data.py

   # Upload all datasets to S3
   python aws_data_analyst/datasets/upload_datasets_to_s3.py
   ```

4. Grant access to the demo Web-App by creating a user in the Cognito User Pool:
   1. Open the AWS console → Cognito → select the `DataAnalystWebAppUserPool*` user-pool.
   2. Select `User management → Users` → click **Create user**.
   3. Enter a "User name" and a "Temporary password", then click **Create User**.

## Deployment Validation
After a successful CDK deployment, on the CloudFormation page of the AWS console you should see four stacks:
* `DataStack`: ingestion S3 bucket, ingestion Lambdas, Athena datasets database, the `datasets-duckdb-workgroup` (DuckDB) and `datasets-workgroup` (engine version 3) workgroups, S3 Vectors bucket and index.
* `AgentCoreStack`: ECR repository, CodeBuild project that builds and pushes the agent container, Amazon Bedrock AgentCore runtime resource, and IAM execution role.
* `WebAppStack`: Amazon Cognito user pool, S3 bucket for the React build, and CloudFront distribution.
* `WafStack`: AWS WAF web ACL attached to CloudFront (deployed in us-east-1).

On the S3 page you can see the `datasets-*` bucket that contains two folders:
* `datasets/`: containing the parquet data files.
* `metadata/`: containing the JSON metadata files.

On the CloudFront page you can see the "Domain name" of the deployed web-app.
Enter this domain name on any browser to load the demo web-app, and log-in with the user credentials that you created in the Cognito user-pool. The first time you log-in you will be instructed to change the temporary password to a new one.

Enter any query that could be supported by the available datasets, and the data-analyst will provide an answer.

![Example Query](./data/media/employment-rate.png)

Other example questions:
* Did Brexit change trade with the EU?
* What does the UK import from and export to the USA?
* When was the highest inflation rate in the UK?
* Is there a relationship between healthcare spending per capita and avoidable mortality?

## Adding Your Own Datasets

Adding a dataset requires two files uploaded to the ingestion S3 bucket:

**1. A Parquet file** (`datasets/<namespace>/<dataset-name>/data.parquet`) with the rows.

**2. A JSON metadata file** (`metadata/<namespace>/<dataset-name>/dataset.json`) describing the dataset:

```json
{
  "namespace": "oecd",
  "id": "dsd_sha_df_sha",
  "indexing-description": "OECD Dataset - Health expenditure and financing\nA System of Health Accounts 2011 provides an updated and systematic description of the financial flows related to the consumption of healthcare goods and services.",
  "usage-description": "OECD Dataset - Health expenditure and financing\nA System of Health Accounts 2011 provides an updated and systematic description of the financial flows related to the consumption of healthcare goods and services.\nDimensions:\n\t- ASSET_TYPE: Asset type. Possible values: \"Infrastructure\", \"Intellectual property products\", ..."
}
```

- The `indexing-description` is **embedded into the S3 Vectors index** (so the agent can discover the dataset).
- The `usage-description` is **injected into the prompt** when the dataset is retrieved.

Upload both files:
```bash
aws s3 cp data.parquet s3://datasets-<account-id>/datasets/<namespace>/<dataset-name>/
aws s3 cp dataset.json s3://datasets-<account-id>/metadata/<namespace>/<dataset-name>/
```

The Glue table takes its column types from the Parquet schema, and the agent uses them when it filters a dataset: a numeric column (for example a `time_period` stored as `bigint`) is filtered with a number, a text column with a string. The `observation` column should hold numbers. A dataset whose observations are qualitative (for example "yes"/"no") works too: the agent then receives the column as text.

Two Lambda functions trigger automatically: one registers an external table in the Glue Data Catalog, the other embeds the `indexing-description` and adds a vector to the S3 Vectors index.

**Expanding codes to readable labels:** If your raw data uses internal codes, expand them to readable labels before writing the Parquet file:

```python
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

DIMENSION_LABELS = {
    "PT_P5L":  "Percentage of investment",
    "PT_P51G": "Percentage of gross fixed capital formation",
}

df = load_raw_data()
df["column-name"] = df["column-name"].map(DIMENSION_LABELS).fillna(df["column-name"])

pq.write_table(pa.Table.from_pandas(df), "data.parquet", compression="snappy")
```

Parquet's dictionary encoding stores each unique label exactly once, so expanding codes to full labels costs almost nothing on disk.

## Athena Engine

The agent reads the engine from the SSM parameter `/data-analyst/athena-engine`:

| Value | Engine | Workgroup | Results | SQL dialect |
| --- | --- | --- | --- | --- |
| `duckdb` (default in the Preview Regions) | Athena, powered by DuckDB | `datasets-duckdb-workgroup` | Managed query results, read as Apache Arrow | DuckDB |
| `v3` | Athena engine version 3 | `datasets-workgroup` | The query-results bucket, read with `GetQueryResults` | Trino |

To switch engine without a redeployment, change the parameter. New agent sessions use the new value:
```bash
aws ssm put-parameter --name /data-analyst/athena-engine --value v3 --overwrite
```
The next `cdk deploy` resets the parameter to the `athenaEngine` context value (`-c athenaEngine=v3|duckdb`).

Both engines read the same AWS Glue tables, so switching needs no data migration. Points to keep in mind with the DuckDB engine (Preview):
- Tables in Amazon S3 locations registered with AWS Lake Formation are not supported.
- Managed query results are kept for 24 hours, encrypted with an AWS owned key.
- The agent's SQL is checked before it runs: one read-only statement (`SELECT`, `WITH`, `DESCRIBE`, `SUMMARIZE`...), on tables only (no `read_parquet` or `s3://` paths), and at most 10,000 rows are returned. The IAM role of the agent cannot write to the Glue catalog.
- Pricing: DuckDB queries are billed for the compute they use (DPU-hours, per millisecond with a 100 ms minimum), engine version 3 queries for the data they scan (10 MB minimum). See [Amazon Athena pricing](https://aws.amazon.com/athena/pricing/).

## Local Development

### Query the Datasets from a Local DuckDB

With the [Athena extension for DuckDB](https://docs.aws.amazon.com/athena/latest/ug/connect-with-duckdb-extension.html) you can prototype the agent's SQL in a local DuckDB session (DuckDB 2.0.1) and run it on the deployed workgroup, joining the results with local data:
```python
import duckdb  # pip install duckdb==2.0.1

con = duckdb.connect()
con.execute("CREATE EXTENSION REPOSITORY IF NOT EXISTS aws.amazon.com")
con.execute("INSTALL athena FROM aws.amazon.com")
con.execute("LOAD athena FROM aws.amazon.com")
con.execute("CREATE SECRET athena_creds (TYPE aws, PROVIDER credential_chain, REGION 'us-east-1', REFRESH 'auto')")
con.execute("ATTACH 'athena://us-east-1/datasets-duckdb-workgroup' AS ath (TYPE athena, Secret 'athena_creds')")

con.sql("""SELECT ref_area, observation FROM ath.datasets.dataset_oecd_dsd_eo_df_eo
           WHERE measure = 'Gross domestic product, volume, growth' AND freq = 'Annual' AND time_period = '2026'
           ORDER BY observation DESC LIMIT 5""").show()
```
The secret uses the default credential chain. If your profile gets its credentials from a `credential_process`, export them first, for example with `eval $(aws configure export-credentials --format env)`. On Athena each query runs as a single statement: write prototypes as self-contained statements (CTEs instead of temporary tables).

### Run the Agent Locally
```bash
cd agent
python -m aws_data_analyst.data_analyst_agent_service
```
Starts the agent on `http://localhost:8080`. Requires AWS credentials configured for Bedrock, S3, etc.

### Run the UI Locally

Connecting to the remote AgentCore endpoint:
```bash
./scripts/start-ui-local.sh
```

Connecting to a local agent on localhost:
```bash
./scripts/start-ui-local.sh --local
```

The script retrieves configuration from CloudFormation, generates `.env.local`, and starts the dev server. Infrastructure must be deployed first.

### Continuous Integration

The [CI workflow](.github/workflows/ci.yml) runs on every pull request (including Dependabot security updates) and on pushes to `main`. It needs no AWS account or secrets: AWS is emulated with [moto](https://github.com/getmoto/moto) and in-test fakes, and the LLM is replaced by a scripted model, so the real agent and UI code paths run deterministically.

| Job | What it checks |
| --- | --- |
| UI - type-check & build | `tsc` on the web app and `vite build` |
| Agent - dependencies & service tests | pinned `agent/requirements.txt` resolves, and the agent service streams a full analysis (dataset search, sandboxed pandas over Athena, Plotly and matplotlib charts) over `/invocations`. Athena is emulated on an in-process DuckDB, so the agent's SQL really runs |
| Agent - container image (ARM64) | the AgentCore image builds and imports its runtime dependencies |
| E2E - UI (Playwright) & full stack | the built UI: Cognito sign-in and password change, SigV4-signed AgentCore invocation, rendering of every agent event, and a full-stack run against the real agent service |
| Infrastructure - CDK synth & cdk-nag | all stacks synthesize and pass the `AwsSolutions` checks |

Use the `CI status` check as the required status check in the branch protection rules. To run the checks locally:
```bash
# Agent service tests
cd agent
pip install -r requirements.txt -r requirements-test.txt
python -m pytest

# UI type-check, build and end-to-end tests (add E2E_AGENT_PYTHON for the full-stack test)
cd user-interface
npm ci && npm run typecheck && npm run build
npx playwright install chromium
E2E_AGENT_PYTHON=$(which python) npm run test:e2e
```

## Evaluation

One command line covers the whole evaluation. Run it from the `agent` directory with AWS credentials for the account where the stacks are deployed:

```bash
cd agent
python -m aws_data_analyst.evaluation --help
```

### What is measured

| Command | Measures | Runs against |
| --- | --- | --- |
| `retrieval` | Dataset search: mean reciprocal rank, recall@3 and query latency per embedding model | Development vector index (S3 Vectors) |
| `agent` | End-to-end answers: latency split into LLM, Athena, agent start-up and the rest; model cycles; Athena calls and failures; tokens and cost; answer quality scored by an LLM judge against reference answers | The deployed AgentCore runtime, as the web app uses it |
| `sql` | Latency, cost and result equality of the Athena query path (submit, wait, engine time, result fetch, DataFrame conversion), with no LLM, for one or more engine and result-format variants | The deployed runtime, measured from inside it |
| `references` | Computes the expected answers of the questions | Athena |
| `report`, `compare` | Markdown tables from a results file, and a paired before/after comparison | Local files |

The agent returns the latency breakdown in `metrics` of every result (`metrics.agent.timeline`, `metrics.query.calls` for the first 50 Athena calls, `metrics.service`), so the same data is available for any request from the UI or the API.

### Running the evaluation

```bash
# Dataset search (add --index to rebuild the development index first)
python -m aws_data_analyst.evaluation retrieval

# Expected answers of the questions (needed once, and after changing a reference script)
python -m aws_data_analyst.evaluation references

# End to end: 3 repetitions per question. The first runs on a fresh session (cold), the others on the same session (warm)
python -m aws_data_analyst.evaluation agent --label my-run --repetitions 3 --workers 3

# Query latency: 20 shuffled passes over the SQL corpus after 2 warm-up passes
python -m aws_data_analyst.evaluation sql --label my-run --repetitions 20 --warmup 2
python -m aws_data_analyst.evaluation sql --label my-run --concurrency 10 --repetitions 5 --only pl- agg- join-

# Engines and result formats measured in the same interleaved passes, one results file per variant
python -m aws_data_analyst.evaluation sql --label engines --variant v3:rows --variant duckdb:rows --variant duckdb:arrow
```

The `sql` command needs the runtime to accept benchmark requests, which is off by default. Deploy once with `cdk deploy AgentCoreStack -c enableBenchmarkMode=true`, and redeploy without the flag to switch it off.

Each run writes `dev/results/<label>/` (ignored by git) with the raw records (`agent.jsonl`, `sql.jsonl`) and a markdown report next to them. `python -m aws_data_analyst.evaluation report <file>` prints the report of any results file again.

Measurements to keep in mind when reading results:
- The LLM dominates end-to-end time and varies from run to run: the same question can take a different number of cycles and queries. Repeating a question twice with unchanged code gives total times whose geometric-mean ratio is within about ±11 % (95 % interval) over 24 questions, which each report prints as the "noise floor". Judge changes to the query path on the `sql` benchmark, and use Athena time per run and "total minus LLM" for end-to-end comparisons.
- The first request of a new session is slower, and the first requests right after a deployment much more so (the container image is pulled). Wait for a few requests before measuring.

### Evaluation data

Everything is in `data/evaluation/`:

| File | Content |
| --- | --- |
| `questions.json` | Natural-language questions for the `agent` command: ONS and OECD, small to 600 MB datasets, lookups, aggregations, multi-series and charts. Each lists the datasets expected to answer it. |
| `references/<question-id>.py`, `references.json` | A short pandas/SQL script per question that computes the expected answer, and its stored output. Questions without a script are run but not scored. |
| `retrieval_queries.json` | Short queries and their expected datasets for the `retrieval` command (the datasets of `questions.json` are added). |
| `sql_queries.json` | The SQL corpus of the `sql` command: point lookups in the form the agent generates, scans, aggregations and joins, in SQL valid on both engines. |

To add a question, append it to `questions.json` and write `references/<id>.py` (it receives `query_handler` and `sql(query)` and prints the expected answer), then run the `references` command.

### Comparing two versions

Deploy the new version, run the same commands with a different label, and compare the two result files. Items are paired by question or query id, and the speed-up is the baseline median divided by the new median.

```bash
python -m aws_data_analyst.evaluation compare ../dev/results/baseline/sql.jsonl ../dev/results/my-run/sql.jsonl
python -m aws_data_analyst.evaluation compare ../dev/results/baseline/agent.jsonl ../dev/results/my-run/agent.jsonl
```

Keep the question and query files, the model and the prompt unchanged between the two runs, unless they are the change under test. Raw results are not committed: keep the files of the baseline you compare against, and put the figures worth sharing in this README.

### Dataset search

`retrieval --index` embeds the description of every dataset (1,775 in the sample deployment) into a development index with each embedding model, then searches it with the 109 queries (83 short ONS queries and the questions that list their expected datasets). The search returns 3 datasets.

| Embedding model | Mean reciprocal rank | Mean recall@3 | Median query latency (ms) |
| --- | --- | --- | --- |
| amazon.nova-2-multimodal-embeddings-v1:0 (`nova`, default) | 0.59 | 69% | 433 |
| cohere.embed-v4:0 (`cohere`) | 0.59 | 67% | 389 |

These replace the figures of earlier versions, which came from a smaller index and ONS-only queries. The latency is the embedding plus the vector search, measured from a laptop.

### Engine comparison

`sql --variant` measures the Athena engines and result formats in the same interleaved passes, inside the runtime. Results of 20 passes over the 30 queries of `sql_queries.json` (median milliseconds):

| Variant | All queries | 10,000-row results | ≤ 100-row results | Result transfer, 10,000 rows | Athena cost per query |
| --- | --- | --- | --- | --- | --- |
| Engine version 3, `GetQueryResults` (previous default) | 2,554 | 3,210 | 1,565 | 2,046 | $0.000165 |
| DuckDB, `GetQueryResults` | 3,254 | 3,947 | 1,329 | 2,744 | |
| DuckDB, Apache Arrow `GetQueryResultStream` (default) | 1,274 | 1,261 | 1,281 | 122 | $0.000046 |

21 of the 30 queries return identical rows on both engines; the other 9 use `LIMIT` without `ORDER BY` and return the same number of rows.

End to end (26 questions, 3 repetitions, Claude Opus 5.5, warm sessions):

| Configuration | Median time to answer (s) | Athena time per answer, mean (s) | Mean score |
| --- | --- | --- | --- |
| Engine version 3, dataset loads in pandas (previous version) | 21.9 | 4.5 | 84% |
| Engine version 3, agent SQL | 24.5 | 4.6 | 83% |
| DuckDB + Arrow, agent SQL (default) | 21.8 | 3.3 | 83% |

With agent SQL, the queries return small results (median 14 rows), so the Arrow transfer saving matters less than in the SQL benchmark, and the agent issues more, smaller queries for simple lookups. The largest gains are on questions that previously loaded many datasets one by one.

### Model comparison

`agent --model <id>` (repeatable) runs the same questions on several models and reports each one. Results of one run of the 26 questions per model on the deployed agent, measured with Athena engine version 3 before the DuckDB engine and agent SQL were added (22 questions have a reference answer; the score is the LLM judge's mean over them, and one run per question is noisy, a few points either way):

| Model | Median time to answer (s) | p90 (s) | Mean cost per answer ($) | Mean score |
| --- | --- | --- | --- | --- |
| global.anthropic.claude-haiku-5-5 | 16.9 | 36.1 | 0.007 | 78% |
| global.anthropic.claude-sonnet-5-5 | 17.8 | 32.6 | 0.117 | 86% |
| global.anthropic.claude-opus-5-5 (default) | 24.1 | 34.8 | 0.192 | 80% |

## Next Steps
The system can work with any other dataset — simply upload its Parquet data file and JSON metadata file to the corresponding S3 bucket paths. See [Adding Your Own Datasets](#adding-your-own-datasets) for details.

To extend the agent further:
- Install the [strands-code-agent](https://pypi.org/project/strands-code-agent/) library and define custom Toolkits that expose your domain capabilities as importable Python functions.
- Read the [Strands Agents SDK documentation](https://strandsagents.com/) and the [Amazon Bedrock AgentCore documentation](https://docs.aws.amazon.com/bedrock/latest/userguide/agentcore.html).

## Cleanup

**1. Empty the S3 buckets** (ingestion bucket and Athena query-results bucket) before destroying stacks, otherwise CloudFormation will fail to delete them:
```bash
aws s3 rm s3://datasets-<account-id> --recursive
```

**2. Destroy the CloudFormation stacks:**
```bash
cd infrastructure
cdk destroy --all
```

## Notices
*Customers are responsible for making their own independent assessment of the information in this Guidance. This Guidance: (a) is for informational purposes only, (b) represents AWS current product offerings and practices, which are subject to change without notice, and (c) does not create any commitments or assurances from AWS and its affiliates, suppliers or licensors. AWS products or services are provided "as is" without warranties, representations, or conditions of any kind, whether express or implied. AWS responsibilities and liabilities to its customers are controlled by AWS agreements, and this Guidance is not part of, nor does it modify, any agreement between AWS and its customers.*

## Authors
* Emilio Monti
* Ozan Cihangir
* Luis Orus
