"""The evaluation tooling: data files, in-runtime SQL benchmark mode and reports."""
import asyncio
import json

import offline_aws  # noqa: F401 - must come before the aws_data_analyst imports
from aws_data_analyst.evaluation import QUESTIONS_PATH, REFERENCES_PATH, REFERENCE_SCRIPTS_DIR, RETRIEVAL_QUERIES_PATH, SQL_QUERIES_PATH
from aws_data_analyst.evaluation import report, sql_runtime


def test_evaluation_data_is_consistent():
    questions = json.load(open(QUESTIONS_PATH))
    ids = [q['id'] for q in questions]
    assert len(ids) == len(set(ids))
    references = json.load(open(REFERENCES_PATH))
    assert set(references) <= set(ids)
    for script in REFERENCE_SCRIPTS_DIR.glob('*.py'):
        assert script.stem in ids, f"reference script without question: {script.name}"
    sql_ids = [q['id'] for q in json.load(open(SQL_QUERIES_PATH))]
    assert len(sql_ids) == len(set(sql_ids))
    for query in json.load(open(RETRIEVAL_QUERIES_PATH)):
        assert all('.' in d for d in query['datasets']), "dataset keys are '<namespace>.<id>'"


def test_sql_benchmark_mode_is_disabled_by_default(monkeypatch):
    monkeypatch.delenv('ENABLE_BENCHMARK_MODE', raising=False)
    assert not sql_runtime.enabled()
    monkeypatch.setenv('ENABLE_BENCHMARK_MODE', '1')
    assert sql_runtime.enabled()


def collect(payload):
    async def run():
        return [m async for m in sql_runtime.run(payload)]
    return asyncio.run(run())


VARIANTS = [{'engine': 'v3', 'result_format': 'rows'}, {'engine': 'duckdb', 'result_format': 'rows'},
            {'engine': 'duckdb', 'result_format': 'arrow'}]


def test_sql_benchmark_interleaves_variants_and_records_latency_breakdown():
    queries = [{'id': 'raw', 'sql': 'SELECT time, observation FROM dataset_ons_labour_market_test ORDER BY time'},
               {'id': 'ds', 'dataset_id': 'ons.labour-market-test', 'filters': {'geography': 'France'}, 'limit': 5}]
    messages = collect({'queries': queries, 'variants': VARIANTS, 'passes': 2, 'warmup': True})
    records = [m['record'] for m in messages if m['msg_type'] == 'benchmark_record']
    assert len(records) == 12 and messages[-1] == {'msg_type': 'benchmark_done', 'executions': 12}
    assert {r['variant'] for r in records} == {'v3:rows', 'duckdb:rows', 'duckdb:arrow'} and all(r['warmup'] for r in records)
    for r in records:
        assert 'error' not in r, r
        assert r['total_ms'] >= r['submit_ms'] + r['wait_ms'] + r['fetch_ms']
    # The same query gives the same result on every engine and result format
    for query_id in ('raw', 'ds'):
        assert len({r['fingerprint'] for r in records if r['query_id'] == query_id}) == 1
    assert {r['rows'] for r in records if r['query_id'] == 'raw'} == {4}


def test_sql_benchmark_reports_failures_without_stopping():
    queries = [{'id': 'bad', 'dataset_id': 'ons.labour-market-test', 'filters': {'nope': 1}},
               {'id': 'raw', 'sql': 'SELECT COUNT(*) AS n FROM dataset_ons_labour_market_test'}]
    records = {m['record']['query_id']: m['record'] for m in collect({'queries': queries}) if m['msg_type'] == 'benchmark_record'}
    assert 'Unknown column' in records['bad']['error'] and 'error' not in records['raw']


def test_result_fingerprint_ignores_row_order_and_number_types():
    import pandas as pd
    a = pd.DataFrame({'x': ['a', 'b'], 'y': [1, 2.5]})
    b = pd.DataFrame({'x': ['b', 'a'], 'y': ['2.5', '1']})
    assert sql_runtime.result_fingerprint(a) == sql_runtime.result_fingerprint(b)


def sql_record(query_id, total, repetition):
    return {'query_id': query_id, 'repetition': repetition, 'warmup': False, 'total_ms': total, 'submit_ms': 50, 'wait_ms': total - 100,
            'fetch_ms': 40, 'convert_ms': 10, 'rows': 10, 'polls': 5, 'fingerprint': 'f'}


def test_report_and_paired_comparison():
    ids = [q['id'] for q in json.load(open(SQL_QUERIES_PATH))][:3]
    base = [sql_record(i, 2000 + r, r) for i in ids for r in range(5)]
    new = [sql_record(i, 1000 + r, r) for i in ids for r in range(5)]
    assert ids[0] in report.sql_report(base)
    comparison = report.compare('sql', base, new)
    assert 'Geometric-mean speed-up over 3 paired items: 2.00x' in comparison
    assert '3 of 3 queries identical' in comparison
