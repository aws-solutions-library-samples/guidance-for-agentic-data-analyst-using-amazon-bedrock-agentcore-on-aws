"""Server side of the SQL benchmark: runs queries inside the AgentCore runtime and streams one record each.

Running in the runtime removes the client-to-AWS network time from the measurement. The mode is disabled
unless the runtime has ENABLE_BENCHMARK_MODE=1 (deploy with `cdk deploy -c enableBenchmarkMode=true`).

Payload:
    {"benchmark": "sql",
     "queries": [{"id": "q1", "sql": "SELECT ..."} | {"id": "q2", "dataset_id": "ons.cpih01", "filters": {...}, "limit": 10000}],
     "variants": [{"engine": "v3", "result_format": "rows"}, {"engine": "duckdb", "result_format": "arrow"}],
     "passes": 1, "warmup": false, "concurrency": 1, "seed": 0}
One pass runs every (query, variant) pair once, in a random order (seeded), so that the variants are measured
interleaved under the same conditions. Records carry `variant` and `warmup`.
"""
import asyncio
import hashlib
import os
import random
import time

from aws_data_analyst.athena_query import athena_query, run_athena_query


def enabled():
    return os.environ.get('ENABLE_BENCHMARK_MODE') == '1'


def variant_name(variant):
    return f"{variant.get('engine') or 'default'}:{variant.get('result_format') or 'default'}"


def result_fingerprint(df):
    """Order-independent hash of a result, comparable across engines and result formats
    (values as text, numbers rounded to 9 significant digits)."""
    def text(value):
        if value is None or value != value:
            return 'NULL'
        try:
            return f"{float(value):.9g}"
        except (TypeError, ValueError):
            return str(value)
    rows = sorted('\x1f'.join(text(v) for v in row) for row in df.itertuples(index=False, name=None))
    return hashlib.sha256('\x1e'.join(rows).encode()).hexdigest()[:16]


def _execute(query, variant, pass_index, warmup):
    stats = {'query_id': query['id'], 'variant': variant_name(variant), 'pass': pass_index, 'warmup': warmup,
             'started_at': time.time()}
    options = {'engine': variant.get('engine'), 'result_format': variant.get('result_format')}
    try:
        if 'sql' in query:
            df = run_athena_query(query['sql'], stats=stats, **options)
        else:
            df = athena_query(query['dataset_id'], query.get('filters'), query.get('limit'), stats=stats, **options)
        stats['result_bytes'] = int(df.memory_usage(deep=True).sum())
        stats['fingerprint'] = result_fingerprint(df)
    except Exception as e:  # keep going: failures are part of the measurement
        stats.setdefault('error', f"{type(e).__name__}: {e}")
    return stats


async def run(payload):
    queries = payload['queries']
    variants = payload.get('variants') or [{}]
    warmup = bool(payload.get('warmup', False))
    concurrency = payload.get('concurrency', 1)
    rng = random.Random(payload.get('seed', 0))

    executions = 0
    for pass_index in range(payload.get('passes', 1)):
        jobs = [(q, v) for q in queries for v in variants]
        rng.shuffle(jobs)
        if concurrency <= 1:
            for query, variant in jobs:
                yield {'msg_type': 'benchmark_record', 'record': await asyncio.to_thread(_execute, query, variant, pass_index, warmup)}
        else:
            semaphore = asyncio.Semaphore(concurrency)

            async def one(query, variant):
                async with semaphore:
                    return await asyncio.to_thread(_execute, query, variant, pass_index, warmup)

            for future in asyncio.as_completed([one(q, v) for q, v in jobs]):
                yield {'msg_type': 'benchmark_record', 'record': await future}
        executions += len(jobs)
    yield {'msg_type': 'benchmark_done', 'executions': executions}
