"""Server side of the SQL benchmark: runs queries inside the AgentCore runtime and streams one record each.

Running in the runtime removes the client-to-AWS network time from the measurement. The mode is disabled
unless the runtime has ENABLE_BENCHMARK_MODE=1 (deploy with `cdk deploy -c enableBenchmarkMode=true`).

Payload:
    {"benchmark": "sql",
     "queries": [{"id": "q1", "sql": "SELECT ..."} | {"id": "q2", "dataset_id": "ons.cpih01", "filters": {...}, "limit": 10000}],
     "passes": 1, "warmup": false, "concurrency": 1, "seed": 0}
One pass runs every query once, in a random order (seeded). Records carry `warmup` so the client can drop them.
"""
import asyncio
import os
import random
import time

from aws_data_analyst.athena_query import athena_query, run_athena_query


def enabled():
    return os.environ.get('ENABLE_BENCHMARK_MODE') == '1'


def _execute(query, pass_index, warmup):
    stats = {'query_id': query['id'], 'pass': pass_index, 'warmup': warmup, 'started_at': time.time()}
    try:
        if 'sql' in query:
            df = run_athena_query(query['sql'], stats=stats)
        else:
            df = athena_query(query['dataset_id'], query.get('filters'), query.get('limit'), stats=stats)
        stats['result_bytes'] = int(df.memory_usage(deep=True).sum())
    except Exception as e:  # keep going: failures are part of the measurement
        stats.setdefault('error', f"{type(e).__name__}: {e}")
    return stats


async def run(payload):
    queries = payload['queries']
    warmup = bool(payload.get('warmup', False))
    concurrency = payload.get('concurrency', 1)
    rng = random.Random(payload.get('seed', 0))

    executions = 0
    for pass_index in range(payload.get('passes', 1)):
        order = list(queries)
        rng.shuffle(order)
        if concurrency <= 1:
            for query in order:
                yield {'msg_type': 'benchmark_record', 'record': await asyncio.to_thread(_execute, query, pass_index, warmup)}
        else:
            semaphore = asyncio.Semaphore(concurrency)

            async def one(query):
                async with semaphore:
                    return await asyncio.to_thread(_execute, query, pass_index, warmup)

            for future in asyncio.as_completed([one(q) for q in order]):
                yield {'msg_type': 'benchmark_record', 'record': await future}
        executions += len(order)
    yield {'msg_type': 'benchmark_done', 'executions': executions}
