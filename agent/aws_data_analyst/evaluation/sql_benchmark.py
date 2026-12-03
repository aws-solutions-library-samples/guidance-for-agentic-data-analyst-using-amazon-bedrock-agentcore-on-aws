"""Latency of the Athena query path (`athena_query` / `run_athena_query`), measured inside the AgentCore runtime
without any LLM. One shuffled pass over the SQL corpus per invocation, all on one session so the runtime stays warm."""
import json

from aws_data_analyst.evaluation import RESULTS_DIR, SQL_QUERIES_PATH
from aws_data_analyst.evaluation.runtime import AgentCoreClient, new_session_id


def run_sql_benchmark(label, repetitions=20, warmup=2, concurrency=1, only=None, seed=0):
    queries = json.load(open(SQL_QUERIES_PATH))
    if only:
        queries = [q for q in queries if q['id'].startswith(tuple(only))]
    out = RESULTS_DIR / label / (f"sql_c{concurrency}.jsonl" if concurrency > 1 else "sql.jsonl")
    out.parent.mkdir(parents=True, exist_ok=True)
    out.unlink(missing_ok=True)

    client, session = AgentCoreClient(), new_session_id()
    written = 0
    passes = ([('warmup', i) for i in range(warmup)] + [('measured', i) for i in range(repetitions)])
    for kind, index in passes:
        payload = {'benchmark': 'sql', 'queries': queries, 'passes': 1, 'warmup': kind == 'warmup',
                   'concurrency': concurrency, 'seed': seed + len(passes) * (kind == 'measured') + index}

        def on_event(msg, kind=kind, index=index):
            nonlocal written
            if msg.get('msg_type') == 'benchmark_record':
                record = msg['record']
                record['repetition'] = index if kind == 'measured' else -1
                with open(out, 'a') as f:
                    f.write(json.dumps(record) + '\n')
                written += 1
            elif 'error' in msg:
                raise RuntimeError(msg['error'])

        _, timing = client.invoke(payload, session, on_event)
        print(f"{kind} pass {index}: {written} records, {timing['total_s']:.0f}s", flush=True)
    return out
