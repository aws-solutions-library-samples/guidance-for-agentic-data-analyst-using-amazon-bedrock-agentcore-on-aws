"""Latency of the Athena query path (`athena_query` / `run_athena_query`), measured inside the AgentCore runtime
without any LLM. One shuffled pass over (query, variant) pairs per invocation, all on one session so the runtime
stays warm. A variant is an engine and a result format, e.g. "v3:rows", "duckdb:rows", "duckdb:arrow": measuring
them in the same passes makes the comparison fair. Each variant is written to its own file."""
import json

from aws_data_analyst.evaluation import RESULTS_DIR, SQL_QUERIES_PATH
from aws_data_analyst.evaluation.runtime import AgentCoreClient, new_session_id


def parse_variant(text):
    engine, _, result_format = text.partition(':')
    return {'engine': engine or None, 'result_format': result_format or None}


def variant_file(label, variant, concurrency):
    suffix = '' if variant in (None, 'default:default') else '_' + variant.replace(':', '_')
    return RESULTS_DIR / label / (f"sql{suffix}" + (f"_c{concurrency}" if concurrency > 1 else "") + ".jsonl")


def run_sql_benchmark(label, repetitions=20, warmup=2, concurrency=1, only=None, seed=0, variants=None):
    queries = json.load(open(SQL_QUERIES_PATH))
    if only:
        queries = [q for q in queries if q['id'].startswith(tuple(only))]
    variants = [parse_variant(v) for v in (variants or [':'])]
    names = [f"{v['engine'] or 'default'}:{v['result_format'] or 'default'}" for v in variants]
    outputs = {name: variant_file(label, name if len(variants) > 1 else None, concurrency) for name in names}
    for path in outputs.values():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.unlink(missing_ok=True)

    client, session = AgentCoreClient(), new_session_id()
    written = 0
    passes = ([('warmup', i) for i in range(warmup)] + [('measured', i) for i in range(repetitions)])
    for kind, index in passes:
        payload = {'benchmark': 'sql', 'queries': queries, 'variants': variants, 'passes': 1, 'warmup': kind == 'warmup',
                   'concurrency': concurrency, 'seed': seed + len(passes) * (kind == 'measured') + index}

        def on_event(msg, kind=kind, index=index):
            nonlocal written
            if msg.get('msg_type') == 'benchmark_record':
                record = msg['record']
                record['repetition'] = index if kind == 'measured' else -1
                with open(outputs[record['variant']], 'a') as f:
                    f.write(json.dumps(record) + '\n')
                written += 1
            elif 'error' in msg:
                raise RuntimeError(msg['error'])

        _, timing = client.invoke(payload, session, on_event)
        print(f"{kind} pass {index}: {written} records, {timing['total_s']:.0f}s", flush=True)
    return list(outputs.values())
