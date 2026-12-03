"""Markdown reports and paired comparisons of evaluation results (JSON-lines files written by the benchmarks)."""
import json
import math
import random
import re
import statistics as st
from collections import Counter, defaultdict

from aws_data_analyst.evaluation import QUESTIONS_PATH, SQL_QUERIES_PATH


def load(path):
    with open(path) as f:
        return [json.loads(line) for line in f]


def pct(xs, p):
    xs = sorted(xs)
    if not xs:
        return float('nan')
    k = (len(xs) - 1) * p / 100
    lo, hi = int(k), min(int(k) + 1, len(xs) - 1)
    return xs[lo] + (xs[hi] - xs[lo]) * (k - lo)


def bootstrap_ci(xs, fn=st.median, n=2000, seed=1):
    if len(xs) < 3:
        return float('nan'), float('nan')
    rng = random.Random(seed)
    s = sorted(fn([rng.choice(xs) for _ in xs]) for _ in range(n))
    return s[int(0.025 * n)], s[int(0.975 * n)]


def geo_mean(xs):
    return math.exp(sum(math.log(x) for x in xs) / len(xs))


def table(header, rows):
    out = ['| ' + ' | '.join(header) + ' |', '|' + '|'.join('---' for _ in header) + '|']
    out += ['| ' + ' | '.join(str(c) for c in r) + ' |' for r in rows]
    return '\n'.join(out)


def f(x, d=0):
    return 'n/a' if x is None or x != x else f"{x:,.{d}f}"


# ---------------------------------------------------------------- SQL benchmark
def sql_report(records):
    out = []
    recs = [r for r in records if not r.get('warmup')]
    queries = {q['id']: q for q in json.load(open(SQL_QUERIES_PATH))}
    by_q = defaultdict(list)
    for r in recs:
        by_q[r['query_id']].append(r)
    ok_of = lambda rs: [r for r in rs if 'error' not in r]  # noqa: E731
    out.append(f"## SQL benchmark: per query ({len(recs)} measured executions, milliseconds)\n")
    rows = []
    for qid, rs in by_q.items():
        ok = ok_of(rs)
        tot = [r['total_ms'] for r in ok]
        lo, hi = bootstrap_ci(tot)
        g = lambda k: st.median([r[k] for r in ok if k in r]) if any(k in r for r in ok) else None  # noqa: E731
        rows.append([qid, queries.get(qid, {}).get('category', '?'), len(ok), len(rs) - len(ok), f(g('rows')),
                     f(st.median(tot) if tot else None), f"{f(lo)}–{f(hi)}", f(pct(tot, 90)), f(pct(tot, 95)),
                     f(g('submit_ms')), f(g('wait_ms')), f(g('athena_EngineExecutionTimeInMillis')), f(g('athena_QueryQueueTimeInMillis')),
                     f(g('athena_TotalExecutionTimeInMillis')), f(g('fetch_ms')), f(g('convert_ms')), f(g('polls')),
                     f((g('athena_DataScannedInBytes') or 0) / 1e6, 1)])
    out.append(table(['query', 'category', 'ok', 'fail', 'rows', 'median', '95% CI', 'p90', 'p95', 'submit', 'wait', 'engine', 'queue',
                      'athena total', 'fetch', 'convert', 'polls', 'scanned MB'], rows))

    out.append("\n## SQL benchmark: per category (median of per-query medians)\n")
    cats = defaultdict(list)
    for qid, rs in by_q.items():
        if ok_of(rs):
            cats[queries.get(qid, {}).get('category', '?')].append(ok_of(rs))
    rows = []
    for cat, items in cats.items():
        med = lambda k: st.median([st.median([r.get(k, 0) for r in ok]) for ok in items])  # noqa: E731
        pooled = [r['total_ms'] for ok in items for r in ok]
        rows.append([cat, len(items), f(med('total_ms')), f(pct(pooled, 95)), f(med('submit_ms')), f(med('wait_ms')),
                     f(med('athena_EngineExecutionTimeInMillis')), f(med('fetch_ms')), f(med('convert_ms')),
                     f(geo_mean([st.median([r['total_ms'] for r in ok]) for ok in items]))])
    out.append(table(['category', 'queries', 'median total', 'p95 total (pooled)', 'submit', 'wait', 'engine', 'fetch', 'convert',
                      'geo-mean of medians'], rows))

    errors = Counter((r['query_id'], r['error'][:100]) for r in recs if 'error' in r)
    if errors:
        out.append("\n## SQL benchmark: errors\n")
        out.append(table(['query', 'error', 'count'], [[k[0], k[1], v] for k, v in errors.items()]))
    return '\n'.join(out)


# ---------------------------------------------------------------- Agent benchmark
def segments(r):
    """Latency components (ms) of one successful agent run."""
    m = r['result']['metrics']
    timeline = m['agent']['timeline']
    llm = sum(s['end_ms'] - s['start_ms'] for s in timeline if s['kind'] == 'llm')
    tools = sum(s['end_ms'] - s['start_ms'] for s in timeline if s['kind'] == 'tools')
    calls = m.get('query', {}).get('calls', [])
    athena = sum(c.get('total_ms', 0) for c in calls)
    svc = m['service']
    return {
        'client_total': r['total_s'] * 1000,
        'outside_service': r['total_s'] * 1000 - svc['total_ms'],  # session/runtime start and network, outside the entrypoint
        'search': svc['dataset_search_ms'] + svc['dataset_metadata_ms'],
        'init': svc['agent_init_ms'],
        'llm': llm, 'tools': tools, 'athena': athena, 'other_tools': tools - athena,
        'non_llm': r['total_s'] * 1000 - llm,
        'queries': len(calls), 'failed_queries': sum(1 for c in calls if 'error' in c or 'total_ms' not in c),
        'cycles': m['agent']['total_cycles'], 'cost': m['agent']['on_demand_cost'],
        'in_tok': m['agent']['input_tokens'], 'out_tok': m['agent']['output_tokens'],
    }


def _ok_runs(records):
    return [r for r in records if 'result' in r and 'error' not in r]


def agent_report(records):
    out = []
    ok = _ok_runs(records)
    out.append(f"{len(records)} runs, {len(ok)} returned a result, {len(records) - len(ok)} failed.\n")
    for r in records:
        if r not in ok:
            out.append(f"- FAILED {r['question_id']} rep{r['repetition']}: {str(r.get('error'))[:150]}")
    models = sorted({r.get('model_id') or 'default' for r in ok})
    for model in models:
        runs = [(r, segments(r)) for r in ok if (r.get('model_id') or 'default') == model]
        if len(models) > 1:
            out.append(f"\n# Model: {model}")
        out += _agent_model_report(runs)
    return '\n'.join(out)


def _agent_model_report(runs):
    out = []
    keys = ['client_total', 'outside_service', 'search', 'init', 'llm', 'tools', 'athena', 'other_tools', 'non_llm']
    for title, select in [('Cold (first request of a fresh session)', lambda r: r['cold']),
                          ('Warm (later requests on the same session)', lambda r: not r['cold'])]:
        sub = [s for r, s in runs if select(r)]
        if not sub:
            continue
        out.append(f"\n## {title}: n={len(sub)} (milliseconds)\n")
        rows = []
        for k in keys:
            xs = [s[k] for s in sub]
            lo, hi = bootstrap_ci(xs)
            rows.append([k, f(st.median(xs)), f"{f(lo)}–{f(hi)}", f(pct(xs, 90)), f(pct(xs, 95)), f(st.mean(xs))])
        out.append(table(['component', 'median', '95% CI of median', 'p90', 'p95', 'mean'], rows))
        total = sum(s['client_total'] for s in sub)
        out.append("\nShare of total time: " + ', '.join(f"{k} {sum(s[k] for s in sub) / total:.0%}"
                                                          for k in ['llm', 'athena', 'init', 'search', 'outside_service', 'other_tools']))
        out.append(f"\nAthena calls per run: median {st.median([s['queries'] for s in sub])}, mean {st.mean([s['queries'] for s in sub]):.1f}; "
                   f"failed calls: {sum(s['failed_queries'] for s in sub)} of {sum(s['queries'] for s in sub)}; "
                   f"model cycles: median {st.median([s['cycles'] for s in sub])}; cost per answer: median ${st.median([s['cost'] for s in sub]):.3f}; "
                   f"input tokens: median {f(st.median([s['in_tok'] for s in sub]))}")

    scored = [r for r, _ in runs if r.get('score') is not None]
    if scored:
        out.append(f"\n## Answer quality (LLM judge against reference answers): {len(scored)} scored runs, "
                   f"mean score {st.mean(r['score'] for r in scored):.0%}\n")

    out.append("\n## Per question (warm median in seconds; cold run in parentheses)\n")
    by_q = defaultdict(list)
    for r, s in runs:
        by_q[r['question_id']].append((r, s))
    rows = []
    for qid, items in by_q.items():
        warm = [s for r, s in items if not r['cold']]
        cold = [s for r, s in items if r['cold']]
        w = warm or cold
        calls = [c for r, _ in items for c in r['result']['metrics'].get('query', {}).get('calls', [])]
        scores = [r['score'] for r, _ in items if r.get('score') is not None]
        rows.append([qid, items[0][0]['category'], ', '.join(sorted({c['dataset_id'] for c in calls}))[:45],
                     f(st.median([s['client_total'] for s in w]) / 1000, 1) + (f" ({f(cold[0]['client_total'] / 1000, 1)})" if cold else ''),
                     f(st.median([s['llm'] for s in w]) / 1000, 1), f(st.median([s['athena'] for s in w]) / 1000, 1),
                     f(st.median([s['queries'] for s in w])), f(st.median([s['failed_queries'] for s in w])),
                     f(st.median([s['cycles'] for s in w])), f(st.median([s['cost'] for s in w]), 3),
                     f"{st.mean(scores):.0%}" if scores else 'n/a'])
    out.append(table(['question', 'category', 'datasets queried', 'total s', 'LLM s', 'Athena s', 'queries', 'failed', 'cycles', '$', 'score'], rows))

    calls = [c for r, _ in runs for c in r['result']['metrics'].get('query', {}).get('calls', [])]
    good = [c for c in calls if 'error' not in c and 'total_ms' in c]
    out.append(f"\n## Athena calls issued by the agent: {len(calls)} ({len(calls) - len(good)} failed; statistics cover the {len(good)} successful)\n")
    out.append(table(['field', 'median', 'p90', 'p95'], [
        [k, f(st.median([c[k] for c in good if k in c])), f(pct([c[k] for c in good if k in c], 90)), f(pct([c[k] for c in good if k in c], 95))]
        for k in ['total_ms', 'submit_ms', 'wait_ms', 'athena_EngineExecutionTimeInMillis', 'athena_QueryQueueTimeInMillis',
                  'fetch_ms', 'convert_ms', 'polls', 'rows'] if good]))
    errors = Counter(re.sub(r"\d+", "N", re.sub(r"'[^']*'", "'X'", c['error']))[:130] for c in calls if 'error' in c)
    if errors:
        out.append("\nFailed calls by error:\n")
        out.append(table(['error', 'count'], [[k, v] for k, v in errors.most_common(8)]))

    by_q_runs = defaultdict(dict)
    for r, s in runs:
        by_q_runs[r['question_id']][r['repetition']] = s
    rows = []
    for k in ['client_total', 'llm', 'athena', 'queries', 'cost']:
        ratios = [d[1][k] / d[2][k] for d in by_q_runs.values() if 1 in d and 2 in d and d[1][k] > 0 and d[2][k] > 0]
        if len(ratios) >= 3:
            lo, hi = bootstrap_ci(ratios, geo_mean)
            rows.append([k, len(ratios), f"{geo_mean(ratios):.2f}", f"{lo:.2f}–{hi:.2f}"])
    if rows:
        out.append("\n## Noise floor: geometric-mean ratio of repetition 1 / repetition 2 (same code, ideal 1.00)\n")
        out.append(table(['metric', 'questions', 'A/A ratio', '95% bootstrap CI'], rows))
    return out


# ---------------------------------------------------------------- Comparison
def compare(kind, base_records, new_records):
    """Paired comparison by query/question id. Speed-up = baseline median / new median (>1 is faster)."""
    if kind == 'sql':
        key = 'query_id'
        pick = lambda recs: [r for r in recs if not r.get('warmup') and 'error' not in r]  # noqa: E731
        metrics = {'total': lambda r: r['total_ms'], 'fetch': lambda r: r.get('fetch_ms', 0) + r.get('convert_ms', 0),
                   'wait': lambda r: r['wait_ms']}
        cat = {q['id']: q['category'] for q in json.load(open(SQL_QUERIES_PATH))}
    else:
        key = 'question_id'
        pick = lambda recs: [r for r in _ok_runs(recs) if not r['cold']]  # noqa: E731
        metrics = {'total': lambda r: segments(r)['client_total'], 'non_llm': lambda r: segments(r)['non_llm'],
                   'athena': lambda r: segments(r)['athena'], 'queries': lambda r: segments(r)['queries'],
                   'cost': lambda r: segments(r)['cost']}
        cat = {q['id']: q['category'] for q in json.load(open(QUESTIONS_PATH))}
    A, B = defaultdict(list), defaultdict(list)
    for r in pick(base_records):
        A[r[key]].append(r)
    for r in pick(new_records):
        B[r[key]].append(r)
    out = []
    if kind == 'sql':
        out.append(_compare_results(base_records, new_records, cat))
    for name, fn in metrics.items():
        rows, ratios, by_cat = [], [], defaultdict(list)
        for k in A:
            if k in B:
                a, b = st.median([fn(r) for r in A[k]]), st.median([fn(r) for r in B[k]])
                if a > 0 and b > 0:
                    ratios.append(a / b)
                    by_cat[cat.get(k, '?')].append(a / b)
                rows.append([k, cat.get(k, '?'), f(a, 2 if name == 'cost' else 0), f(b, 2 if name == 'cost' else 0), f"{a / b:.2f}x" if a > 0 and b > 0 else 'n/a'])
        out.append(f"\n### {name}: baseline vs new\n")
        out.append(table(['id', 'category', 'baseline median', 'new median', 'speed-up'], rows))
        if ratios:
            lo, hi = bootstrap_ci(ratios, geo_mean)
            out.append(f"\nGeometric-mean speed-up over {len(ratios)} paired items: {geo_mean(ratios):.2f}x (95% CI {lo:.2f}–{hi:.2f}); "
                       + ', '.join(f"{c}: {geo_mean(v):.2f}x" for c, v in by_cat.items()))
    return '\n'.join(out)


def _compare_results(base_records, new_records, cat):
    """Same rows on both sides? Compares the result fingerprints (see sql_runtime.result_fingerprint)."""
    def summary(records):
        by_q = defaultdict(lambda: {'rows': set(), 'fingerprints': set(), 'errors': 0, 'unordered_limit': False})
        for r in records:
            if r.get('warmup'):
                continue
            s = by_q[r['query_id']]
            sql = (r.get('query') or '').upper()
            s['unordered_limit'] |= ' LIMIT ' in sql and 'ORDER BY' not in sql
            if 'error' in r:
                s['errors'] += 1
            else:
                s['rows'].add(r.get('rows'))
                s['fingerprints'].add(r.get('fingerprint'))
        return by_q
    A, B = summary(base_records), summary(new_records)
    rows, same = [], 0
    for k in A:
        if k not in B:
            continue
        a, b = A[k], B[k]
        if a['errors'] or b['errors']:
            verdict = f"errors: {a['errors']} / {b['errors']}"
        elif None in a['fingerprints'] | b['fingerprints']:
            verdict = 'rows equal' if a['rows'] == b['rows'] else 'ROWS DIFFER'
        elif a['fingerprints'] == b['fingerprints'] and len(a['fingerprints']) == 1:
            verdict, same = 'identical', same + 1
        elif a['rows'] == b['rows'] and a['unordered_limit']:
            verdict = 'same row count (LIMIT without ORDER BY: any rows qualify)'
        else:
            verdict = 'DIFFERENT'
        rows.append([k, cat.get(k, '?'), '/'.join(str(x) for x in sorted(a['rows'] - {None})),
                     '/'.join(str(x) for x in sorted(b['rows'] - {None})), verdict])
    return (f"### Results: baseline vs new ({same} of {len(rows)} queries identical)\n\n"
            + table(['id', 'category', 'baseline rows', 'new rows', 'result'], rows))


def report(path):
    records = load(path)
    return (sql_report if 'query_id' in records[0] else agent_report)(records)
