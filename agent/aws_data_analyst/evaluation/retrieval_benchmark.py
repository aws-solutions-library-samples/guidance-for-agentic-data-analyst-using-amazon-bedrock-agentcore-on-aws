"""Dataset search: quality (mean reciprocal rank, recall) and latency of each embedding model.

Queries are the short queries in retrieval_queries.json plus the questions of questions.json that list
their expected `datasets`. Each embedder is evaluated against its own development vector index, rebuilt from
the dataset metadata with --index."""
import json
import statistics
from concurrent.futures import ThreadPoolExecutor

import boto3

from aws_data_analyst.datasets_db import DatasetsDB, EMBEDDERS
from aws_data_analyst.evaluation import QUESTIONS_PATH, RESULTS_DIR, RETRIEVAL_QUERIES_PATH
from aws_data_analyst.data_analyst_agent import DATASET_RETRIEVAL_TOPK
from aws_data_analyst.infrastructure import S3_DATA_BUCKET, get_vectordb_configuration


def load_queries():
    queries = json.load(open(RETRIEVAL_QUERIES_PATH))
    queries += [{'query': q['question'], 'datasets': q['datasets']} for q in json.load(open(QUESTIONS_PATH)) if q.get('datasets')]
    return queries


def iterate_metadata():
    """(dataset_id, indexing description) of every dataset in the data bucket."""
    s3 = boto3.client('s3')
    keys = [obj['Key'] for page in s3.get_paginator('list_objects_v2').paginate(Bucket=S3_DATA_BUCKET, Prefix='metadata/')
            for obj in page.get('Contents', []) if obj['Key'].endswith('/dataset.json')]

    def load(key):
        metadata = json.loads(s3.get_object(Bucket=S3_DATA_BUCKET, Key=key)['Body'].read())
        return f"{metadata['namespace']}.{metadata['id']}", metadata['indexing-description']

    with ThreadPoolExecutor(16) as pool:
        yield from pool.map(load, keys)


def dev_db(embedder):
    configuration = get_vectordb_configuration(dev=True)
    configuration['embedder_id'] = embedder
    return DatasetsDB(configuration)


def index_datasets(embedder):
    """Embed every dataset description into the development index. Returns the median embedding latency (s)."""
    db = dev_db(embedder)
    embedding_times = []
    datasets = list(iterate_metadata())
    for i, (dataset_id, description) in enumerate(datasets, 1):
        embedding_times.append(db.add_entry(dataset_id, description)['embedding'])
        if i % 100 == 0:
            print(f"indexed {i}/{len(datasets)}", flush=True)
    return statistics.median(embedding_times)


def evaluate_retrieval(embedder, index=False, verbose=False):
    from irmetrics.topk import rr, recall

    results = {'embedder': embedder}
    if index:
        results['embedding_median_s'] = index_datasets(embedder)
    db = dev_db(embedder)
    rr_scores, recall_scores, latencies = [], [], []
    for test in load_queries():
        result = db.search_entries(test['query'], topK=DATASET_RETRIEVAL_TOPK)
        retrieved = [entry['key'] for entry in result['entries']]
        rr_scores.append(rr(test['datasets'], retrieved))
        recall_scores.append(recall(test['datasets'], retrieved))
        latencies.append(result['metrics']['search'] + result['metrics']['embedding'])
        missing = set(test['datasets']) - set(retrieved)
        if verbose and missing:
            print(f"\nQuery: {test['query']}\n  retrieved: {retrieved}\n  missing: {sorted(missing)}")
    results.update(queries=len(rr_scores), mean_reciprocal_rank=statistics.mean(rr_scores), mean_recall=statistics.mean(recall_scores),
                   median_latency_s=statistics.median(latencies))
    return results


def run_retrieval_benchmark(label, embedders=None, index=False, verbose=False):
    from aws_data_analyst.evaluation.report import table

    results = [evaluate_retrieval(e, index, verbose) for e in (embedders or EMBEDDERS)]
    markdown = table(['Embedder', 'Queries', 'Mean reciprocal rank', f'Mean recall@{DATASET_RETRIEVAL_TOPK}', 'Median query latency (ms)'],
                     [[r['embedder'], r['queries'], f"{r['mean_reciprocal_rank']:.2f}", f"{r['mean_recall']:.0%}",
                       f"{r['median_latency_s'] * 1000:.0f}"] for r in results])
    out = RESULTS_DIR / label
    out.mkdir(parents=True, exist_ok=True)
    (out / 'retrieval.json').write_text(json.dumps(results, indent=2))
    return markdown
