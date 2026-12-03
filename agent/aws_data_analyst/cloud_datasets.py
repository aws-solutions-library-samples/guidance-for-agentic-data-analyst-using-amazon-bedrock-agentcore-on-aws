import json
import threading
import time
from collections import Counter

import s3fs

from aws_data_analyst.infrastructure import S3_DATASETS_METADATA
from aws_data_analyst.athena_query import athena_query


S3 = s3fs.S3FileSystem()

LIMIT_RESULTS = 10000
MAX_CALL_RECORDS = 50  # Per-call latency records returned with the answer


class CloudDatasetLoader:
    def __init__(self) -> None:
        self.metadata = {}
        
        # Run a non-blocking pre-loading thread
        loading_thread = threading.Thread(target=self.__load_metadata, daemon=True)
        loading_thread.start()

    def __load_metadata(self):
        for namespace_uri in S3.ls(S3_DATASETS_METADATA):
            namespace = namespace_uri.split('/')[-1]
            for dataset_uri in S3.ls(namespace_uri):
                dataset_id = dataset_uri.split('/')[-1]
                self.load_metadata(f"{namespace}.{dataset_id}")

    def load_metadata(self, dataset_id):
        if dataset_id in self.metadata:
            return self.metadata[dataset_id]

        if '.' not in dataset_id:
            return None
        namespace, ds_id = dataset_id.split('.', 1)
        metadata_uri = f"{S3_DATASETS_METADATA}{namespace}/{ds_id}/dataset.json"
        try:
            metadata = json.load(S3.open(metadata_uri))
            self.metadata[dataset_id] = metadata
        except Exception as e:
            print(f"[{dataset_id}] Error loading dataset metadata from: {metadata_uri}\n{e}")
            metadata = None
        
        return metadata


class CloudQueryHandler:
    def __init__(self) -> None:
        self.datasets = Counter()
        self.latencies = []
        self.calls = []  # Per-call latency breakdown, see athena_query.run_athena_query

    def metrics(self):
        return {
            'datasets': dict(self.datasets),
            'latencies': self.latencies,
            'calls': self.calls[:MAX_CALL_RECORDS],
            'calls_total': len(self.calls),
        }

    def query_dataset(self, dataset_id, dimension_filters=None):
        start = time.time()
        stats = {'dataset_id': dataset_id, 'started_at': start}
        try:
            df = athena_query(dataset_id, dimension_filters=dimension_filters, limit=LIMIT_RESULTS, stats=stats)
            self.datasets[dataset_id] += 1  # only datasets that were actually loaded are reported to the user
        except Exception as e:
            # Failures before the query reaches Athena (invalid filter...) have no Athena stats
            stats.setdefault('error', f"{type(e).__name__}: {e}")
            raise
        finally:
            query_latency = time.time() - start
            self.latencies.append(query_latency)
            self.calls.append(stats)
        return df
