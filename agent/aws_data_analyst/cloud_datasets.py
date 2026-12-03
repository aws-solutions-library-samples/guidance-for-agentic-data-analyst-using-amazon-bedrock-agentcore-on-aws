import json
import re
import threading
import time
from collections import Counter

import s3fs

from aws_data_analyst.infrastructure import S3_DATASETS_METADATA
from aws_data_analyst.athena_query import athena_query, run_sql, table_name_of


S3 = s3fs.S3FileSystem()

LIMIT_RESULTS = 10000  # Rows returned to the agent by one call
TABLE_NAME = re.compile(r"\bdataset_[a-z0-9_]+", re.IGNORECASE)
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

    def dataset_of_table(self, table_name):
        """Dataset-ID of a table name (dataset_<namespace>_<id>), or None if unknown."""
        table_name = table_name.lower()
        for dataset_id in list(self.metadata):
            if table_name_of(dataset_id) == table_name:
                return dataset_id
        return None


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
        """Load one dataset, filtered on its dimensions (at most LIMIT_RESULTS rows)."""
        return self._call({'dataset_id': dataset_id}, [dataset_id],
                          lambda stats: athena_query(dataset_id, dimension_filters=dimension_filters, limit=LIMIT_RESULTS, stats=stats))

    def run_sql(self, sql):
        """Run one read-only SQL statement on the dataset tables (at most LIMIT_RESULTS rows are returned)."""
        tables = sorted({t.lower() for t in TABLE_NAME.findall(sql)})
        df = self._call({'dataset_id': 'sql', 'tables': tables}, tables,
                        lambda stats: run_sql(sql, max_rows=LIMIT_RESULTS, stats=stats))
        if df.attrs.get('truncated'):
            print(f"WARNING: the result has more than {LIMIT_RESULTS} rows and was truncated: "
                  "filter or aggregate in SQL to get a smaller result.")
        return df

    def _call(self, record, datasets, query):
        start = time.time()
        stats = dict(record, started_at=start)
        try:
            df = query(stats)
            for dataset in datasets:  # only datasets that were actually read are reported to the user
                self.datasets[dataset] += 1
        except Exception as e:
            # Failures before the query reaches Athena (invalid filter...) have no Athena stats
            stats.setdefault('error', f"{type(e).__name__}: {e}")
            raise
        finally:
            self.latencies.append(time.time() - start)
            self.calls.append(stats)
        return df
