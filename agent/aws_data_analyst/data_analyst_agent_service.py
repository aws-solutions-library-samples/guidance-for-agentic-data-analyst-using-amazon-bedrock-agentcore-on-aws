import time

PROCESS_START = time.time()

from aws_data_analyst import solution_user_agent  # noqa: F401 - registers the AWS Solutions user-agent hook; import first

from bedrock_agentcore.runtime import BedrockAgentCoreApp

from aws_data_analyst.bedrock_models import DEFAULT_MODEL_ID
from aws_data_analyst.data_analyst_agent import DATASET_RETRIEVAL_TOPK
from aws_data_analyst.datasets_db import DatasetsDB
from aws_data_analyst.cloud_datasets import CloudDatasetLoader


app = BedrockAgentCoreApp()

datasets_db = DatasetsDB()
datasets_loader = CloudDatasetLoader()
REQUEST_COUNT = 0


@app.entrypoint
async def invoke(payload):
    from aws_data_analyst.data_analyst_agent import DataAnalystAgent

    if payload.get('benchmark'):
        from aws_data_analyst.evaluation import sql_runtime
        if not sql_runtime.enabled():
            yield {'error': 'benchmark mode is disabled (ENABLE_BENCHMARK_MODE)'}
            return
        async for msg in sql_runtime.run(payload):
            yield msg
        return

    global REQUEST_COUNT
    t_request = time.perf_counter()
    request_index = REQUEST_COUNT
    REQUEST_COUNT += 1

    user_message = payload['message']
    history = payload.get('history')
    model_id = payload.get('model_id', DEFAULT_MODEL_ID)
    
    datasets = datasets_db.search_entries(user_message, topK=DATASET_RETRIEVAL_TOPK)
    t_searched = time.perf_counter()
    for dataset in datasets['entries']:
        metadata = datasets_loader.load_metadata(dataset['key'])
        dataset['title'] = metadata['title']
        dataset['url'] = metadata['url']
    t_metadata = time.perf_counter()
    yield {
        'msg_type': 'datasets',
        'datasets': datasets
    }

    agent = DataAnalystAgent(model_id=model_id, history=history)
    t_agent = time.perf_counter()
    async for msg in agent.stream_async(user_message, datasets):
        if msg.get('msg_type') == 'result':
            # Server-side latency of the stages preceding the agent loop (ms), see dev/benchmark.md
            msg['result']['metrics']['service'] = {
                'request_index': request_index,  # 0 = first request served by this runtime process (cold)
                'process_age_s': time.time() - PROCESS_START,
                'dataset_search_ms': (t_searched - t_request) * 1000,
                'dataset_metadata_ms': (t_metadata - t_searched) * 1000,
                'agent_init_ms': (t_agent - t_metadata) * 1000,
                'agent_loop_ms': (time.perf_counter() - t_agent) * 1000,
                'total_ms': (time.perf_counter() - t_request) * 1000,
            }
        yield msg


if __name__ == "__main__":
    """
    To spin-up the Agent server locally run:
    python -m aws_data_analyst.data_analyst_agent_service
    """
    app.run()
