import time

from strands import tool
from strands.models import BedrockModel

from json_repair import repair_json

from strands_code_agent.code_agent import CodeAgent
from strands_code_agent.toolkits import Toolkit, VISUALIZATION_TOOLKIT, DATA_ANALYSIS_TOOLKIT
from strands_code_agent.utils import image_to_base64

PLOTLY_TOOLKIT = Toolkit(
    libraries=['plotly.*'],
    initialization_code="import plotly.express as px\nimport plotly.graph_objects as go",
    usage_instructions="""
When creating interactive charts, use plotly.express or plotly.graph_objects.
Save the figure to a JSON file with fig.write_json(), then call the visualize_interactive_chart tool with the file path.
Do NOT call fig.show() — there is no GUI.
""",
)

from aws_data_analyst.datasets_db import DatasetsDB
from aws_data_analyst.dataset_search_tool import DatasetSearch
from aws_data_analyst.bedrock_models import MODELS, DEFAULT_MODEL_ID, DEFAULT_TEMPERATURE
from aws_data_analyst.cloud_datasets import CloudDatasetLoader
from aws_data_analyst.infrastructure import ATHENA_ENGINE


DATASET_RETRIEVAL_TOPK = 3

SYSTEM_PROMPT = """You are an expert data-analyst answering user queries based on the available datasets.
You can use the python_repl tool to execute python code fetching data, and performing additional data processing with the pandas library.

Your answer has to be grounded on a dataset.
If you cannot find a suitable dataset to ground your question, set "supported_by_data" to `false` and explain in the answer text about the lack of a suitable dataset.

If you want to show an image to the user invoke the `visualize_image` tool.

For interactive charts (with zoom, pan, hover tooltips), use Plotly and the `visualize_interactive_chart` tool.

You can search additional datasets with the `search_datasets` tool.
For example, a more generic dataset can contain specific information about the user query once you apply a filter on its dimensions.

You should return a JSON object with the following format:
{
    "answer": "answer text",
    "supported_by_data": true / false
}

Pay attention to these guidelines:
- For the latest information about current population figures (how many people live in a region, current population counts, etc.), always retrieve the `mid-year-pop-est` dataset, instead of the old census data.
- Select the larger group available for fitering the observation dimensions (i.e. for the working people select "Economically Active" instead of "In Employment").
- The time columns can be in many different formats, and they are often in string format not ready to be sorted to be able to find the latest data.
- When asked for a single value (i.e. the latest figures) you should provide the `Not Seasonally Adjusted` value, if instead you are asked for a trend through time it might make sense to provide the `Seasonally Adjusted` values.
- Provide all the available data precision, without rounding.
- For the latest information about employment, always retrieve also the `labour-market` dataset. 
- For the number of deaths report primarily the Occurrence dimension, and secondarily the Registrations dimension
- If asked for a given age, provide information from the closest age-band containing this age in the dataset.
"""

SQL_DIALECTS = {
    'duckdb': """The SQL dialect is DuckDB (Amazon Athena, powered by DuckDB). Useful DuckDB features: `GROUP BY ALL`, `QUALIFY`,
`PIVOT`, `TRY_CAST`, `DESCRIBE <table>` (columns and types) and `SUMMARIZE <table>` (column statistics).
Times are in UTC.""",
    'v3': """The SQL dialect is Trino (Amazon Athena engine version 3).""",
}

QUERY_HANDLER_TOOLKIT = Toolkit(
    libraries=['aws_data_analyst.cloud_datasets', 'scipy'],
    initialization_code="""
from aws_data_analyst.cloud_datasets import CloudQueryHandler
query_handler = CloudQueryHandler()
""",
    usage_instructions=f"""
To load a dataset by Dataset-ID into a pandas dataframe, use the following code:
```python
df = query_handler.query_dataset('Dataset-ID', {{'dimension-name-1': 'value-1', ... , 'dimension-name-n': 'value-n'}})
```
A filter value is matched according to the column type: use a string for text columns and a number for numeric columns
(e.g. `{{'time_period': 2022}}` when `time_period` is numeric, never `'2022'`). A list of values matches any of them.
If a column or value is invalid the call raises an error that lists the available columns.

To compute a result in SQL (filters, aggregations, rankings, joins across datasets), run a query on the dataset tables:
```python
df = query_handler.run_sql("SELECT ref_area, SUM(observation) AS total FROM dataset_oecd_dsd_eo_df_eo WHERE ... GROUP BY ref_area ORDER BY total DESC")
```
- Each dataset is a table named `dataset_<namespace>_<id>`, in lower case with '-' replaced by '_': the Dataset-ID
  'oecd.dsd_eo_df_eo' is the table `dataset_oecd_dsd_eo_df_eo`, 'ons.mid-year-pop-est' is `dataset_ons_mid_year_pop_est`.
- {SQL_DIALECTS[ATHENA_ENGINE]}
- One read-only statement per call. Query tables by name: reading files or S3 paths is not allowed.
- Prefer SQL to pandas for filters, aggregations and joins, so that only the rows you need are returned: a call
  returns at most 10,000 rows. Add `ORDER BY` when the row order matters.
- Compare text columns with quoted strings and numeric columns with numbers.
""")


@tool
def visualize_image(image_path: str):
    """
    Load the given PNG image at `image_path` and visualize it on the user client application.

    Args:
        image_path: the path of the PNG image to be visualized.
    """
    pass


@tool
def visualize_interactive_chart(chart_path: str, chart_type: str = "plotly"):
    """
    Send an interactive chart to the client for rendering.
    The chart will be rendered as an interactive visualization with zoom, pan, and hover tooltips.

    First save the chart JSON to a file, then call this tool with the file path:
        fig = px.line(df, x='date', y='value')
        fig.write_json('/tmp/.../chart.json')
        visualize_interactive_chart(chart_path='/tmp/.../chart.json')

    Args:
        chart_path: Path to a JSON file containing the chart specification (written with fig.write_json() for Plotly).
        chart_type: Either "plotly" or "vega-lite".
    """
    pass


VISUALIZATION_TOOLS = ('visualize_image', 'visualize_interactive_chart')


def parse_answer(text):
    """The final answer as a dict with at least 'answer'. The model is asked for one JSON object, but it can
    also return plain text, or several JSON objects (repaired as a list): the last object with an answer wins."""
    data = repair_json(text, return_objects=True)
    if isinstance(data, list):
        data = next((d for d in reversed(data) if isinstance(d, dict) and 'answer' in d), None)
    if not isinstance(data, dict) or 'answer' not in data:
        data = {'answer': text}
    return data


class DataAnalystAgent:
    def __init__(self,
                 model_id=DEFAULT_MODEL_ID,
                 temperature=DEFAULT_TEMPERATURE,
                 history=None):
        self.model_id = model_id
        self.temperature = temperature
        self.cost = MODELS[model_id]['cost']

        self.datasets_loader = CloudDatasetLoader()
        self.datasets_db = DatasetsDB()
        self.tool_uses = {}
        self.pending_visualizations = {}
        self.timeline = []  # Latency timeline of the last request, see stream_async

        messages = []
        if history is not None:
            for role, msg in history:
                messages.append({
                    'role': role,
                    'content': [{'text': msg}]
                })

        self.agent = CodeAgent(
            system_prompt=SYSTEM_PROMPT,
            tools=[
                visualize_image,
                visualize_interactive_chart,
                DatasetSearch(self.datasets_db, self.datasets_loader).get_tool()
            ],
            toolkits=[
                DATA_ANALYSIS_TOOLKIT, VISUALIZATION_TOOLKIT, PLOTLY_TOOLKIT,
                QUERY_HANDLER_TOOLKIT,
            ],
            model=BedrockModel(**self.__model_config()),
            callback_handler=None,
            messages=messages,
        )

    def __model_config(self):
        config = {'model_id': self.model_id}
        # Some models (e.g. Claude 5.5) reject `temperature`: only send it when supported.
        if MODELS[self.model_id].get('supports_temperature', True) and self.temperature is not None:
            config['temperature'] = self.temperature
        return config

    def __load_visualization(self, toolUse):
        """Attach the image / chart spec to a visualization toolUse event, once its file exists."""
        try:
            if toolUse['name'] == 'visualize_image':
                toolUse['image'] = image_to_base64(toolUse['input']['image_path'])
            else:
                with open(toolUse['input']['chart_path'], 'r') as f:
                    toolUse['chart_spec'] = f.read()
        except (OSError, KeyError) as e:
            # Don't abort the whole analysis because one visualization is missing.
            return {"msg_type": "text", "text": f"⚠️ Could not load visualization ({toolUse['name']}): {e}"}
        return toolUse

    def prepare_prompt(self, query, datasets=None):
        if datasets is None:
            datasets = self.datasets_db.search_entries(query, topK=DATASET_RETRIEVAL_TOPK)

        prompt_buffer = [f"User Query: {query}"]
        if datasets:
            prompt_buffer.append("\nThe following are datasets whose descriptions are semantically similar to this query:")
            for dataset in datasets['entries']:
                metadata = self.datasets_loader.load_metadata(dataset['key'])
                prompt_buffer.append(metadata['usage-description'])
        return '\n'.join(prompt_buffer)

    def __post_process_result(self, response):
        response_data = parse_answer(str(response))

        metrics = response.metrics.get_summary()
        accumulated = metrics.get('accumulated_metrics', {})
        response_data['metrics'] = {
            'agent': {
                'total_cycles': metrics['total_cycles'],
                'total_duration': metrics['total_duration'],
                'input_tokens': metrics['accumulated_usage']['inputTokens'],
                'output_tokens': metrics['accumulated_usage']['outputTokens'],
                'model_latency_ms': accumulated.get('latencyMs'),  # Sum of Bedrock model-invocation latencies
                'tool_usage': {
                    name: {'call_count': u['execution_stats']['call_count'],
                           'total_time': u['execution_stats']['total_time']}
                    for name, u in metrics.get('tool_usage', {}).items()
                },
                'timeline': self.timeline,
                'on_demand_cost': metrics['accumulated_usage']['inputTokens'] * self.cost['on_demand']['input'] + metrics['accumulated_usage']['outputTokens'] * self.cost['on_demand']['output']
            }
        }
        executor_state = self.agent.python_repl.executor.state
        if 'query_handler' in executor_state:
            query_metrics = executor_state['query_handler'].metrics()
            datasets = []
            for dataset, count in query_metrics['datasets'].items():
                if dataset.startswith('dataset_'):  # table name used in SQL
                    dataset = self.datasets_loader.dataset_of_table(dataset) or dataset
                metadata = self.datasets_loader.load_metadata(dataset)
                if metadata is None:
                    continue
                datasets.append({
                    'key': dataset,
                    'title': metadata['title'],
                    'url': metadata['url'],
                    'count': count
                })
            query_metrics['datasets'] = datasets
            response_data['metrics']['query'] = query_metrics
        return response_data

    async def stream_async(self, message, datasets=None, cached=True):
        prompt = self.prepare_prompt(message, datasets=datasets)

        self.agent.python_repl.clear_state()
        self.timeline = []
        t_start = time.perf_counter()
        t_boundary = t_start
        agent_stream = self.agent.stream_async(prompt)
        async for event in agent_stream:
            if 'message' in event:
                # An assistant message completes when the model finishes generating it, a user
                # message holds the tool results: the time between two messages is therefore model
                # time (before an assistant message) or tool execution time (before a tool result).
                now = time.perf_counter()
                message = event['message']
                kind = 'llm' if message['role'] == 'assistant' else 'tools'
                self.timeline.append({
                    'kind': kind,
                    'start_ms': (t_boundary - t_start) * 1000,
                    'end_ms': (now - t_start) * 1000,
                    'tools': [c['toolUse']['name'] for c in message['content'] if 'toolUse' in c],
                })
                t_boundary = now

            if 'result' in event:
                t_result = time.perf_counter()
                result = self.__post_process_result(event['result'])
                result['metrics']['agent']['result_event_ms'] = (t_result - t_start) * 1000  # the gap since the last message is framework time
                result['metrics']['agent']['post_process_ms'] = (time.perf_counter() - t_result) * 1000
                yield {
                    'msg_type': 'result',
                    'result': result
                }
            elif 'message' in event:
                # Visualizations are streamed after the other tool results of the same batch
                # (e.g. the output of the code that produced them).
                visualizations = []
                for content in event['message']['content']:
                    if 'text' in content:
                        yield {"msg_type": "text", "text": content['text']}

                    elif 'toolUse' in content:
                        toolUse = content['toolUse']
                        self.tool_uses[toolUse['toolUseId']] = toolUse['name']
                        toolUse["msg_type"] = "toolUse"

                        if toolUse['name'] in VISUALIZATION_TOOLS:
                            # The model may batch the code writing the file and the visualize call
                            # in the same message: defer reading the file until the tools have run.
                            self.pending_visualizations[toolUse['toolUseId']] = toolUse
                            continue

                        yield toolUse

                    elif 'toolResult' in content:
                        toolResult = content['toolResult']
                        toolResult['name'] = self.tool_uses[toolResult['toolUseId']]

                        if toolResult['name'] in VISUALIZATION_TOOLS:
                            toolUse = self.pending_visualizations.pop(toolResult['toolUseId'], None)
                            if toolUse is not None:
                                visualizations.append(toolUse)
                            continue

                        toolResult["msg_type"] = "toolResult"
                        yield toolResult

                # The tool-result message is emitted after every tool of the batch has run,
                # so the files written by the code are now available.
                for toolUse in visualizations:
                    yield self.__load_visualization(toolUse)
