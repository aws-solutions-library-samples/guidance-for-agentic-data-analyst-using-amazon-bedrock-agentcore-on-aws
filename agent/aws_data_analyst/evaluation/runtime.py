"""Client of the deployed AgentCore runtime, with client-side timing."""
import json
import time
import uuid

import boto3
from botocore.config import Config

from aws_data_analyst.infrastructure import AGENT_ARN


def new_session_id():
    """A new runtime session: the first request on it is a cold start (session ids need >= 33 characters)."""
    return f"eval-{uuid.uuid4().hex}-{uuid.uuid4().hex[:8]}"


class AgentCoreClient:
    def __init__(self, agent_arn=AGENT_ARN):
        self.agent_arn = agent_arn
        self.client = boto3.client('bedrock-agentcore', config=Config(
            read_timeout=900, retries={'max_attempts': 1}, max_pool_connections=50))

    def invoke(self, payload, session_id=None, on_event=None):
        """Invoke the runtime and read the whole event stream.

        Returns (events, timing). Every event gets `_t`, the seconds since the request was sent.
        timing: headers_s (time until the runtime accepted the request: includes any cold start),
        first_event_s and total_s.
        """
        t0 = time.perf_counter()
        response = self.client.invoke_agent_runtime(
            agentRuntimeArn=self.agent_arn, runtimeSessionId=session_id or new_session_id(),
            contentType='application/json', accept='text/event-stream', payload=json.dumps(payload).encode())
        t_headers = time.perf_counter() - t0
        events, t_first = [], None
        for line in response['response'].iter_lines(chunk_size=1):
            if not line:
                continue
            line = line.decode('utf-8')
            if line.startswith('data: '):
                line = line[6:]
            now = time.perf_counter() - t0
            t_first = now if t_first is None else t_first
            try:
                msg = json.loads(line)
                if isinstance(msg, str):  # errors are double-encoded
                    msg = json.loads(msg)
            except json.JSONDecodeError:
                msg = {'raw': line}
            msg['_t'] = now
            events.append(msg)
            if on_event:
                on_event(msg)
        return events, {'headers_s': t_headers, 'first_event_s': t_first, 'total_s': time.perf_counter() - t0}

    def answer(self, question, model_id=None, session_id=None):
        payload = {'message': question}
        if model_id:
            payload['model_id'] = model_id
        events, _ = self.invoke(payload, session_id)
        for event in events:
            if 'error' in event:
                raise Exception(event['error'])
            if event.get('msg_type') == 'result':
                return event['result']
        raise Exception('The agent returned no result')


if __name__ == "__main__":
    from argparse import ArgumentParser

    parser = ArgumentParser(description="Ask the deployed agent a question and print the streamed messages.")
    parser.add_argument("question", nargs='?', default="What is the population of Cambridge?")
    args = parser.parse_args()
    events, timing = AgentCoreClient().invoke({'message': args.question})
    for event in events:
        print(f"MSG: {event}")
    print(timing)
