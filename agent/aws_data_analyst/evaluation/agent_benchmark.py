"""End-to-end benchmark of the deployed agent: latency decomposition, cost and (with reference answers) quality.

Each question runs in its own AgentCore session: repetition 0 on a fresh session (cold), later repetitions on the
same session (warm). Questions run in parallel across `workers` sessions."""
import json
import time
from concurrent.futures import ThreadPoolExecutor

from aws_data_analyst.evaluation import QUESTIONS_PATH, REFERENCES_PATH, RESULTS_DIR
from aws_data_analyst.evaluation.runtime import AgentCoreClient, new_session_id


def load_questions(ids=None):
    questions = json.load(open(QUESTIONS_PATH))
    return [q for q in questions if not ids or q['id'] in ids]


def load_references():
    return json.load(open(REFERENCES_PATH)) if REFERENCES_PATH.exists() else {}


def run_once(client, question, repetition, session_id, model_id, evaluator, references):
    record = {'question_id': question['id'], 'category': question['category'], 'question': question['question'],
              'model_id': model_id, 'repetition': repetition, 'session_id': session_id, 'cold': repetition == 0,
              'started_at': time.time()}
    payload = {'message': question['question']}
    if model_id:
        payload['model_id'] = model_id
    try:
        events, timing = client.invoke(payload, session_id)
        record.update(timing)
        record['event_times'] = [(e.get('msg_type'), round(e['_t'], 3)) for e in events]
        for event in events:
            if event.get('msg_type') == 'datasets':
                record['retrieved'] = [d['key'] for d in event['datasets']['entries']]
                record['retrieval_metrics'] = event['datasets'].get('metrics')
            elif event.get('msg_type') == 'result' and 'result' not in record:
                record['result'] = event['result']
            elif 'error' in event and 'error' not in record:
                record['error'] = event['error']
        if 'result' not in record and 'error' not in record:
            record['error'] = 'no result event'
    except Exception as e:
        record['error'] = f"{type(e).__name__}: {e}"
    if evaluator and 'result' in record and references.get(question['id']):
        try:
            judgement = evaluator.evaluate(question['question'], references[question['id']], record['result']['answer'])
            record['score'], record['rationale'] = judgement['score'], judgement['rationale']
        except Exception as e:  # a judge failure must not lose the latency measurement
            record['judge_error'] = f"{type(e).__name__}: {e}"
    return record


def run_agent_benchmark(label, repetitions=3, workers=3, models=(None,), question_ids=None, judge=True):
    questions = load_questions(question_ids)
    references = load_references()
    evaluator = None
    if judge and references:
        from aws_data_analyst.evaluation.judge import DataAnalyst_Evaluator
        evaluator = DataAnalyst_Evaluator
    out = RESULTS_DIR / label / "agent.jsonl"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.unlink(missing_ok=True)
    client = AgentCoreClient()
    print(f"{len(questions)} questions x {repetitions} repetitions x {len(models)} model(s), {workers} workers; "
          f"{sum(q['id'] in references for q in questions)} questions have a reference answer")

    def run_question(job):
        model_id, question = job
        session_id = new_session_id()
        judge_agent = evaluator() if evaluator else None
        for repetition in range(repetitions):
            record = run_once(client, question, repetition, session_id, model_id, judge_agent, references)
            with open(out, 'a') as f:
                f.write(json.dumps(record) + '\n')
            status = f"ERROR {str(record.get('error'))[:80]}" if 'error' in record else f"ok score={record.get('score')}"
            print(f"{model_id or 'default'} {question['id']} rep{repetition} {status} {record.get('total_s', 0):.1f}s", flush=True)

    with ThreadPoolExecutor(workers) as pool:
        list(pool.map(run_question, [(m, q) for m in models for q in questions]))
    return out
