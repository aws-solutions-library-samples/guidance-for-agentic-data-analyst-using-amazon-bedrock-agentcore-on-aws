"""Reference answers: each question with a script in data/evaluation/references/<question-id>.py has its expected answer
computed by that script (plain pandas over the dataset tables), and the printed output stored in references.json.

Scripts get `query_handler` (the agent's own CloudQueryHandler) and `sql(query)` (a DataFrame from any Athena query)
in their namespace, and print the expected answer. Datasets are static once uploaded, so the references are stored."""
import contextlib
import io
import json
import traceback

from aws_data_analyst.evaluation import REFERENCE_SCRIPTS_DIR, REFERENCES_PATH
from aws_data_analyst.evaluation.agent_benchmark import load_questions


def compute_references(question_ids=None):
    from aws_data_analyst.athena_query import run_athena_query
    from aws_data_analyst.cloud_datasets import CloudQueryHandler

    references = json.load(open(REFERENCES_PATH)) if REFERENCES_PATH.exists() else {}
    for question in load_questions(question_ids):
        script = REFERENCE_SCRIPTS_DIR / f"{question['id']}.py"
        if not script.exists():
            print(f"{question['id']}: no reference script (the question is not scored)")
            continue
        output = io.StringIO()
        try:
            with contextlib.redirect_stdout(output):
                exec(script.read_text(), {'query_handler': CloudQueryHandler(), 'sql': run_athena_query})
        except Exception:
            print(f"{question['id']}: FAILED\n{traceback.format_exc()}")
            continue
        references[question['id']] = output.getvalue().strip()
        print(f"{question['id']}: {references[question['id']][:200]}")
    REFERENCES_PATH.write_text(json.dumps(references, indent=2, ensure_ascii=False) + '\n')
