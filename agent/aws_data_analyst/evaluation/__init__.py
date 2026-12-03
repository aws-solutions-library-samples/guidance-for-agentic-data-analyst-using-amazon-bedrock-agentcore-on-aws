"""Evaluation of the data analyst: dataset retrieval, answer quality and latency of the deployed agent.

Run from the `agent` directory:  python -m aws_data_analyst.evaluation --help

This module is imported by the agent runtime (for the SQL benchmark mode), so it must stay free of
heavy imports: everything else lives in submodules loaded by the command line.
"""
from pathlib import Path


REPOSITORY_DIR = Path(__file__).parent.parent.parent.parent
EVALUATION_DIR = REPOSITORY_DIR / 'data' / 'evaluation'

RETRIEVAL_QUERIES_PATH = EVALUATION_DIR / 'retrieval_queries.json'  # short queries -> expected datasets
QUESTIONS_PATH = EVALUATION_DIR / 'questions.json'                  # natural-language questions for the agent
REFERENCE_SCRIPTS_DIR = EVALUATION_DIR / 'references'               # <question-id>.py computes the expected answer
REFERENCES_PATH = EVALUATION_DIR / 'references.json'                # expected answers, generated from the scripts
SQL_QUERIES_PATH = EVALUATION_DIR / 'sql_queries.json'              # SQL corpus for the query-latency benchmark
RESULTS_DIR = REPOSITORY_DIR / 'dev' / 'results'                    # results/<label>/{agent,sql,retrieval}.* (git-ignored)
