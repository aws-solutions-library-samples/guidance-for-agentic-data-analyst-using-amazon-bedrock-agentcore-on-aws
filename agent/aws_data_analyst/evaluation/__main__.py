"""Command line of the evaluation:  python -m aws_data_analyst.evaluation <command>   (run from the `agent` directory)

  retrieval   quality and latency of the dataset search, per embedding model
  references  compute the expected answers of the questions from data/evaluation/references/*.py
  agent       end-to-end run of the questions on the deployed agent: latency breakdown, cost and answer quality
  sql         latency of the Athena query path, measured inside the runtime (needs `-c enableBenchmarkMode=true`)
  report      markdown report of a result file
  compare     paired comparison of two result files of the same kind (baseline vs new)

Results are written to dev/results/<label>/ (git-ignored).
"""
from argparse import ArgumentParser

from aws_data_analyst.bedrock_models import MODELS


def main():
    parser = ArgumentParser(prog='python -m aws_data_analyst.evaluation', description=__doc__.split('\n\n')[0])
    commands = parser.add_subparsers(dest='command', required=True)

    p = commands.add_parser('retrieval', help="dataset search benchmark")
    p.add_argument('--label', default='retrieval')
    p.add_argument('--embedder', action='append', help="default: all embedders")
    p.add_argument('--index', action='store_true', help="rebuild the development vector index first")
    p.add_argument('--verbose', action='store_true', help="print the missed datasets")

    p = commands.add_parser('references', help="compute reference answers")
    p.add_argument('--questions', nargs='*')

    p = commands.add_parser('agent', help="end-to-end agent benchmark")
    p.add_argument('--label', required=True)
    p.add_argument('--repetitions', type=int, default=3, help="the first repetition is a cold session, the others are warm")
    p.add_argument('--workers', type=int, default=3, help="questions run in parallel")
    p.add_argument('--model', action='append', choices=list(MODELS), help="repeat to compare models (default: the agent default)")
    p.add_argument('--questions', nargs='*', help="question ids (default: all)")
    p.add_argument('--no-judge', action='store_true', help="skip the answer quality scoring")

    p = commands.add_parser('sql', help="Athena query latency benchmark")
    p.add_argument('--label', required=True)
    p.add_argument('--repetitions', type=int, default=20)
    p.add_argument('--warmup', type=int, default=2)
    p.add_argument('--concurrency', type=int, default=1)
    p.add_argument('--only', nargs='*', help="query id prefixes")
    p.add_argument('--variant', action='append',
                   help="engine:result_format to measure, repeatable, e.g. v3:rows duckdb:rows duckdb:arrow "
                        "(default: the configured engine and its result format). Each variant gets its own results file")

    p = commands.add_parser('report', help="markdown report of a results file")
    p.add_argument('path')

    p = commands.add_parser('compare', help="paired comparison of two results files")
    p.add_argument('baseline')
    p.add_argument('new')

    args = parser.parse_args()
    if args.command == 'retrieval':
        from aws_data_analyst.evaluation.retrieval_benchmark import run_retrieval_benchmark
        print(run_retrieval_benchmark(args.label, args.embedder, args.index, args.verbose))
    elif args.command == 'references':
        from aws_data_analyst.evaluation.references import compute_references
        compute_references(args.questions)
    elif args.command == 'agent':
        from aws_data_analyst.evaluation.agent_benchmark import run_agent_benchmark
        from aws_data_analyst.evaluation.report import report
        path = run_agent_benchmark(args.label, args.repetitions, args.workers, args.model or (None,), args.questions, not args.no_judge)
        markdown = report(path)
        path.with_suffix('.md').write_text(markdown + '\n')
        print(markdown)
    elif args.command == 'sql':
        from aws_data_analyst.evaluation.report import report
        from aws_data_analyst.evaluation.sql_benchmark import run_sql_benchmark
        for path in run_sql_benchmark(args.label, args.repetitions, args.warmup, args.concurrency, args.only,
                                      variants=args.variant):
            markdown = f"# {path.stem}\n\n" + report(path)
            path.with_suffix('.md').write_text(markdown + '\n')
            print(markdown)
    elif args.command == 'report':
        from aws_data_analyst.evaluation.report import report
        print(report(args.path))
    elif args.command == 'compare':
        from aws_data_analyst.evaluation.report import compare, load
        base, new = load(args.baseline), load(args.new)
        print(compare('sql' if 'query_id' in base[0] else 'agent', base, new))


if __name__ == '__main__':
    main()
