"""Offline assessment CLI. See evaluation/README.md."""

import argparse
import json
from pathlib import Path

import yaml

from evaluation.assessment import assess
from evaluation.benchmark import load_scenario
from evaluation.execution import assess_execution
from evaluation.execution_schema import ExecutionAssessment, ExecutionEvidence
from evaluation.ingest import load_history, load_trace
from evaluation.preflight import assess_preflight
from evaluation.preflight_schema import PreflightAssessment, PreflightEvidence
from evaluation.report import compare, markdown
from evaluation.schemas import Pricing, Review, RunAssessment


def _read_assessments(path: Path) -> list[RunAssessment]:
    return [
        RunAssessment.model_validate(row)
        for row in json.loads(path.read_text(encoding="utf-8"))
    ]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    evaluate = commands.add_parser("assess")
    evaluate.add_argument("input", type=Path)
    evaluate.add_argument("--format", choices=("trace", "history"), default="trace")
    evaluate.add_argument("--group", required=True)
    evaluate.add_argument("--scenario")
    evaluate.add_argument("--provider")
    evaluate.add_argument("--tool-version")
    evaluate.add_argument("--sandbox-version")
    evaluate.add_argument("--sample-number", type=int)
    evaluate.add_argument(
        "--standard", choices=("auto", "v2", "operational"), default="auto"
    )
    evaluate.add_argument(
        "--review", type=Path, help="JSON array of structured reviewer records"
    )
    evaluate.add_argument(
        "--pricing", type=Path, help="YAML or JSON price configuration"
    )
    evaluate.add_argument("--out", type=Path, required=True)
    evaluate.add_argument(
        "--report", type=Path, help="Markdown report for one execution or run segment"
    )
    comparison = commands.add_parser("compare")
    comparison.add_argument("left", type=Path)
    comparison.add_argument("right", type=Path)
    comparison.add_argument("--out", type=Path, required=True)
    schema = commands.add_parser("schema")
    schema.add_argument("--out", type=Path, required=True)
    execution = commands.add_parser("assess-execution")
    execution.add_argument("input", type=Path)
    execution.add_argument(
        "--trace", type=Path, help="Optional Task 015 usage evidence"
    )
    execution.add_argument("--out", type=Path, required=True)
    commands.add_parser("execution-schema").add_argument(
        "--out", type=Path, required=True
    )
    preflight = commands.add_parser("assess-preflight")
    preflight.add_argument("input", type=Path)
    preflight.add_argument("--out", type=Path, required=True)
    commands.add_parser("preflight-schema").add_argument(
        "--out", type=Path, required=True
    )
    args = parser.parse_args()
    try:
        if args.command == "assess-preflight":
            evidence = PreflightEvidence.model_validate_json(args.input.read_bytes())
            result = assess_preflight(evidence).model_dump(mode="json")
        elif args.command == "preflight-schema":
            result = {
                "input": PreflightEvidence.model_json_schema(),
                "assessment": PreflightAssessment.model_json_schema(),
            }
        elif args.command == "execution-schema":
            result = {
                "input": ExecutionEvidence.model_json_schema(),
                "assessment": ExecutionAssessment.model_json_schema(),
            }
        elif args.command == "assess-execution":
            data = ExecutionEvidence.model_validate_json(args.input.read_bytes())
            run = None
            if args.trace:
                segments = load_trace(args.trace, "execution-reliability")
                run = next(
                    (
                        s
                        for s in segments
                        if (
                            s.metadata["execution_id"].value,
                            s.metadata["run_id"].value,
                        )
                        == (data.execution_id, data.run_id)
                    ),
                    None,
                )
                if run is None:
                    raise ValueError("No trace segment matches execution_id and run_id")
            result = assess_execution(data, run).model_dump(mode="json")
        elif args.command == "compare":
            result = compare(
                _read_assessments(args.left), _read_assessments(args.right)
            )
        elif args.command == "schema":
            result = {
                "assessment": RunAssessment.model_json_schema(),
                "review": Review.model_json_schema(),
                "pricing": Pricing.model_json_schema(),
            }
        else:
            runs = (
                load_history(args.input, args.group)
                if args.format == "history"
                else load_trace(
                    args.input,
                    args.group,
                    scenario=args.scenario,
                    provider=args.provider,
                    sample_number=args.sample_number,
                    tool_version=args.tool_version,
                    sandbox_version=args.sandbox_version,
                )
            )
            pricing = (
                Pricing.model_validate(
                    yaml.safe_load(args.pricing.read_text(encoding="utf-8"))
                )
                if args.pricing
                else Pricing()
            )
            reviews = {}
            if args.review:
                for row in json.loads(args.review.read_text(encoding="utf-8")):
                    review = Review.model_validate(row)
                    identity = review.execution_id, review.run_id
                    if identity in reviews:
                        raise ValueError(f"Duplicate review {identity}")
                    reviews[identity] = review
            assessments = []
            for run in runs:
                label = run.metadata["scenario_id"].value
                identity = (
                    run.metadata["execution_id"].value,
                    run.metadata["run_id"].value,
                )
                assessments.append(
                    assess(
                        run,
                        scenario=load_scenario(label)
                        if isinstance(label, str)
                        else None,
                        review=reviews.pop(identity, None),
                        pricing=pricing,
                        operational=None
                        if args.standard == "auto"
                        else args.standard == "operational",
                    )
                )
            if reviews:
                raise ValueError("Reviews include execution/run IDs absent from input")
            if args.report:
                if len(assessments) != 1:
                    raise ValueError(
                        "--report requires exactly one execution/run segment"
                    )
                args.report.write_text(markdown(assessments[0]), encoding="utf-8")
            result = [item.model_dump(mode="json") for item in assessments]
        args.out.write_text(
            json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )
    except (ValueError, TypeError, OSError, yaml.YAMLError) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
