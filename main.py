"""Command-line entry point for the ORDER_DDS dimensional pipeline."""

import argparse
import sys
from collections.abc import Sequence
from datetime import date, datetime
from typing import NoReturn

from pipeline_dimensional_data.flow import DimensionalDataFlow


class _PipelineArgumentParser(argparse.ArgumentParser):
    def error(self, message: str) -> NoReturn:
        self.print_usage(sys.stderr)
        self.exit(1, f"{self.prog}: error: {message}\n")


def _parse_date(value: str) -> date:
    try:
        parsed = datetime.strptime(value, "%Y-%m-%d").date()
        if parsed.isoformat() == value:
            return parsed
    except ValueError:
        pass

    raise argparse.ArgumentTypeError(f"{value!r} must be a valid date in YYYY-MM-DD format")


def main(argv: Sequence[str] | None = None) -> NoReturn:
    """Validate the date window, run the pipeline, and exit with its status."""
    parser = _PipelineArgumentParser(description="Load the ORDER_DDS dimensional database.")
    parser.add_argument(
        "--start_date", required=True, type=_parse_date, metavar="YYYY-MM-DD",
        help="First order date to include",
    )
    parser.add_argument(
        "--end_date", required=True, type=_parse_date, metavar="YYYY-MM-DD",
        help="Last order date to include",
    )
    args = parser.parse_args(argv)
    if args.start_date > args.end_date:
        parser.error("--start_date must be on or before --end_date")

    result = DimensionalDataFlow().exec(args.start_date.isoformat(), args.end_date.isoformat())
    run_status = "SUCCESS" if result["success"] else "FAILED"
    print(f"Pipeline {run_status} | execution_id={result['execution_id']}")
    for task_name, task in result["tasks"].items():
        status = task.get("status") or ("SUCCESS" if task["success"] else "FAILED")
        print(f"  {task_name} | {status}")

    sys.exit(0 if result["success"] else 1)


if __name__ == "__main__":
    main()
