from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path
from types import SimpleNamespace
from typing import Sequence

from src.analysis.post_run.service_discovery import run_service_discovery_analysis
from src.analysis.utils.log_utils import init_logger

logger = logging.getLogger(__name__)


def _resolve_output_folder(path: Path) -> Path:
    if path.name == "metadata.json":
        path = path.parent

    metadata_path = path / "metadata.json"
    if not metadata_path.exists():
        raise FileNotFoundError(f"metadata.json not found under `{path}`")

    return path


def _count_csv_rows(path: Path) -> int | None:
    if not path.exists():
        return None

    with path.open() as file:
        line_count = sum(1 for _ in file)

    return max(line_count - 1, 0)


def rerun_analysis(output_folder: Path, *, verbosity: str = "INFO") -> list:
    output_folder = _resolve_output_folder(output_folder)
    analysis_dir = output_folder / "analysis_data"
    analysis_dir.mkdir(parents=True, exist_ok=True)

    init_logger(logger, verbosity, analysis_dir / "rerun_service_discovery_analysis.log")

    metadata_path = output_folder / "metadata.json"
    metadata = json.loads(metadata_path.read_text())

    experiment = SimpleNamespace(
        metadata=metadata,
        output_folder=output_folder,
        metadata_log_path=metadata_path,
    )
    return run_service_discovery_analysis(experiment)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Rerun service discovery post-run analysis from an existing metadata.json."
    )
    parser.add_argument(
        "output_folder",
        type=Path,
        help="Experiment output folder, or the metadata.json file inside it.",
    )
    parser.add_argument(
        "--verbosity",
        default="INFO",
        help="Logging verbosity. Defaults to INFO.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    output_folder = _resolve_output_folder(args.output_folder)

    results = rerun_analysis(output_folder, verbosity=args.verbosity)
    analysis_dir = output_folder / "analysis_data"
    found_rows = _count_csv_rows(analysis_dir / "found_df.csv")

    print("Service discovery analysis rerun complete.")
    print(f"Output folder: {output_folder}")
    print(f"Analysis data: {analysis_dir}")
    if found_rows is not None:
        print(f"found_df.csv rows: {found_rows}")
    print("Results:")
    for result in results:
        print(f"- {result.name}: {result.status}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
