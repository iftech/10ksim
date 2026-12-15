"""Shared output helpers for discovery reports."""

import csv
from pathlib import Path


def save_csv(path: Path, rows: list):
    with path.open("w", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
