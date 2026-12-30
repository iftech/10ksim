"""Validate and reload a pair of reliability summaries for a completed run."""

import hashlib
import json
import logging
from pathlib import Path
from typing import Optional

import pandas as pd

logger = logging.getLogger(__name__)


def _checksum(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def summary_paths(folder: Path) -> tuple[Path, Path]:
    return folder / "received.csv", folder / "sent.csv"


class ReliabilityCache:
    def __init__(self, folder: Path, inputs: dict, index: list[str]):
        self.manifest = folder / "reliability-cache.json"
        self.paths = summary_paths(folder)
        self.index = index
        # Keep URLs and other potentially private query parameters out of the manifest.
        key = json.dumps([1, inputs, index], sort_keys=True, default=str)
        self.key = hashlib.sha256(key.encode()).hexdigest()

    def record(self) -> None:
        """Only mark the pair reusable after both CSV writes succeeded."""
        try:
            checksums = [_checksum(path) for path in self.paths]
            self.manifest.write_text(json.dumps({"key": self.key, "checksums": checksums}))
        except OSError as error:
            logger.warning("Could not save reliability cache metadata: %s", error)

    def load(self) -> Optional[list[pd.DataFrame]]:
        try:
            info = json.loads(self.manifest.read_text())
            if not isinstance(info, dict) or info.get("key") != self.key:
                return None
            if info.get("checksums") != [_checksum(path) for path in self.paths]:
                logger.warning("Reliability summaries changed, rebuilding both")
                return None
            frames = [self._read(path) for path in self.paths]
        except FileNotFoundError:
            return None
        except (OSError, ValueError, KeyError, OverflowError) as error:
            logger.warning("Could not read reliability cache, rebuilding: %s", error)
            return None
        logger.info("Reusing reliability summaries from %s", self.manifest.parent)
        return frames

    def _read(self, path: Path) -> pd.DataFrame:
        # Keep Waku hashes, peer IDs and pod names literal, including leading zeroes.
        frame = pd.read_csv(path, dtype=str, keep_default_na=False, na_values=["nan"])
        for column in ("msgId", "shard"):
            if column in frame:
                frame[column] = frame[column].astype(int)
        for column in ("timestamp", "sentAt"):
            if column in frame:
                frame[column] = pd.to_datetime(frame[column], format="ISO8601")
        return frame.set_index(self.index).sort_index()
