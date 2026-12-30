"""Per-run cache for replaying completed analysis inputs, never analysis results."""

import argparse
import gzip
import hashlib
import json
import logging
import zlib
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from pathlib import Path
from tempfile import NamedTemporaryFile

logger = logging.getLogger(__name__)


def add_cache_arguments(parser: argparse.ArgumentParser) -> None:
    cache = parser.add_mutually_exclusive_group()
    cache.add_argument("--cache", action="store_true", help="Reuse matching analysis inputs")
    cache.add_argument(
        "--refresh-cache", action="store_true", help="Fetch fresh inputs and update the cache"
    )


def fingerprint(*inputs: object) -> str:
    """Version the on-disk format and keep query parameters out of filenames."""
    key = json.dumps([1, *inputs], sort_keys=True, default=str)
    return hashlib.sha256(key.encode()).hexdigest()


def file_source(folder: Path, pattern: str) -> dict | None:
    """Track local inputs without re-reading every log on a cache hit."""
    try:
        folder = folder.resolve()
        files = {}
        for path in folder.glob(pattern):
            if path.is_file():
                stat = path.stat()
                files[str(path.relative_to(folder))] = (stat.st_size, stat.st_mtime_ns)
        return {"folder": str(folder), "files": files} if files else None
    except OSError as error:
        logger.warning("Cannot identify local files for caching: %s", error)
        return None


def checksum(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


@dataclass(frozen=True)
class AnalysisCache:
    folder: Path
    refresh: bool = False

    def load(self, kind: str, inputs: object):
        if self.refresh:
            return None
        path = self.folder / kind / f"{fingerprint(inputs)}.json.gz"
        try:
            with gzip.open(path, "rt", encoding="utf-8") as stream:
                return json.load(stream)
        except FileNotFoundError:
            return None
        except (OSError, EOFError, ValueError, zlib.error) as error:
            logger.warning("Ignoring unreadable cache entry %s: %s", path, error)
            return None

    def store(self, kind: str, inputs: object, data: object) -> None:
        path = self.folder / kind / f"{fingerprint(inputs)}.json.gz"
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            # Readers should never see a partially written response from another worker.
            tmp = NamedTemporaryFile(dir=path.parent, delete=False)
            try:
                with tmp:
                    with gzip.open(tmp, "wt", encoding="utf-8", compresslevel=1) as stream:
                        json.dump(data, stream, separators=(",", ":"))
                Path(tmp.name).replace(path)
            finally:
                Path(tmp.name).unlink(missing_ok=True)
        except (OSError, ValueError, TypeError) as error:
            logger.warning("Could not cache %s: %s", kind, error)


# Keep the existing one-argument post-run hooks. Pass the cache explicitly to pool workers.
current_cache: ContextVar[AnalysisCache | None] = ContextVar("analysis_cache", default=None)


@contextmanager
def using_cache(cache: AnalysisCache | None):
    token = current_cache.set(cache)
    try:
        yield
    finally:
        current_cache.reset(token)
