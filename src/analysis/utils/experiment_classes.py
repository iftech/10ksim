"""Experiment class names a metadata filter should accept."""

import logging
from functools import lru_cache
from pathlib import Path
from typing import FrozenSet, Type, Union

from src.deployments.registry import registry

logger = logging.getLogger(__name__)

EXPERIMENTS_FOLDER = Path(__file__).resolve().parents[3] / "src" / "deployments" / "experiments"


@lru_cache(maxsize=None)
def subclass_names(base: Type, *, folder: Union[str, Path] = EXPERIMENTS_FOLDER) -> FrozenSet[str]:
    """Names of every registered experiment class that is `base` or a subclass of it."""
    folder = Path(folder)
    if not folder.is_dir():
        raise FileNotFoundError(f"Experiments folder not found for class scan: `{folder}`")
    registry.scan(str(folder), mode="skip")
    names = {
        info.cls.__name__
        for info in registry.items()
        if isinstance(info.cls, type) and issubclass(info.cls, base)
    }
    names.add(base.__name__)
    logger.debug(f"Accepting experiment classes for {base.__name__}: {sorted(names)}")
    return frozenset(names)
