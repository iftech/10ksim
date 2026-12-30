"""Message replay API route."""

from typing import Optional

from fastapi import APIRouter, HTTPException, Query

from dst_dashboard.processors.replay import FORMAT, build_replay
from dst_dashboard.storage.db import DSTDatabase

router = APIRouter(prefix="/experiments/{experiment_id}/replay", tags=["replay"])

WINDOW = 60


def _inputs(db: DSTDatabase, experiment_id: str) -> Optional[tuple]:
    """What a replay is built from, or None while the run is missing or still being fetched."""
    experiment = db.get_experiment(experiment_id)
    if experiment is None or experiment.get("processing"):
        return None
    return experiment.get("metadata"), db.dataset_files(experiment_id)


@router.get("")
def get_replay(experiment_id: str, first: int = Query(0, ge=0)):
    """Replay data for the window of sends holding send `first`, built once per window."""
    db = DSTDatabase()
    experiment = db.get_experiment(experiment_id)
    if experiment is None:
        raise HTTPException(status_code=404, detail="Experiment not found")
    first -= first % WINDOW
    key = f"replay-{FORMAT}-{first}"  # delete_replays matches the prefix
    cached = db.get_panel_data(experiment_id, key)
    if cached is not None:
        return cached
    before = _inputs(db, experiment_id)
    try:
        data = build_replay(
            lambda name: db.get_dataset(experiment_id, name),
            experiment.get("metadata") or {},
            first,
            WINDOW,
        )
    except ValueError as error:
        raise HTTPException(status_code=404, detail=str(error))
    if before is not None and _inputs(db, experiment_id) == before:
        db.store_panel_data(experiment_id, key, data)
    return data
