"""Message replay API route."""

from fastapi import APIRouter, HTTPException, Query

from dst_dashboard.processors.replay import build_replay
from dst_dashboard.storage.db import DSTDatabase

router = APIRouter(prefix="/experiments/{experiment_id}/replay", tags=["replay"])


@router.get("")
def get_replay(
    experiment_id: str, first: int = Query(0, ge=0), count: int = Query(60, ge=1, le=200)
):
    """Replay data for sends [first, first + count), built once from the stored datasets."""
    db = DSTDatabase()
    experiment = db.get_experiment(experiment_id)
    if experiment is None:
        raise HTTPException(status_code=404, detail="Experiment not found")
    key = f"replay-{first}-{count}"  # delete_replays matches this prefix
    cached = db.get_panel_data(experiment_id, key)
    if cached is not None:
        return cached
    try:
        data = build_replay(
            lambda name: db.get_dataset(experiment_id, name),
            experiment.get("metadata") or {},
            first,
            count,
        )
    except ValueError as error:
        raise HTTPException(status_code=404, detail=str(error))
    db.store_panel_data(experiment_id, key, data)
    return data
