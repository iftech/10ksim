from unittest.mock import MagicMock, call

import pytest
from fastapi import HTTPException

from dst_dashboard.api import experiments


def panel(name, *, publish=True, kind="timeseries"):
    return {
        "name": name,
        "title": name,
        "type": kind,
        "dataset": "metrics",
        "transform": {},
        "publish": publish,
    }


@pytest.fixture
def db(monkeypatch):
    db = MagicMock()
    db.get_experiment.return_value = {
        "id": "run",
        "family": "test",
        "title": "Run",
        "publish": True,
        "metadata": {},
        "datasets": [],
        "panels": [],
    }
    monkeypatch.setattr(experiments, "DSTDatabase", lambda: db)
    return db


def test_thumbnail_stops_at_first_available_published_chart(db):
    db.get_experiment.return_value["panels"] = [
        panel("private", publish=False),
        panel("table", kind="table"),
        panel("missing"),
        panel("empty"),
        panel("latency"),
        panel("cpu"),
    ]
    chart = {"series": [{"type": "line", "data": [1, 2]}]}
    db.get_panel_data.side_effect = [None, {"series": []}, chart]

    assert experiments.get_thumbnail("run") == {"option": chart}
    assert db.get_panel_data.call_args_list == [
        call("run", "missing"),
        call("run", "empty"),
        call("run", "latency"),
    ]


@pytest.mark.parametrize("count, reads", [(0, 0), (10, 4)])
def test_thumbnail_bounds_lookups_when_charts_are_unavailable(db, count, reads):
    db.get_experiment.return_value["panels"] = [panel(str(i)) for i in range(count)]
    db.get_panel_data.return_value = None

    assert experiments.get_thumbnail("run") == {"option": None}
    assert db.get_panel_data.call_count == reads


@pytest.mark.parametrize("experiment", [None, {"publish": False}])
def test_thumbnail_skips_missing_or_unpublished_experiments(db, experiment):
    db.get_experiment.return_value = experiment

    with pytest.raises(HTTPException) as error:
        experiments.get_thumbnail("run")
    assert error.value.status_code == 404
    db.get_panel_data.assert_not_called()
