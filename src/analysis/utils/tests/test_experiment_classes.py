import json

import pytest

from scrape import get_nimlibp2p_exps
from src.analysis.utils.experiment_classes import subclass_names
from src.deployments.experiments.libp2p.nimlibp2p import NimLibp2pExperiment


def test_accepts_the_base_class_and_its_scenarios():
    names = subclass_names(NimLibp2pExperiment)
    assert {
        "NimLibp2pExperiment",
        "DegradedNetwork",
        "NodeChurn",
        "NetworkPartition",
        "NetworkPartitionCut",
    } <= names
    assert "WakuExperiment" not in names


def test_scrape_picks_up_a_scenario_run(tmp_path):
    run = tmp_path / "churn-run"
    run.mkdir()
    (run / "metadata.json").write_text(
        json.dumps(
            {
                "experiment": {
                    "class": "NodeChurn",
                    "dump": {"_type": "src.deployments.experiments.libp2p.churn.NodeChurn"},
                },
                "stack": {"start_time": "2026-08-05T01:00:07", "end_time": "2026-08-05T01:28:06"},
                "metadata": {"namespace": "zerotesting"},
            }
        )
    )
    found = list(get_nimlibp2p_exps(tmp_path))
    assert [exp["experiment"]["class"] for exp in found] == ["NodeChurn"]


def test_missing_folder_raises():
    subclass_names.cache_clear()
    with pytest.raises(FileNotFoundError):
        subclass_names(NimLibp2pExperiment, folder="/nonexistent/experiments")
