from types import SimpleNamespace

import pytest

from src.analysis.post_run.connmanager import run_connmanager_analysis


def test_connmanager_analysis_requires_metadata_time_window_before_pulling_data(
    monkeypatch, tmp_path
):
    def fail_if_called():
        pytest.fail("DataPuller should not be constructed for unbounded metadata")

    monkeypatch.setattr("src.analysis.post_run.connmanager.DataPuller", fail_if_called)

    experiment = SimpleNamespace(
        output_folder=tmp_path,
        metadata={"stack": {"namespace": "ns"}},
        namespace="ns",
        config=SimpleNamespace(run="A", grace_period_s=0, protected_peer_ids=[]),
    )

    with pytest.raises(ValueError, match="unbounded VictoriaLogs query"):
        run_connmanager_analysis(experiment)
