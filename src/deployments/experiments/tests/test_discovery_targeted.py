import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from kubernetes.client import ApiClient

from src.deployments.experiments.discovery import searcher
from src.deployments.experiments.discovery.config import ExpConfig
from src.deployments.experiments.discovery.experiment import DiscoveryExperiment
from src.deployments.waku.discovery.registration import RegistrationTracker


async def test_two_rounds_keep_one_provider_per_network_and_use_fresh_searchers(tmp_path, mocker):
    deploy = mocker.patch.object(DiscoveryExperiment, "deploy")
    with ApiClient() as api:
        exp = DiscoveryExperiment(
            api_client=api,
            namespace="test",
            dry_run=True,
            output_folder=tmp_path,
            events_log_path=tmp_path / "events.log",
            config={"image": {"repo": "delivery", "tag": "test"}, "num_nodes": 3, "num_trials": 2},
        )
        await exp._run()

    groups = {
        g.metadata.name: g
        for call in deploy.await_args_list
        for g in call.args[0]
        if g.kind == "StatefulSet"
    }
    assert len(groups) == 10  # Bootstrap, background, target and two probes per backend.
    for backend in ("service", "discv5"):
        prefix = f"discovery-{backend}"
        target = groups[f"{prefix}-target"].spec.template.spec.containers[0]
        assert {v.name: v.value for v in target.env}[
            "LOGOS_DISCOVERY_ADVERTISE_SERVICE"
        ] == exp.config.target_service_id
        for index in range(2):
            probe = groups[f"{prefix}-probe-{index}"].spec.template.spec.containers[0]
            env = {v.name: v.value for v in probe.env}
            assert env["LOGOS_DISCOVERY_SEARCH_SERVICE"] == exp.config.target_service_id
            assert env["LOGOS_DISCOVERY_ADVERTISE_SERVICE"] == ""
            (seed,) = [arg for arg in probe.args if "-bootstrap-node=" in arg]
            assert f"{prefix}-background-" in seed and seed not in target.args


def test_registration_requires_unambiguous_remote_acceptance_and_expires(tmp_path):
    tracker = RegistrationTracker("target", "/rare", {"abc1xyz", "abc2xyz"}, tmp_path / "events")
    now = datetime.now(timezone.utc)

    def event(message, **data):
        return json.dumps({"ts": now.isoformat(), "msg": message, "serviceId": "hash", **data})

    tracker.update(event("Added provided service", service="/rare"), now)
    for registrar in ("target", "abc...xyz"):
        tracker.update(event("Advert accepted", registrar=registrar), now)
    assert tracker.result(1) is None
    acceptance = event("Advert accepted", registrar="abc1xyz")
    tracker.update(acceptance, now)
    assert tracker.result(1)["registrar_id"] == "abc1xyz"
    tracker.update(acceptance, now + timedelta(seconds=900))
    assert tracker.result(1) is None


def test_search_window_must_be_shorter_than_advert_lifetime():
    with pytest.raises(ValueError, match="duration_seconds"):
        ExpConfig(image={"repo": "delivery", "tag": "test"}, duration_seconds=900)


async def test_deployment_delay_cannot_turn_expired_registration_into_timeout(tmp_path, mocker):
    start = datetime.now(timezone.utc)
    exp = SimpleNamespace(
        config=ExpConfig(image={"repo": "delivery", "tag": "test"}), deploy=AsyncMock()
    )
    client = mocker.Mock(wait_for_start=AsyncMock(return_value=start))
    record = {
        "pod": "probe",
        "backend": "service",
        "target_started_at": None,
        "registration_valid_until": (start + timedelta(seconds=120)).isoformat(),
    }
    with pytest.raises(ValueError, match="full search window"):
        await searcher.start_searcher(exp, client, None, tmp_path, record, set())
    client.inventory.assert_not_called()


async def test_polling_start_includes_startup_delay(mocker):
    start = datetime.now(timezone.utc)
    mocker.patch.object(searcher, "utcnow", return_value=start + timedelta(seconds=3))
    record = {}
    elapsed = searcher.search_clock(start, record)
    assert record["polling_started_seconds"] == 3
    assert elapsed() >= 3
