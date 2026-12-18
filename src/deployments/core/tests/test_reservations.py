import argparse
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, Mock

import pytest
from kubernetes import client
from kubernetes.client.exceptions import ApiException

import deployment
from reservations import duration
from src.deployments.core.reservations import (
    LABEL,
    NAMESPACE,
    active_reservations,
    release,
    reserve,
)


def lease(name="alice", age=0):
    return client.V1Lease(
        metadata=client.V1ObjectMeta(name=name, labels={LABEL: "true"}, resource_version="123"),
        spec=client.V1LeaseSpec(
            renew_time=datetime.now(timezone.utc) - timedelta(seconds=age),
            lease_duration_seconds=60,
        ),
    )


def test_duration():
    assert duration("26h") == 93600
    assert duration("30m") == 1800
    assert duration("2d") == 172800
    for invalid in ("0h", "-1h", "26", "999999999d"):
        with pytest.raises(argparse.ArgumentTypeError):
            duration(invalid)


def test_list_excludes_expired():
    api = Mock()
    api.list_namespaced_lease.return_value.items = [lease(), lease("expired", 60), lease("bob")]
    assert set(active_reservations(api)) == {"alice", "bob"}
    call = api.list_namespaced_lease.call_args
    assert call.args == (NAMESPACE,)
    assert call.kwargs["label_selector"] == f"{LABEL}=true"


def test_reuse_only_expired_version():
    api = Mock()
    api.create_namespaced_lease.side_effect = ApiException(status=409)
    api.read_namespaced_lease.return_value = lease()
    with pytest.raises(ValueError, match="still active"):
        reserve(api, "alice", 3600)
    api.replace_namespaced_lease.assert_not_called()
    api.read_namespaced_lease.return_value = lease(age=65)
    reserve(api, "alice", 3600)
    replacement = api.replace_namespaced_lease.call_args.args[2]
    assert replacement.metadata.resource_version == "123"
    assert replacement.spec.lease_duration_seconds == 3600


def test_release_only_managed_version():
    api = Mock()
    current = lease()
    api.read_namespaced_lease.return_value = current
    release(api, "alice")
    assert (
        api.delete_namespaced_lease.call_args.kwargs["body"].preconditions.resource_version == "123"
    )
    current.metadata.labels = {}
    with pytest.raises(ValueError):
        release(api, "alice")
    assert api.delete_namespaced_lease.call_count == 1


@pytest.fixture
def runner(monkeypatch, tmp_path):
    api = Mock()
    monkeypatch.setattr(deployment.config, "load_kube_config", Mock())
    monkeypatch.setattr(deployment, "set_config_file", Mock())
    monkeypatch.setattr(deployment, "ApiClient", Mock())
    monkeypatch.setattr(deployment, "CoordinationV1Api", Mock(return_value=api))
    factory = Mock()
    factory.return_value.run = AsyncMock()
    monkeypatch.setattr(
        deployment,
        "experiment_registry",
        {"demo": Mock(cls=factory, metadata={"module_path": "demo"})},
    )
    args = argparse.Namespace(
        namespace="libp2p-team",
        out_folder=tmp_path,
        skip_check=False,
        dry_run=False,
        respect_reservations=True,
    )
    return args, api, factory


async def test_active_skips_and_reports(runner):
    args, api, factory = runner
    api.list_namespaced_lease.return_value.items = [lease()]
    await deployment.run_experiment("demo", args, None, None)
    factory.assert_not_called()
    assert "alice" in (args.out_folder / "summary.md").read_text()


@pytest.mark.parametrize("manual", [True, False])
async def test_manual_bypasses_and_expired_allows(runner, manual):
    args, api, factory = runner
    args.respect_reservations = not manual
    api.list_namespaced_lease.return_value.items = [lease(age=0 if manual else 61)]
    await deployment.run_experiment("demo", args, None, None)
    assert api.list_namespaced_lease.call_count == int(not manual)
    assert "respect_reservations" not in factory.call_args.kwargs["config"]
    factory.return_value.run.assert_awaited_once()


@pytest.mark.parametrize("malformed", [True, False])
async def test_unverifiable_blocks_deployment(runner, malformed):
    args, api, factory = runner
    if malformed:
        api.list_namespaced_lease.return_value.items = [
            client.V1Lease(metadata=client.V1ObjectMeta(name="bad"))
        ]
    else:
        api.list_namespaced_lease.side_effect = ApiException(status=403)
    with pytest.raises(RuntimeError, match="Cannot verify"):
        await deployment.run_experiment("demo", args, None, None)
    factory.assert_not_called()
