import argparse
import asyncio
from datetime import datetime, timedelta, timezone
from threading import Event
from unittest.mock import AsyncMock, Mock

import pytest
from kubernetes import client
from kubernetes.client.exceptions import ApiException

import deployment
from reservations import duration
from src.deployments.core import reservations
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


def deployment_args(*flags):
    parser = argparse.ArgumentParser()
    deployment.add_top_level_args(parser)
    return parser.parse_args(flags)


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
    args = deployment_args("--respect-reservations", "--out-folder", str(tmp_path))
    args.namespace = "libp2p-team"
    args.skip_check = False
    args.dry_run = False
    return args, api, factory


async def test_active_skips_and_reports(runner):
    args, api, factory = runner
    api.list_namespaced_lease.return_value.items = [lease()]
    await deployment.run_experiment("demo", args, None, None)
    factory.assert_not_called()
    assert "alice" in (args.out_folder / "summary.md").read_text()


@pytest.mark.parametrize("flag", ["--no-reserve", "--respect-reservations"])
async def test_opt_out_bypasses_and_expired_allows(runner, flag):
    args, api, factory = runner
    args.reservation_mode = deployment_args(flag).reservation_mode
    check = flag == "--respect-reservations"
    api.list_namespaced_lease.return_value.items = [lease(age=61 if check else 0)]
    await deployment.run_experiment("demo", args, None, None)
    assert api.list_namespaced_lease.call_count == int(check)
    api.create_namespaced_lease.assert_not_called()
    assert "reservation_mode" not in factory.call_args.kwargs["config"]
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


@pytest.fixture
def reserved_runner(runner):
    args, api, factory = runner
    args.reservation_mode = deployment_args().reservation_mode

    def create(namespace, body, **kwargs):
        assert namespace == NAMESPACE
        body.metadata.uid = "original"
        body.metadata.resource_version = "123"
        api.read_namespaced_lease.return_value = body
        return body

    api.create_namespaced_lease.side_effect = create
    return runner


@pytest.mark.parametrize("error", [None, RuntimeError, asyncio.CancelledError])
async def test_reserve_covers_run_and_releases(reserved_runner, error):
    args, api, factory = reserved_runner

    async def run():
        api.create_namespaced_lease.assert_called_once()
        api.delete_namespaced_lease.assert_not_called()
        if error:
            raise error()

    factory.return_value.run.side_effect = run
    if error:
        with pytest.raises(error):
            await deployment.run_experiment("demo", args, None, None)
    else:
        await deployment.run_experiment("demo", args, None, None)
    assert "reservation_mode" not in factory.call_args.kwargs["config"]
    api.list_namespaced_lease.assert_not_called()
    created = api.create_namespaced_lease.call_args.args[1]
    assert created.spec.lease_duration_seconds == 300
    assert api.delete_namespaced_lease.call_args.args == (created.metadata.name, NAMESPACE)


async def test_dry_run_does_not_reserve(reserved_runner):
    args, api, factory = reserved_runner
    args.dry_run = True
    await deployment.run_experiment("demo", args, None, None)
    api.create_namespaced_lease.assert_not_called()
    factory.return_value.run.assert_awaited_once()


async def test_reservation_denied_stops_run(reserved_runner):
    args, api, factory = reserved_runner
    api.create_namespaced_lease.side_effect = ApiException(status=403)
    with pytest.raises(ApiException):
        await deployment.run_experiment("demo", args, None, None)
    factory.return_value.run.assert_not_awaited()
    api.delete_namespaced_lease.assert_not_called()


def test_heartbeat_retries_and_renews_during_blocking_work(reserved_runner, monkeypatch):
    _, api, _ = reserved_runner
    monkeypatch.setattr(reservations, "RENEW_SECONDS", 0.01)
    renewed = Event()

    def replace(name, namespace, body, **kwargs):
        if api.replace_namespaced_lease.call_count == 1:
            raise ApiException(status=503)
        body.metadata.resource_version = "124"
        renewed.set()

    api.replace_namespaced_lease.side_effect = replace
    with reservations.experiment_reservation(api, "demo"):
        current = api.read_namespaced_lease.return_value
        initial = current.spec.renew_time
        assert renewed.wait(timeout=2)
        assert current.spec.renew_time > initial
    assert (
        api.delete_namespaced_lease.call_args.kwargs["body"].preconditions.resource_version == "124"
    )


def test_replaced_reservation_is_left_alone(reserved_runner):
    _, api, _ = reserved_runner
    with reservations.experiment_reservation(api, "demo"):
        name = api.read_namespaced_lease.return_value.metadata.name
        replacement = lease(name)
        replacement.spec.holder_identity = name
        replacement.metadata.uid = "other"
        api.read_namespaced_lease.return_value = replacement
    api.delete_namespaced_lease.assert_not_called()


def test_reserve_is_default():
    assert (
        deployment_args().reservation_mode
        == deployment_args("--reserve").reservation_mode
        == "reserve"
    )


@pytest.mark.parametrize(
    "flags",
    [
        ("--reserve", "--respect-reservations"),
        ("--no-reserve", "--respect-reservations"),
        ("--reserve", "--no-reserve"),
    ],
)
def test_reservation_modes_are_exclusive(flags):
    with pytest.raises(SystemExit):
        deployment_args(*flags)
