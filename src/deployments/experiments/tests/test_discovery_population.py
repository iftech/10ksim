"""Population sampling, identity filtering, gaps, alignment and isolation invariants."""

import asyncio
import json
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from kubernetes.client import ApiClient, ApiException

from src.deployments.experiments.discovery.builders import (
    APP as SEARCH_APP,
    build_nodes,
    build_service,
)
from src.deployments.experiments.discovery.client import utcnow
from src.deployments.experiments.discovery.config import BACKENDS
from src.deployments.experiments.discovery_population.analysis import (
    align_curve,
    node_summary,
    reconstruct,
    run_population_analysis,
)
from src.deployments.experiments.discovery_population.config import ExpConfig
from src.deployments.experiments.discovery_population.collector import (
    BEGIN,
    END,
    COLLECTOR,
    add_collector,
    decode_result,
)
import base64
import gzip

from src.deployments.experiments.discovery_population.experiment import (
    APP,
    PREFIX,
    DiscoveryPopulationExperiment,
    compact_peers,
    name,
    peer_delta,
)


def config(**kwargs):
    return ExpConfig(image={"repo": "test/delivery", "tag": "test"}, **kwargs)


def peer(identity, origin="UnknownOrigin", connected=False):
    return {
        "multiaddr": f"/ip4/10.0.0.1/tcp/60000/p2p/{identity}",
        "origin": origin,
        "connected": "Connected" if connected else "NotConnected",
    }


def sample(seconds, previous, current, **kwargs):
    return {
        "elapsed_seconds": seconds,
        "request_started_seconds": seconds - 0.1,
        "timestamp": "2026-11-23T14:00:00Z",
        **peer_delta(previous, current),
        **kwargs,
    }


def make_exp(tmp_path, **kwargs):
    return DiscoveryPopulationExperiment(
        api_client=ApiClient(),
        namespace="population-test",
        output_folder=tmp_path,
        events_log_path=tmp_path / "events.log",
        config=config(**kwargs),
    )


def test_both_arms_use_generic_service_and_do_not_overlap_searcher_resources():
    cfg = config()
    assert cfg.max_connections == 1000
    assert cfg.relay_peer_target == 500
    assert APP != SEARCH_APP
    for backend in BACKENDS:
        service = build_service("same-ns", backend, app=APP, prefix=PREFIX)
        nodes = add_collector(
            build_nodes(
                "same-ns", cfg, backend, name(backend, "residents"), 500, [], app=APP, prefix=PREFIX
            ),
            cfg,
            backend,
        )
        assert service.metadata.name == nodes.spec.service_name
        assert service.metadata.name != build_service("same-ns", backend).metadata.name
        assert service.spec.selector["app"] == APP
        assert nodes.spec.template.metadata.labels["app"] == APP
        container = nodes.spec.template.spec.containers[0]
        env = {entry.name: entry.value for entry in container.env}
        assert (
            env["LOGOS_DISCOVERY_ADVERTISE_SERVICE"]
            == env["LOGOS_DISCOVERY_SEARCH_SERVICE"]
            == "/logos/delivery"
        )
        assert container.command[:2] == ["/bin/sh", "-ec"]
        assert len(nodes.spec.template.spec.containers) == 2
        assert nodes.spec.template.spec.containers[1].name == COLLECTOR
        assert "--max-connections=1000" in container.args
        assert "--relay-service-ratio=50:50" in container.args
        assert "--log-level=DEBUG" in container.args
        assert f"--enable-kad-discovery={str(backend=='service').lower()}" in container.args


def test_delta_reconstruction_deduplicates_filters_and_preserves_history():
    record = {
        "pod": "a-pod",
        "backend": "service",
        "initial": {"peer_id": "a"},
        "status": "completed",
    }
    first = compact_peers(
        [peer("a"), peer("bootstrap", "Kademlia"), peer("foreign", "Kademlia"), peer("b")]
    )
    duplicate = peer("b", "Kademlia", True)
    duplicate["multiaddr"] = "/ip4/10.0.0.2/tcp/60000/p2p/b"
    second = compact_peers([peer("b"), duplicate, peer("c", "Kademlia")])
    assert second["b"] == {"origins": ["Kademlia", "UnknownOrigin"], "connected": True}
    third = compact_peers([peer("c", "Kademlia")])
    last = compact_peers([peer("c")])
    rows = [
        sample(1, {}, first),
        sample(2, first, second),
        sample(3, second, third),
        sample(4, third, third, error="HTTP 503"),
        sample(5, third, last),
        sample(11, last, {}),
    ]
    curve = reconstruct(record, rows, {"a", "b", "c"}, 10)
    assert [p["discovered"] for p in curve] == [1, 2, 2, None, 2]
    assert [p["known"] for p in curve] == [1, 2, 1, None, 1]
    assert [p["discovered_backend"] for p in curve] == [0, 2, 2, None, 2]
    assert [p["known_backend"] for p in curve] == [0, 2, 1, None, 0]
    assert curve[1]["connected"] == 1
    aligned = align_curve(curve, [0, 1, 2, 3, 4, 5, 8, 10], 2)
    assert aligned[0] is None and aligned[4] is None and aligned[-2:] == [None, None]
    result = node_summary(record, curve, 2, True)
    assert result["valid"]
    assert result["time_to_100_percent_seconds"] == 2
    assert result["last_observed_known"] == 1 and result["last_observed_discovered"] == 2
    assert not node_summary(record, curve, 2, False)["valid"]
    assert (
        node_summary(record | {"status": "invalid"}, curve, 2, True)["last_observed_discovered"]
        is None
    )


@pytest.mark.parametrize("rows", [None, [{}], [peer("short*id")]])
def test_malformed_observations_are_not_silently_counted(rows):
    with pytest.raises((ValueError, TypeError)):
        compact_peers(rows)


async def test_dry_run_contains_only_bootstraps_and_residents(tmp_path, monkeypatch):
    exp = make_exp(tmp_path)
    exp.dry_run = True
    deploy = AsyncMock()
    monkeypatch.setattr(DiscoveryPopulationExperiment, "deploy", deploy)
    inventory = AsyncMock()
    monkeypatch.setattr(
        "src.deployments.experiments.discovery_population.experiment.PopulationClient.inventory",
        inventory,
    )
    await exp._run()
    inventory.assert_not_awaited()
    objects = [obj for call in deploy.call_args_list for obj in call.args[0]]
    groups = {obj.metadata.name: obj.spec.replicas for obj in objects if obj.kind == "StatefulSet"}
    assert groups == {
        name(b, role): count
        for b in BACKENDS
        for role, count in [("bootstrap", 1), ("residents", 500)]
    }
    assert sum(groups.values()) == 1002
    assert deploy.call_args_list[-1].kwargs["wait_for_ready"] is False
    assert run_population_analysis(exp) == {"status": "dry_run"}


class FakeClient:
    def __init__(self, num_nodes, *, restart=False, forbidden=False, enr_update=False, retry=False):
        self.num_nodes = num_nodes
        self.restart = restart
        self.forbidden = forbidden
        self.enr_update = enr_update
        self.retry = retry
        self.result_calls = {}
        self.ready = False
        self.starts = {}
        self.calls = {}
        self.active = 0
        self.max_active = 0
        self.closed = False

    def identity(self, pod):
        count = self.calls.get(pod, 0)
        return {
            "peer_id": pod,
            "multiaddr": f"/ip4/10.0.0.1/tcp/60000/p2p/{pod}",
            "enr": f"enr:{pod}:{count}" if self.enr_update else f"enr:{pod}",
            "uid": f"uid-{pod}",
            "restarts": int(
                self.restart and pod == f"{name('service','residents')}-0" and count > 1
            ),
            "images": {"waku": "sha256:test"},
        }

    async def inventory(self, pods):
        self.active += 1
        self.max_active = max(self.max_active, self.active)
        try:
            await asyncio.sleep(0.001)
            if any("residents" in pod for pod in pods):
                if self.forbidden:
                    raise ApiException(status=403)
                if not self.ready:
                    raise ApiException(status=404)
            for pod in pods:
                self.calls[pod] = self.calls.get(pod, 0) + 1
            return {pod: self.identity(pod) for pod in pods}
        finally:
            self.active -= 1

    async def pods(self, app):
        if self.forbidden:
            raise ApiException(status=403)
        result = []
        for backend in BACKENDS:
            for i in range(self.num_nodes):
                pod = f"{name(backend, 'residents')}-{i}"
                self.calls[pod] = self.calls.get(pod, 0) + 1
                identity = self.identity(pod)
                statuses = [
                    SimpleNamespace(
                        name=container,
                        image_id="sha256:test",
                        restart_count=identity["restarts"],
                        ready=self.calls[pod] > 1,
                        state=SimpleNamespace(running=True),
                    )
                    for container in ["waku", COLLECTOR]
                ]
                result.append(
                    SimpleNamespace(
                        metadata=SimpleNamespace(name=pod, uid=identity["uid"]),
                        status=SimpleNamespace(container_statuses=statuses),
                    )
                )
        return result

    async def result(self, pod):
        self.active += 1
        self.max_active = max(self.max_active, self.active)
        try:
            await asyncio.sleep(0.001)
            self.result_calls[pod] = self.result_calls.get(pod, 0) + 1
            if self.retry and self.result_calls[pod] == 1:
                raise ApiException(status=503)
            backend = "service" if "-service-" in pod else "discv5"
            origin = "Kademlia" if backend == "service" else "Discv5"
            rows = [
                peer(f"{name(backend,'residents')}-{i}", origin, True)
                for i in range(self.num_nodes)
            ]
            rows += [peer(f"{name(backend,'bootstrap')}-0", origin)]
            peers = compact_peers(rows)
            identity = self.identity(pod)
            info = {"listenAddresses": [identity["multiaddr"]], "enrUri": identity["enr"]}
            start = self.starts[pod].isoformat()
            marker = (
                "Kademlia discovery started"
                if backend == "service"
                else "Starting discovery v5 search"
            )
            return encode_result(
                {
                    "version": 1,
                    "pod": pod,
                    "backend": backend,
                    "backend_started_at": start,
                    "marker": json.dumps({"msg": marker, "ts": start}),
                    "initial": info,
                    "final": info | ({"enrUri": "enr:updated"} if self.enr_update else {}),
                    "error": "",
                    "samples": [
                        sample(
                            t,
                            {} if t == 0.001 else peers,
                            peers,
                            pod=pod,
                            backend=backend,
                            request_started_seconds=max(0, t - 0.0001),
                        )
                        for t in [0.001, 0.071]
                    ],
                }
            )
        finally:
            self.active -= 1

    async def close(self):
        self.closed = True


async def run_fake(tmp_path, monkeypatch, **options):
    exp = make_exp(
        tmp_path,
        num_nodes=2,
        duration_seconds=0.08,
        poll_interval_seconds=0.01,
        request_concurrency=2,
        startup_poll_interval_seconds=0.001,
    )
    client = FakeClient(2, **options)
    deployments = []
    cleanup = Mock()
    monkeypatch.setattr(
        "src.deployments.experiments.discovery_population.experiment.cleanup_discovery", cleanup
    )
    monkeypatch.setattr(
        "src.deployments.experiments.discovery_population.experiment.ensure_namespace",
        Mock(return_value=True),
    )
    monkeypatch.setattr(
        "src.deployments.experiments.discovery_population.experiment.PopulationClient",
        Mock(return_value=client),
    )

    async def deploy(items, **kwargs):
        deployments.extend(items)
        if any(
            obj.kind == "StatefulSet" and obj.metadata.name.endswith("residents") for obj in items
        ):
            assert kwargs["wait_for_ready"] is False
            client.ready = True
            for backend in BACKENDS:
                for i in range(2):
                    client.starts[f"{name(backend,'residents')}-{i}"] = utcnow() - timedelta(
                        milliseconds=2 + i
                    )
            await asyncio.sleep(0)

    monkeypatch.setattr(DiscoveryPopulationExperiment, "deploy", AsyncMock(side_effect=deploy))
    if options.get("forbidden"):
        with pytest.raises(ApiException):
            await exp._run()
    else:
        await exp._run()
    assert client.closed
    assert client.max_active <= 2
    cleanup.assert_called_once_with(
        "population-test",
        exp.api_client,
        timeout=exp.config.startup_timeout,
        app=APP,
        prefix=PREFIX,
    )
    return exp, client, deployments


async def test_every_node_observed_and_analysis_contains_all_trajectories(tmp_path, monkeypatch):
    exp, client, deployments = await run_fake(tmp_path, monkeypatch)
    truth = json.loads((tmp_path / "ground_truth.json").read_text())
    assert truth["bootstrap_retained"] is True
    assert truth["setup_status"] == "completed"
    for backend in BACKENDS:
        assert len(truth["backends"][backend]["residents"]) == 2
        records = [
            json.loads((tmp_path / "nodes" / f"{pod}.json").read_text())
            for pod in truth["backends"][backend]["pods"]
        ]
        assert all(r["status"] == "completed" and r["successful_polls"] > 0 for r in records)
        assert records[0]["backend_started_at"] != records[1]["backend_started_at"]
    result = run_population_analysis(exp)
    assert result["comparison_valid"]
    for arm in result["backends"].values():
        assert arm["valid_nodes"] == 2
        assert arm["other_residents_per_node"] == 1
        assert arm["final_discovered"]["median"] == 1
        assert arm["thresholds"]["100"]["reached"] == 2
    for filename in [
        "population_nodes.csv",
        "population_counts.csv",
        "population_curves.csv",
        "population_summary.json",
        "discovered_peers.png",
        "known_peers.png",
        "coverage.png",
        "discovery_origin.png",
        "connected_peers.png",
        "per_node_discv5.png",
        "per_node_service.png",
    ]:
        assert (tmp_path / "analysis_data" / filename).stat().st_size > 0


async def test_restart_invalidates_the_observer_without_fabricating_zero_data(
    tmp_path, monkeypatch
):
    exp, _, _ = await run_fake(tmp_path, monkeypatch, restart=True)
    result = run_population_analysis(exp)
    assert not result["comparison_valid"]
    assert result["backends"]["service"]["valid_nodes"] == 1
    assert result["backends"]["service"]["invalid_nodes"] == 1
    assert result["backends"]["service"]["final_discovered"]["median"] == 1
    assert exp._failures


async def test_authorization_failure_aborts_and_cancels_all_observers(tmp_path, monkeypatch):
    exp, client, _ = await run_fake(tmp_path, monkeypatch, forbidden=True)
    truth = json.loads((tmp_path / "ground_truth.json").read_text())
    assert truth["setup_status"] == "failed"
    assert client.active == 0


async def test_stale_last_readings_are_not_reported_as_final_window_counts(tmp_path, monkeypatch):
    exp, _, _ = await run_fake(tmp_path, monkeypatch)
    for backend in BACKENDS:
        path = tmp_path / "samples" / f"{backend}.jsonl"
        first = {}
        for line in path.read_text().splitlines():
            row = json.loads(line)
            first.setdefault(row["pod"], line)
        path.write_text("\n".join(first.values()) + "\n")
    monkeypatch.setattr(
        "src.deployments.experiments.discovery_population.analysis.plot_curves", Mock()
    )
    monkeypatch.setattr(
        "src.deployments.experiments.discovery_population.analysis.plot_heatmap", Mock()
    )
    result = run_population_analysis(exp)
    assert not result["comparison_valid"]
    for arm in result["backends"].values():
        assert arm["valid_nodes"] == 2
        assert arm["nodes_with_end_window_observation"] == 0
        assert arm["final_discovered"]["nodes"] == 0
        assert arm["final_discovered"]["median"] is None


def encode_result(result):
    encoded = base64.b64encode(gzip.compress(json.dumps(result).encode())).decode()
    return f"{BEGIN}\n{encoded}\n{END}\n"


@pytest.mark.parametrize(
    "logs", ["", BEGIN, f"{BEGIN}\ninvalid\n{END}", encode_result({"error": "No native start"})]
)
def test_incomplete_or_invalid_exports_are_never_accepted(logs):
    with pytest.raises((ValueError, OSError)):
        decode_result(logs, "pod", "service")


async def test_manual_stop_records_cancelled_setup_and_observers(tmp_path, monkeypatch):
    exp = make_exp(tmp_path, num_nodes=2)
    client = FakeClient(2)
    monkeypatch.setattr(
        "src.deployments.experiments.discovery_population.experiment.PopulationClient",
        Mock(return_value=client),
    )
    monkeypatch.setattr(
        "src.deployments.experiments.discovery_population.experiment.ensure_namespace", Mock()
    )
    monkeypatch.setattr(
        "src.deployments.experiments.discovery_population.experiment.cleanup_discovery", Mock()
    )
    monkeypatch.setattr(DiscoveryPopulationExperiment, "deploy", AsyncMock())

    async def cancelled(*args):
        raise asyncio.CancelledError()

    monkeypatch.setattr(client, "pods", cancelled)
    with pytest.raises(asyncio.CancelledError):
        await exp._run()
    truth = json.loads((tmp_path / "ground_truth.json").read_text())
    assert truth["setup_status"] == "cancelled"
    assert client.closed
    for path in (tmp_path / "nodes").glob("*.json"):
        assert json.loads(path.read_text())["error"] == "Observation cancelled"


async def test_enr_refresh_and_export_retries_preserve_valid_measurements(tmp_path, monkeypatch):
    exp, client, _ = await run_fake(tmp_path, monkeypatch, enr_update=True, retry=True)
    monkeypatch.setattr(
        "src.deployments.experiments.discovery_population.analysis.plot_curves", Mock()
    )
    monkeypatch.setattr(
        "src.deployments.experiments.discovery_population.analysis.plot_heatmap", Mock()
    )
    result = run_population_analysis(exp)
    assert result["comparison_valid"]
    assert all(count == 2 for count in client.result_calls.values())
    assert not exp._failures


async def test_population_transport_is_isolated_and_requests_sampler_logs(monkeypatch):
    from src.deployments.experiments.discovery_population.collector import PopulationClient

    original = ApiClient()
    original.configuration.retries = 7
    original.default_headers["X-Test-Session"] = "preserved"
    client = PopulationClient(original, "population-test")
    call = Mock(return_value="export")
    monkeypatch.setattr(client.transport, "call_api", call)
    try:
        assert client.transport.configuration.retries == 0
        assert original.configuration.retries == 7
        assert client.transport.default_headers["X-Test-Session"] == "preserved"
        assert await client.result("observer") == "export"
        assert call.call_args.kwargs["query_params"] == [
            ("container", COLLECTOR),
            ("timestamps", False),
        ]
        assert call.call_args.kwargs["header_params"] == {"Accept": "*/*"}
    finally:
        await client.close()
        original.close()


def test_forty_minute_window_reaches_sampler_and_keeps_late_discoveries():
    cfg = config()
    group = add_collector(
        build_nodes(
            "test",
            cfg,
            "service",
            name("service", "residents"),
            cfg.num_nodes,
            [],
            app=APP,
            prefix=PREFIX,
        ),
        cfg,
        "service",
    )
    env = {v.name: v.value for v in group.spec.template.spec.containers[1].env}
    assert float(env["OBS_DURATION"]) == cfg.duration_seconds == 2400
    record = {
        "pod": "a-pod",
        "backend": "service",
        "initial": {"peer_id": "a"},
        "status": "completed",
    }
    first = compact_peers([peer("b")])
    later = compact_peers([peer("b"), peer("c", "Kademlia")])
    rows = [sample(590, {}, first), sample(2390, first, later)]
    curve = reconstruct(record, rows, {"a", "b", "c"}, cfg.duration_seconds)
    assert align_curve(curve, [600, 2400], 15)[-1]["discovered"] == 2
    result = node_summary(record, curve, 2, True)
    assert result["time_to_100_percent_seconds"] == 2390
    assert result["last_observation_seconds"] == 2390
