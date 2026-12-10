"""Persistent targets, sequential fresh searchers, availability gates and deadlines."""

import asyncio
import csv
import json
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from kubernetes.client import ApiClient

from src.deployments.experiments.discovery.analysis import run_discovery_analysis
from src.deployments.experiments.discovery.client import utcnow
from src.deployments.experiments.discovery.config import BACKENDS, ExpConfig
from src.deployments.experiments.discovery.experiment import DiscoveryExperiment


def make_exp(tmp_path, **kwargs):
    cfg = ExpConfig(
        image={"repo": "test/delivery", "tag": "test"},
        **{
            "num_nodes": 3,
            "num_trials": 2,
            "metrics_url": "",
            "duration_seconds": 10,
            "min_remote_registrars": 3,
            **kwargs,
        },
    )
    return DiscoveryExperiment(
        api_client=ApiClient(),
        namespace="test-ns",
        output_folder=tmp_path,
        events_log_path=tmp_path / "events.log",
        config=cfg,
    )


async def run_batch(tmp_path, monkeypatch, *, failure=None, restart=False, **kwargs):
    exp = make_exp(tmp_path, **kwargs)
    history, nodes, specs, starts = [], {}, {}, {}
    clock = [utcnow()]
    active = max_active = sample_count = 0
    barriers = {i: asyncio.Event() for i in range(exp.config.num_trials)}
    arrivals = {i: set() for i in range(exp.config.num_trials)}
    monkeypatch.setattr("src.deployments.experiments.discovery.experiment.utcnow", lambda: clock[0])
    prepare = Mock(return_value=True)
    stale = Mock()
    monkeypatch.setattr(
        "src.deployments.experiments.discovery.experiment.ensure_namespace", prepare
    )
    monkeypatch.setattr("src.deployments.experiments.discovery.experiment.cleanup_discovery", stale)

    async def deploy(items, **options):
        prepare.assert_called_once()
        stale.assert_called_once()
        for obj in items if isinstance(items, list) else [items]:
            if obj.kind != "StatefulSet":
                continue
            name = obj.metadata.name
            if name.endswith("-background") and failure == "background":
                raise TimeoutError("background startup failed")
            if name.endswith("-target"):
                assert "bootstrap_absent" in history
                assert f"observing:{name}-0" in history
            if "-probe-" in name:
                assert "target_network_warmup_finished" in history
                assert not any("-bootstrap-" in p for p in nodes)
                index = int(name.rsplit("-", 1)[1])
                assert all(f"discovery-{b}-probe-{index-1}-0" not in nodes for b in BACKENDS)
                assert options["wait_for_ready"] is False
            specs[name] = obj
            for i in range(obj.spec.replicas):
                pod = f"{name}-{i}"
                assert pod not in nodes
                nodes[pod] = {
                    "peer_id": pod,
                    "multiaddr": f"/ip4/10.0.0.1/tcp/60000/p2p/{pod}",
                    "enr": f"enr:{pod}",
                    "uid": pod,
                    "restarts": 0,
                    "images": {"waku": "test"},
                }
            history.append(name)
        await asyncio.sleep(0)

    monkeypatch.setattr(DiscoveryExperiment, "deploy", AsyncMock(side_effect=deploy))

    async def wait_phase(self, name, seconds):
        start = clock[0]
        if name == "target_network_warmup":
            assert all(f"discovery-{b}-target-0" in nodes for b in BACKENDS)
            assert not any("-bootstrap-" in p or "-probe-" in p for p in nodes)
            assert seconds == exp.config.warmup_seconds == 1200
        await asyncio.sleep(0)
        clock[0] += timedelta(seconds=seconds)
        history.append(f"{name}_finished")
        return {
            "started_at": start.isoformat(),
            "finished_at": clock[0].isoformat(),
            "duration_seconds": seconds,
        }

    monkeypatch.setattr(DiscoveryExperiment, "_wait_phase", wait_phase)

    def get_cleanup(api, namespace, members):
        def retire():
            for obj in members:
                name = obj["metadata"]["name"]
                if "-probe-" in name and failure == "cleanup":
                    raise RuntimeError("searcher could not be deleted")
                for pod in list(nodes):
                    if pod.rsplit("-", 1)[0] == name:
                        del nodes[pod]
                        history.append(f"deleted:{pod}")

        return retire

    cleanup = Mock(side_effect=get_cleanup)
    monkeypatch.setattr("src.deployments.experiments.discovery.experiment.get_cleanup", cleanup)

    async def inventory(pods):
        result = {p: dict(nodes[p]) for p in pods}
        if (
            restart
            and sample_count == 2 * exp.config.num_trials
            and any("-background-" in p for p in pods)
        ):
            if "discovery-service-background-0" in result:
                result["discovery-service-background-0"]["restarts"] = 1
        return result

    async def absent(pods, timeout):
        assert all(p not in nodes for p in pods)
        if any("-bootstrap-" in p for p in pods):
            if failure == "removal":
                raise TimeoutError("bootstrap still present")
            history.append("bootstrap_absent")
        else:
            history.append("searchers_absent")

    async def started(pod, backend, timeout):
        starts[pod] = clock[0] - timedelta(seconds=1)
        return starts[pod]

    async def registration(
        pod, service, residents, timeout, path, *, minimum_registrars, require_current
    ):
        assert pod == "discovery-service-target-0"
        assert service == exp.config.target_service_id
        assert residents == {f"discovery-service-background-{i}" for i in range(3)}
        assert minimum_registrars == 3 and require_current
        assert all(f"discovery-{b}-target-0" in nodes for b in BACKENDS)
        if failure == "registration":
            raise TimeoutError("advertisement not registered")
        now = clock[0] if failure != "expiry" else starts[pod]
        accepted = (now - timedelta(milliseconds=100)).isoformat()
        # The expiry case is fresh during initial admission, then stale after warmup.
        if failure == "expiry":
            accepted = (starts[pod] + timedelta(milliseconds=10)).isoformat()
        regs = [{"registrar_id": p, "accepted_at": accepted} for p in sorted(residents)]
        history.append(f"registered:{accepted}")
        return {
            "registrar_id": regs[0]["registrar_id"],
            "service_id": service,
            "accepted_at": accepted,
            "registrars": regs,
            "registrar_count": 3,
            "ready_at": accepted,
        }

    def logs(pod, **kwargs):
        if pod not in starts:
            return ""
        start = starts[pod]
        marker = (
            "Kademlia discovery started" if "-service-" in pod else "Starting discovery v5 search"
        )
        lines = [json.dumps({"ts": start.isoformat(), "msg": marker})]
        if pod == "discovery-service-probe-0-0":
            for identity, service, source in [
                ("wrong-provider", exp.config.target_service_id, "service lookup"),
                ("discovery-service-target-0", "/wrong-service", "service lookup"),
                ("discovery-service-target-0", exp.config.target_service_id, "startup"),
                ("discovery-service-target-0", exp.config.target_service_id, "service lookup"),
            ]:
                lines.append(
                    json.dumps(
                        {
                            "ts": (start + timedelta(seconds=3)).isoformat(),
                            "msg": "Peer added via service discovery",
                            "source": source,
                            "peerId": identity,
                            "protocols": [service],
                        }
                    )
                )
        return "\n".join(lines) + "\n"

    client = SimpleNamespace(
        inventory=AsyncMock(side_effect=inventory),
        observe_logs=Mock(side_effect=lambda pod, path, **kw: history.append(f"observing:{pod}")),
        stop_observing=AsyncMock(),
        close=AsyncMock(),
        logs=AsyncMock(side_effect=logs),
        wait_for_start=AsyncMock(side_effect=started),
        wait_for_absent=AsyncMock(side_effect=absent),
        wait_for_registration=AsyncMock(side_effect=registration),
    )
    monkeypatch.setattr(
        "src.deployments.experiments.discovery.experiment.DiscoveryClient",
        Mock(return_value=client),
    )

    async def sample(self, client, pod, start, folder, *, record):
        nonlocal active, max_active, sample_count
        index = int(pod.rsplit("-", 2)[1])
        backend = folder.name
        active += 1
        max_active = max(max_active, active)
        arrivals[index].add(backend)
        if len(arrivals[index]) == 2:
            barriers[index].set()
        try:
            await asyncio.wait_for(barriers[index].wait(), timeout=2)
            env = {
                v.name: v.value
                for v in specs[pod.rsplit("-", 1)[0]].spec.template.spec.containers[0].env
            }
            assert env["LOGOS_DISCOVERY_SEARCH_SERVICE"] == exp.config.target_service_id
            assert env["LOGOS_DISCOVERY_ADVERTISE_SERVICE"] == ""
            own = f"discovery-{backend}-target-0"
            found = index == 0 or backend == "discv5"
            rows = [{"elapsed_seconds": 1, "peers": []}]
            if found:
                rows.append(
                    {
                        "elapsed_seconds": 4,
                        "peers": [
                            {
                                "multiaddr": nodes[own]["multiaddr"],
                                "origin": "Unknown",
                                "connected": "Connected",
                            }
                        ],
                    }
                )
            record.update(
                stop_reason=(
                    ("service_lookup_found" if backend == "service" else "target_peer_found")
                    if found
                    else "deadline"
                ),
                observed_duration_seconds=4 if found else exp.config.duration_seconds,
            )
            (folder / "samples.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
            sample_count += 1
        finally:
            active -= 1

    monkeypatch.setattr(DiscoveryExperiment, "_sample", sample)
    if failure:
        error = {"expiry": ValueError, "cleanup": RuntimeError}.get(failure, TimeoutError)
        with pytest.raises(error):
            await exp._run()
        if failure != "cleanup":
            assert sample_count == 0
    else:
        await exp._run()
        assert max_active == 2
        assert sample_count == 2 * exp.config.num_trials
    client.close.assert_awaited_once()
    return exp, history, specs, cleanup


@pytest.mark.parametrize("failure", ["background", "removal", "registration", "expiry", "cleanup"])
async def test_setup_or_cleanup_failure_prevents_searcher_replacement(
    tmp_path, monkeypatch, failure
):
    exp, history, specs, cleanup = await run_batch(tmp_path, monkeypatch, failure=failure)
    if failure == "cleanup":
        assert not any(name.endswith("probe-1") for name in specs)
    else:
        assert not any("-probe-" in name for name in specs)
    if failure in ("registration", "expiry", "cleanup"):
        assert json.loads((tmp_path / "ground_truth.json").read_text())["setup_status"] == "failed"


async def test_persistent_target_and_matched_sequential_searchers(tmp_path, monkeypatch):
    exp, history, specs, cleanup = await run_batch(tmp_path, monkeypatch)
    truth = json.loads((tmp_path / "ground_truth.json").read_text())
    assert truth["execution"] == "sequential_searchers"
    assert truth["setup_status"] == "completed"
    assert truth["target_network_warmup"]["duration_seconds"] == 1200
    assert truth["resident_stability"] == dict.fromkeys(BACKENDS, True)
    assert len({p["target_service_id"] for p in truth["pairs"]}) == 1
    assert len([n for n in specs if n.endswith("-target")]) == 2
    for pair in truth["pairs"]:
        assert pair["target_anchor_index"] != pair["searcher_anchor_index"]
        for backend in BACKENDS:
            assert len(truth["backends"][backend]["targets"]) == 4
            assert (
                pair["backends"][backend]["target_peer"]["peer_id"]
                == f"discovery-{backend}-target-0"
            )
    result = run_discovery_analysis(exp)
    assert result["valid_pairs"] == 2
    for metric in ("target_peer", "service_lookup", "discovery_goal"):
        assert result["backends"]["service"]["aggregate"][metric]["success_rate"] == 0.5
    first, second = [t for t in result["trials"] if t["backend"] == "service"]
    assert first["target_peer"]["seconds"] == 4
    assert first["service_lookup"]["seconds"] == 3
    assert second["discovery_goal"]["censored"]
    assert not (tmp_path / "analysis_data/coverage.png").exists()
    for name in (
        "discovery_goal.png",
        "target_peer.png",
        "service_lookup.png",
        "pair_latencies.png",
        "pair_results.csv",
    ):
        assert (tmp_path / "analysis_data" / name).stat().st_size > 0
    rows = list(csv.DictReader((tmp_path / "analysis_data/pair_results.csv").open()))
    assert len(rows) == 4
    assert len({r["target_peer_id"] for r in rows}) == 2
    assert len({r["searcher_pod"] for r in rows}) == 4
    assert rows[0]["observed_duration_seconds"] == "4"
    assert not any("probe_debug.log" in p.name for p in tmp_path.rglob("*.log"))


async def test_shared_mesh_restart_invalidates_all_affected_observations(tmp_path, monkeypatch):
    exp, *_ = await run_batch(tmp_path, monkeypatch, restart=True)
    result = run_discovery_analysis(exp)
    assert result["backends"]["service"]["aggregate"]["invalid_trials"] == 2
    assert result["backends"]["discv5"]["aggregate"]["valid_trials"] == 2


async def test_default_thirty_rounds_reuse_two_providers_with_sixty_fresh_searchers(
    tmp_path, monkeypatch
):
    cfg = ExpConfig(image={"repo": "test/delivery", "tag": "test"})
    assert cfg.num_trials == 30
    assert cfg.warmup_seconds == 1200 and cfg.duration_seconds == 120 and cfg.stop_when_found
    exp = make_exp(tmp_path, num_nodes=500, num_trials=cfg.num_trials, min_remote_registrars=1)
    exp.dry_run = True
    deploy = AsyncMock()
    monkeypatch.setattr(DiscoveryExperiment, "deploy", deploy)
    await exp._run()
    objects = [obj for call in deploy.call_args_list for obj in call.args[0]]
    groups = [obj for obj in objects if obj.kind == "StatefulSet"]
    assert len(groups) == 66
    assert sum(obj.spec.replicas for obj in groups) == 1064
    for backend in BACKENDS:
        providers, searchers = [], []
        for obj in groups:
            if obj.metadata.labels["discovery-backend"] != backend:
                continue
            env = {entry.name: entry.value for entry in obj.spec.template.spec.containers[0].env}
            if obj.metadata.name.endswith("-target"):
                providers.append(env["LOGOS_DISCOVERY_ADVERTISE_SERVICE"])
            if "-probe-" in obj.metadata.name:
                searchers.append(env["LOGOS_DISCOVERY_SEARCH_SERVICE"])
        assert providers == [cfg.target_service_id]
        assert searchers == [cfg.target_service_id] * 30
    assert deploy.call_args_list[-1].kwargs["wait_for_ready"] is False


async def test_global_request_cap_bounds_simultaneous_rest_and_log_reads():
    import threading
    import time
    from src.deployments.experiments.discovery.client import DiscoveryClient

    client = DiscoveryClient(ApiClient(), "test-ns", request_concurrency=3)
    lock = threading.Lock()
    active = maximum = 0

    def worker(kind):
        nonlocal active, maximum
        with lock:
            active += 1
            maximum = max(maximum, active)
        time.sleep(0.01)
        with lock:
            active -= 1
        return (
            SimpleNamespace(read=lambda: b"[]", release_conn=lambda: None) if kind == "get" else ""
        )

    client.api.connect_get_namespaced_pod_proxy_with_path = Mock(
        side_effect=lambda **kw: worker("get")
    )
    client.api.api_client.call_api = Mock(side_effect=lambda *args, **kw: worker("logs"))
    try:
        await asyncio.gather(
            *[client.get("probe", "/admin/v1/peers") for _ in range(10)],
            *[client.logs("probe", retain_evidence=False) for _ in range(10)],
        )
        assert maximum == 3
        assert active == 0
    finally:
        await client.close()
        client.api.api_client.close()
