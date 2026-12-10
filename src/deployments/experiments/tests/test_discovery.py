"""Measurement invariants and discovery-only deployment/lifecycle checks."""

import asyncio
import csv
import json
from contextlib import ExitStack
from io import BytesIO
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from kubernetes.client import ApiClient, ApiException
from urllib3.response import HTTPResponse

from src.deployments.experiments.discovery.analysis import (
    aggregate,
    compare_pair,
    connectivity_diagnostics,
    counter_cost,
    query_resources,
    run_discovery_analysis,
    summarize_service_lookup,
    summarize_trial,
)
from src.deployments.experiments.discovery.builders import build_nodes, build_service, group_name
from src.deployments.experiments.discovery.client import (
    DiscoveryClient,
    backend_start,
    node_identity,
    peer_id,
    registration_evidence,
    utcnow,
)
from src.deployments.experiments.discovery.config import BACKENDS, ExpConfig
from src.deployments.experiments.discovery.experiment import DiscoveryExperiment


def config(**kwargs):
    return ExpConfig(image={"repo": "test/delivery", "tag": "test"}, **({"num_trials": 1} | kwargs))


def peer(identity, origin="Discv5", connected="NotConnected"):
    return {
        "multiaddr": f"/ip4/10.0.0.1/tcp/60000/p2p/{identity}",
        "origin": origin,
        "connected": connected,
    }


def record(**kwargs):
    return {
        "trial": 0,
        "status": "completed",
        "backend": "discv5",
        "backend_started_at": "2026-11-20T10:00:00+00:00",
        "duration_seconds": 10,
        **kwargs,
    }


def sample(time, *peers):
    return {"elapsed_seconds": time, "peers": list(peers)}


def log_line(seconds, **event):
    return f"2026-11-20T10:00:{seconds:02d}Z {json.dumps(event)}\n"


def test_service_lookup_evidence_requires_the_exact_provider_service_and_source():
    service = "/test/service/1"
    logs = log_line(0, msg="Kademlia discovery started")
    for time, identity, protocol, source in (
        (1, "other", service, "service lookup"),
        (2, "chosen", service, "random walk"),
        (3, "chosen", service + "-other", "service lookup"),
        (5, "chosen", service, "service lookup"),
        (11, "chosen", service, "service lookup"),
    ):
        logs += log_line(
            time,
            msg="Peer added via service discovery",
            peerId=identity,
            protocols=[protocol],
            source=source,
        )
    logs += log_line(6, msg="Service lookup complete", service=service, found=1)
    trial = summarize_trial(
        record(backend="service"),
        [sample(1, peer("chosen", "UnknownOrigin"))],
        {"chosen"},
        1,
        {"peer_id": "chosen"},
    )
    result = summarize_service_lookup(trial, logs, {"peer_id": "chosen"}, service)
    assert trial["target_peer"]["seconds"] == 1
    assert result["available"]
    assert result["found"]
    assert result["seconds"] == 5
    assert result["completed_lookups"] == [{"seconds": 6, "found": 1}]


def test_service_lookup_missing_logs_timeouts_and_invalid_results_are_separate():
    target = {"peer_id": "chosen"}
    service = "/test/service/1"
    trial = summarize_trial(record(backend="service"), [sample(1)], {"chosen"}, 1, target)
    assert not summarize_service_lookup(trial, None, target, service)["available"]
    assert not summarize_service_lookup(trial, "", target, service)["available"]
    logs = log_line(0, msg="Kademlia discovery started") + log_line(
        11,
        msg="Peer added via service discovery",
        peerId="chosen",
        protocols=[service],
        source="service lookup",
    )
    timeout = summarize_service_lookup(trial, logs, target, service)
    assert timeout["censored"]
    assert timeout["seconds"] is None
    trial["valid"] = False
    invalid = summarize_service_lookup(trial, logs, target, service)
    assert not invalid["censored"]
    assert not invalid["found"]
    trial["backend"] = "discv5"
    assert not summarize_service_lookup(trial, logs, target, service)["available"]


def test_service_id_must_be_distinct_from_the_generic_discovery_service():
    with pytest.raises(ValueError, match="must differ"):
        config(target_service_id="/logos/delivery")
    for service in ("", "missing-slash", "/has a space"):
        with pytest.raises(ValueError):
            config(target_service_id=service)


def test_target_and_searcher_share_image_and_have_distinct_service_roles():
    cfg = config()
    for backend in BACKENDS:
        containers = {}
        for role in ("ordinary", "target", "probe", "bootstrap"):
            nodes = build_nodes("test", cfg, backend, group_name(backend, role), 1, [], role=role)
            containers[role] = nodes.spec.template.spec.containers[0]
        assert len({container.image for container in containers.values()}) == 1
        for role, container in containers.items():
            env = {entry.name: entry.value for entry in container.env}
            assert env["LOGOS_DISCOVERY_ADVERTISE_SERVICE"] == (
                ""
                if role == "probe"
                else cfg.target_service_id if role == "target" else cfg.generic_service_id
            )
            assert env["LOGOS_DISCOVERY_SEARCH_SERVICE"] == (
                cfg.target_service_id if role == "probe" else cfg.generic_service_id
            )
            assert container.command == [cfg.binary]
            assert "DISCOVERY_TARGET_POD" not in env
        assert "--log-level=TRACE" in containers["target"].args
        assert "--max-connections=1000" in containers["bootstrap"].args
        assert "--max-connections=1000" in containers["target"].args
        assert "--max-connections=1000" in containers["probe"].args
        for container in containers.values():
            assert "--relay-service-ratio=50:50" in container.args
            assert "LOGOS_DISCOVERY_ADMISSION_MODE" not in {e.name for e in container.env}


def test_original_implementation_rejects_admission_bypass_and_unsupported_relay_budget():
    with pytest.raises(ValueError, match="standard"):
        config(admission_mode="immediate")
    with pytest.raises(ValueError, match="relay peers"):
        config(relay_peer_target=20)
    assert config().min_remote_registrars == 1
    assert config().registration_timeout == 3600
    assert config().admission_parameters == {"safety_param": 1e-7, "ip_sim_coefficient": 1.0}
    assert config(admission_mode="zero-parameters").admission_parameters == {
        "safety_param": 0.0,
        "ip_sim_coefficient": 0.0,
    }


def test_registration_requires_the_correct_service_and_a_known_remote_registrar():
    service = "/test/service/1"
    resident = "16Uiu2RemoteABCDEFGtail11"
    own = "16Uiu2SelfABCDEFGself00"
    provided = log_line(0, msg="Added provided service", service=service, serviceId=[1, 2, 3])
    self_accept = log_line(1, msg="Advert accepted", registrar=own, serviceId=[1, 2, 3])
    assert registration_evidence(provided + self_accept, service, {resident}) is None
    wrong = log_line(1, msg="Advert accepted", registrar=resident, serviceId=[9])
    assert registration_evidence(provided + wrong, service, {resident}) is None
    remote = log_line(2, msg="Advert accepted", registrar="16Uiu2...tail11", serviceId=[1, 2, 3])
    evidence = registration_evidence(provided + self_accept + remote, service, {resident})
    assert evidence["registrar_id"] == resident
    assert evidence["service_id"] == service
    assert registration_evidence(provided + remote, "/different/service", {resident}) is None
    assert (
        registration_evidence(provided + remote, service, {resident, "16Uiu2OtherABCDEFGtail11"})
        is None
    )


async def test_bootstrap_absence_waits_for_404_and_propagates_authorization_failure():
    client = DiscoveryClient(ApiClient(), "test-ns")
    client.api.read_namespaced_pod = Mock(side_effect=ApiException(status=404))
    await client.wait_for_absent(["bootstrap-0"], timeout=1)
    client.api.read_namespaced_pod.side_effect = ApiException(status=403)
    with pytest.raises(ApiException):
        await client.wait_for_absent(["bootstrap-0"], timeout=1)
    client.api.read_namespaced_pod.side_effect = None
    with pytest.raises(TimeoutError, match="Bootstrap pods still exist"):
        await client.wait_for_absent(["bootstrap-0"], timeout=0.01)


async def test_registration_wait_archives_evidence_and_rejects_self_only(tmp_path):
    client = DiscoveryClient(ApiClient(), "test-ns")
    service, registrar = "/test/service/1", "remote-resident"
    logs = log_line(0, msg="Added provided service", service=service, serviceId=[1])
    logs += log_line(1, msg="Advert accepted", registrar=registrar, serviceId=[1])
    client.logs = AsyncMock(return_value=logs)
    path = tmp_path / "provider.log"
    evidence = await client.wait_for_registration("target-0", service, {registrar}, 1, path)
    assert evidence["registrar_id"] == registrar
    assert path.read_text() == logs
    with pytest.raises(TimeoutError, match="no confirmed registration"):
        await client.wait_for_registration("target-0", service, {"different-resident"}, 0.01, path)


async def test_registration_keeps_declaration_across_log_rotation_and_avoids_duplicate_lines(
    tmp_path, monkeypatch
):
    client = DiscoveryClient(ApiClient(), "test-ns")
    declared = log_line(0, msg="Added provided service", service="/test/service", serviceId=[1])
    own = log_line(1, msg="Advert accepted", registrar="target-self", serviceId=[1])
    accepted = log_line(2, msg="Advert accepted", registrar="resident", serviceId=[1])
    client.logs = AsyncMock(side_effect=[declared + own, own + accepted])
    monkeypatch.setattr("src.deployments.experiments.discovery.client.asyncio.sleep", AsyncMock())
    path = tmp_path / "provider.log"
    result = await client.wait_for_registration("target", "/test/service", {"resident"}, 1, path)
    assert result["registrar_id"] == "resident"
    assert result["remote_confirmed"] is True
    assert path.read_text() == declared + own + accepted
    assert (
        client.logs.call_args_list[1].kwargs["since_time"].isoformat()
        == "2026-11-20T10:00:01+00:00"
    )
    client.logs = AsyncMock(
        return_value=log_line(
            0, msg="Added provided service", service="/wrong/service", serviceId=[1]
        )
    )
    with pytest.raises(ValueError, match="patched discovery-service image"):
        await client.wait_for_registration("target", "/test/service", {"resident"}, 1, path)


async def test_registration_wait_requires_distinct_registrars_across_log_rotation(
    tmp_path, monkeypatch
):
    client = DiscoveryClient(ApiClient(), "test-ns")
    declared = log_line(0, msg="Added provided service", service="/test/service", serviceId=[1])
    first = log_line(1, msg="Advert accepted", registrar="resident-a", serviceId=[1])
    duplicate = log_line(2, msg="Advert accepted", registrar="resident-a", serviceId=[1])
    own = log_line(3, msg="Advert accepted", registrar="target-self", serviceId=[1])
    second = log_line(4, msg="Advert accepted", registrar="resident-b", serviceId=[1])
    client.logs = AsyncMock(side_effect=[declared + first + duplicate + own, second])
    monkeypatch.setattr("src.deployments.experiments.discovery.client.asyncio.sleep", AsyncMock())
    result = await client.wait_for_registration(
        "target",
        "/test/service",
        {"resident-a", "resident-b"},
        1,
        tmp_path / "target.log",
        minimum_registrars=2,
    )
    assert client.logs.await_count == 2
    assert result["registrar_count"] == 2
    assert {item["registrar_id"] for item in result["registrars"]} == {"resident-a", "resident-b"}
    assert result["accepted_at"] == "2026-11-20T10:00:01+00:00"
    assert result["ready_at"] == "2026-11-20T10:00:04+00:00"


async def test_registration_wait_does_not_count_expired_acceptances(tmp_path, monkeypatch):
    client = DiscoveryClient(ApiClient(), "test-ns")
    declared = log_line(0, msg="Added provided service", service="/test/service", serviceId=[1])
    old = log_line(1, msg="Advert accepted", registrar="resident-a", serviceId=[1])
    late = (
        "2026-11-20T10:16:01Z "
        + json.dumps({"msg": "Advert accepted", "registrar": "resident-b", "serviceId": [1]})
        + "\n"
    )
    refreshed = (
        "2026-11-20T10:16:02Z "
        + json.dumps({"msg": "Advert accepted", "registrar": "resident-a", "serviceId": [1]})
        + "\n"
    )
    client.logs = AsyncMock(side_effect=[declared + old, late, refreshed])
    monkeypatch.setattr("src.deployments.experiments.discovery.client.asyncio.sleep", AsyncMock())
    result = await client.wait_for_registration(
        "target",
        "/test/service",
        {"resident-a", "resident-b"},
        1,
        tmp_path / "target.log",
        minimum_registrars=2,
    )
    assert client.logs.await_count == 3
    assert result["accepted_at"] == "2026-11-20T10:00:01+00:00"
    assert result["ready_at"] == "2026-11-20T10:16:02+00:00"
    assert {item["accepted_at"] for item in result["registrars"]} == {
        "2026-11-20T10:16:01+00:00",
        "2026-11-20T10:16:02+00:00",
    }


def test_designated_peer_time_uses_first_observation_independent_of_origin_and_connection():
    target = {"peer_id": "chosen", "pod": "target-7", "index": 7}
    result = summarize_trial(
        record(backend="service", target_peer=target),
        [
            sample(1, peer("other", "Kademlia"), peer("seed", "Kademlia")),
            sample(3, peer("chosen", "UnknownOrigin")),
            sample(5, peer("chosen", "Kademlia", connected="Connected")),
            sample(8),  # Eviction does not erase the earlier sighting.
        ],
        {"other", "chosen"},
        1,
        target_peer=target,
    )
    measurement = result["target_peer"]
    assert measurement["found"] is True
    assert measurement["seconds"] == 3
    assert measurement["connected_seconds"] == 5
    assert measurement["discovery_origin_seconds"] == 5
    assert measurement["origin_at_first_observation"] == "UnknownOrigin"
    assert measurement["censored"] is False
    assert result["first_known_seconds"] == {"other": 1, "chosen": 3}


def test_target_timeouts_and_invalid_trials_remain_distinct_in_aggregates():
    target = {"peer_id": "chosen"}

    def summarize(index, samples, **kwargs):
        return summarize_trial(record(trial=index, **kwargs), samples, {"chosen"}, 1, target)

    reached = summarize(0, [sample(2, peer("chosen"))])
    reached_again = summarize(1, [sample(6, peer("chosen"))])
    timeout = summarize(2, [sample(1), sample(11, peer("chosen"))])
    invalid = summarize(3, [sample(1, peer("chosen"))], status="invalid")
    no_data = summarize(4, [])
    legacy = summarize_trial(record(trial=5), [sample(1, peer("chosen"))], {"chosen"}, 1)
    assert timeout["target_peer"]["censored"] is True
    assert timeout["target_peer"]["seconds"] is None
    assert invalid["target_peer"]["found"] is False
    assert invalid["target_peer"]["censored"] is False
    assert no_data["target_peer"]["censored"] is False
    assert legacy["target_peer"]["available"] is False
    result = aggregate([reached, reached_again, timeout, invalid, no_data, legacy])
    assert result["invalid_trials"] == 2
    assert result["target_peer"] == {
        "valid_trials": 3,
        "found": 2,
        "not_found": 1,
        "unavailable_trials": 1,
        "success_rate": pytest.approx(2 / 3),
        "median_seconds_among_found": 4,
        "min_seconds_among_found": 2,
        "max_seconds_among_found": 6,
        "p10_seconds_among_found": pytest.approx(2.4),
        "p25_seconds_among_found": 3,
        "p75_seconds_among_found": 5,
        "p90_seconds_among_found": pytest.approx(5.6),
    }


def test_analysis_rejects_a_target_outside_the_network_or_changed_after_selection():
    with pytest.raises(ValueError, match="resident target set"):
        summarize_trial(record(), [sample(1, peer("a"))], {"a"}, 1, {"peer_id": "seed"})
    with pytest.raises(ValueError, match="preselected"):
        summarize_trial(
            record(target_peer={"peer_id": "a"}),
            [sample(1, peer("a"))],
            {"a", "b"},
            1,
            {"peer_id": "b"},
        )


def test_coverage_excludes_seeds_wrong_origins_duplicates_and_late_results():
    result = summarize_trial(
        record(),
        [
            sample(1, peer("seed"), peer("self"), peer("a"), peer("a"), peer("b", "UnknownOrigin")),
            {"elapsed_seconds": 2, "error": "HTTP 503"},
            sample(4, peer("a"), peer("b", connected="Connected")),
            sample(11, peer("c")),
        ],
        {"a", "b", "c"},
        2,
    )
    assert result["discovered"] == 2
    assert result["first_seen_seconds"] == {"a": 1, "b": 4}
    assert result["first_connected_seconds"] == {"b": 4}
    assert result["final_coverage"] == pytest.approx(2 / 3)
    assert result["thresholds"]["k"]["seconds"] == 4
    assert result["thresholds"]["50_percent"]["seconds"] == 4  # ceil(1.5)
    assert result["thresholds"]["90_percent"]["seconds"] is None
    assert result["thresholds"]["100_percent"]["reached"] is False
    assert result["polling"]["failed"] == 1
    assert result["polling"]["after_deadline"] == 1
    assert result["polling"]["max_unobserved_gap_seconds"] == 6


def test_service_origin_and_first_poll_delay_are_preserved():
    result = summarize_trial(
        record(backend="service"),
        [
            sample(3, peer("a", "Discv5"), peer("b", "Kademlia")),
            sample(5, peer("a", "Kademlia")),
        ],
        {"a", "b"},
        1,
    )
    assert result["first_seen_seconds"] == {"b": 3, "a": 5}
    assert result["thresholds"]["100_percent"]["seconds"] == 5
    assert result["polling"]["first_success_seconds"] == 3


def test_unattainable_threshold_is_distinct_from_timeout_and_invalid_trials():
    reached = summarize_trial(record(trial=0), [sample(1, peer("a"))], {"a"}, 2)
    timeout = summarize_trial(record(trial=1), [sample(1)], {"a"}, 2)
    invalid = summarize_trial(record(trial=2, status="invalid"), [sample(0.1, peer("a"))], {"a"}, 2)
    no_data = summarize_trial(record(trial=3), [], {"a"}, 2)
    result = aggregate([reached, timeout, invalid, no_data])
    assert result["valid_trials"] == 2
    assert result["invalid_trials"] == 2
    assert result["thresholds"]["k"]["unattainable"] == 2
    assert result["thresholds"]["100_percent"]["reached"] == 1
    assert result["thresholds"]["100_percent"]["not_reached"] == 1
    assert result["thresholds"]["100_percent"]["median_seconds_among_reached"] == 1


@pytest.mark.parametrize(
    "backend,seed", [("service", "/ip4/10.0.0.1/tcp/60000/p2p/seed"), ("discv5", "enr:seed")]
)
def test_generated_nodes_select_exactly_one_discovery_backend(backend, seed):
    nodes = build_nodes("test-ns", config(), backend, "test-nodes", 3, [seed])
    container = nodes.spec.template.spec.containers[0]
    flags = dict(arg.removeprefix("--").split("=", 1) for arg in container.args)
    assert container.command == ["/usr/bin/logosdeliverynode"]
    assert flags["enable-kad-discovery"] == str(backend == "service").lower()
    assert flags["discv5-discovery"] == str(backend == "discv5").lower()
    for flag in (
        "plugin-kad-discovery",
        "peer-exchange",
        "rendezvous",
        "relay-peer-exchange",
        "quic-support",
    ):
        assert flags[flag] == "false"
    assert "entry-node" not in flags
    assert "staticnode" not in flags
    assert flags["kad-bootstrap-node" if backend == "service" else "discv5-bootstrap-node"] == seed
    assert container.readiness_probe.http_get.path == "/debug/v1/info"
    assert flags["nat"] == "extip:$(POD_IP)"
    assert flags["max-connections"] == "1000"
    assert nodes.spec.volume_claim_templates is None
    assert nodes.spec.replicas == 3


def test_connection_limit_is_configurable_and_independent_of_network_size():
    nodes = build_nodes(
        "test",
        config(num_nodes=500, max_connections=12, relay_peer_target=6),
        "service",
        "targets",
        500,
        [],
    )
    assert "--max-connections=12" in nodes.spec.template.spec.containers[0].args


def test_bootstrap_limit_is_independent_of_the_population_and_connection_limit():
    cfg = config(
        num_nodes=500, max_connections=12, relay_peer_target=6, bootstrap_max_connections=800
    )
    for role, limit in (("bootstrap", 800), ("ordinary", 12), ("target", 12), ("probe", 12)):
        nodes = build_nodes("test", cfg, "service", "nodes", 1, [], role=role)
        assert f"--max-connections={limit}" in nodes.spec.template.spec.containers[0].args


def test_bootstrap_entries_can_be_empty_or_repeated():
    seed = build_nodes("test", config(), "service", "seed", 1, [])
    assert not any(
        arg.startswith("--kad-bootstrap-node=")
        for arg in seed.spec.template.spec.containers[0].args
    )
    targets = build_nodes("test", config(), "service", "targets", 2, ["first", "second"])
    assert [
        arg
        for arg in targets.spec.template.spec.containers[0].args
        if "--kad-bootstrap-node=" in arg
    ] == ["--kad-bootstrap-node=first", "--kad-bootstrap-node=second"]


def test_network_services_select_only_their_own_arm():
    nodes = {
        backend: build_nodes("test", config(), backend, group_name(backend, "targets"), 150, [])
        for backend in BACKENDS
    }
    for backend in BACKENDS:
        service = build_service("test", backend)
        assert service.metadata.name == nodes[backend].spec.service_name
        for candidate, statefulset in nodes.items():
            labels = statefulset.spec.template.metadata.labels
            matches = all(labels.get(key) == value for key, value in service.spec.selector.items())
            assert matches == (candidate == backend)


def test_identity_and_backend_timestamp_use_full_ids_and_native_start_log():
    info = {"listenAddresses": ["/ip4/10.0.0.1/tcp/60000/p2p/full-identity"], "enrUri": "enr:seed"}
    assert node_identity(info)["peer_id"] == "full-identity"
    with pytest.raises(ValueError, match="full peer"):
        peer_id("/ip4/10.0.0.1/tcp/60000/p2p/16U*short")
    logs = (
        '2026-11-20T10:00:00.123456789Z {"msg":"Starting discovery v5 search"}\n'
        '2026-11-20T10:00:01Z {"msg":"Kademlia discovery started"}'
    )
    assert backend_start(logs, "discv5").microsecond == 123456
    assert backend_start(logs, "service").second == 1
    assert backend_start("", "discv5") is None


def test_counter_cost_reports_missing_data_and_resets():
    assert counter_cost([])["available"] is False
    assert counter_cost([[1, "10"], [2, "1"]])["available"] is False
    assert counter_cost([[1, "NaN"], [2, "1"]])["available"] is False
    result = counter_cost([[3, "25"], [1, "10"]])
    assert result["delta"] == 15
    assert result["sampled_duration_seconds"] == 2


def test_resource_queries_are_pod_scoped_bounded_and_keep_missing_values(monkeypatch):
    get = Mock(
        return_value=SimpleNamespace(
            raise_for_status=lambda: None,
            json=lambda: {"status": "success", "data": {"result": []}},
        )
    )
    monkeypatch.setattr("src.deployments.experiments.discovery.analysis.requests.get", get)
    result = query_resources(
        config(), "test-ns", record(pod="probe-0", backend_started_at="2026-11-20T10:00:00+00:00")
    )
    assert result["available"] is False
    assert len(get.call_args_list) == 3
    for call in get.call_args_list:
        params = call.kwargs["params"]
        assert 'namespace="test-ns",pod="probe-0"' in params["query"]
        assert params["end"] - params["start"] == 10
    assert query_resources(config(metrics_url=""), "test", {})["available"] is False


def make_experiment(tmp_path, **kwargs):
    return DiscoveryExperiment(
        api_client=ApiClient(),
        namespace="test-ns",
        output_folder=tmp_path,
        events_log_path=tmp_path / "events.log",
        config=config(**kwargs),
    )


async def test_rest_proxy_preserves_json_through_the_real_kubernetes_sdk():
    api = ApiClient()
    response = HTTPResponse(
        body=BytesIO(json.dumps([peer("a")]).encode()), status=200, preload_content=False
    )
    api.rest_client.GET = Mock(return_value=response)
    client = DiscoveryClient(api, "test-ns")
    assert await client.get("probe-0", "/admin/v1/peers") == [peer("a")]
    assert api.rest_client.GET.call_args.kwargs["_preload_content"] is False


@pytest.mark.parametrize("incremental", [False, True])
async def test_logs_accept_kubernetes_responses_and_preserve_text_with_the_real_sdk(incremental):
    api = ApiClient()
    logs = log_line(0, msg="Added provided service", service="/test/service", serviceId=[1])

    def request(method, url, **kwargs):
        # Exercise the real SDK HTTP handling, including content negotiation.
        # A Kubernetes Status response cannot be negotiated as text/plain.
        accepted = {value.strip() for value in kwargs["headers"]["Accept"].split(",")}
        if not accepted.intersection({"*/*", "application/json"}):
            return HTTPResponse(
                body=b'{"kind":"Status","reason":"NotAcceptable","code":406}',
                status=406,
                headers={"Content-Type": "application/json"},
            )
        assert method == "GET"
        assert url.endswith("/api/v1/namespaces/test-ns/pods/target-0/log")
        return HTTPResponse(body=logs.encode(), status=200, headers={"Content-Type": "text/plain"})

    api.rest_client.pool_manager.request = Mock(side_effect=request)
    client = DiscoveryClient(api, "test-ns")
    cursor = utcnow() if incremental else None
    assert await client.logs("target-0", since_time=cursor) == logs
    params = dict(api.rest_client.pool_manager.request.call_args.kwargs["fields"])
    if incremental:
        assert params["sinceTime"] == cursor.isoformat()
    else:
        assert "sinceTime" not in params
    assert params["timestamps"] is True
    assert params["container"] == "waku"


@pytest.mark.parametrize("status", [401, 403, 404, 503])
async def test_log_errors_preserve_the_original_kubernetes_status(status):
    api = ApiClient()
    body = json.dumps({"kind": "Status", "status": "Failure", "code": status})
    api.rest_client.pool_manager.request = Mock(
        return_value=HTTPResponse(
            body=body.encode(), status=status, headers={"Content-Type": "application/json"}
        )
    )
    with pytest.raises(ApiException) as error:
        await DiscoveryClient(api, "test-ns").logs("target-0")
    assert error.value.status == status
    assert json.loads(error.value.body)["code"] == status


async def test_early_observation_preserves_start_and_registration_across_rotation(tmp_path):
    client = DiscoveryClient(ApiClient(), "test-ns")
    service, registrar = "/test/rare", "remote-resident"
    initial = (
        log_line(0, msg="Kademlia discovery started")
        + log_line(1, msg="Added provided service", service=service, serviceId=[1])
        + log_line(2, msg="Advert accepted", serviceId=[1], registrar=registrar)
    )
    noise = log_line(3, msg="Noise handshake frame received", lvl="TRC")
    rotated = asyncio.Event()
    loop = asyncio.get_running_loop()
    calls = []

    def request(*args, **kwargs):
        calls.append(kwargs)
        if len(calls) == 1:
            raise ApiException(status=404)  # Observer starts before the pod exists.
        if len(calls) == 2:
            return initial
        loop.call_soon_threadsafe(rotated.set)
        return noise  # Kubelet has removed the file containing all startup events.

    client.api.api_client.call_api = Mock(side_effect=request)
    journal = tmp_path / "evidence.log"
    client.observe_logs("target-0", journal)
    try:
        await asyncio.wait_for(rotated.wait(), timeout=5)
        start = await client.wait_for_start("target-0", "service", timeout=1)
        assert start.isoformat() == "2026-11-20T10:00:00+00:00"
        evidence = await client.wait_for_registration(
            "target-0", service, {registrar}, 1, tmp_path / "registration.log"
        )
        assert evidence["registrar_id"] == registrar
        assert evidence["accepted_at"] == "2026-11-20T10:00:02+00:00"
        assert journal.read_text() == initial
        params = dict(calls[2]["query_params"])
        assert params["sinceTime"] == "2026-11-20T10:00:02+00:00"
        # A different pod must still supply its own native startup event.
        with pytest.raises(TimeoutError, match="No service startup marker"):
            await client.wait_for_start("other-0", "service", timeout=0.01)
    finally:
        await client.close()
    assert not client._observers


async def test_sampler_keeps_failed_polls_and_continues(tmp_path):
    exp = make_experiment(tmp_path, duration_seconds=0.06, poll_interval_seconds=0.005)
    client = SimpleNamespace(
        get=AsyncMock(
            side_effect=[
                ApiException(status=503, reason="starting"),
                [],
                [],
                [],
                [],
                [],
                [],
                [],
                [],
                [],
                [],
                [],
                [],
                [],
            ]
        )
    )
    await exp._sample(client, "probe", utcnow(), tmp_path)
    samples = [json.loads(line) for line in (tmp_path / "samples.jsonl").read_text().splitlines()]
    assert samples[0]["error"].startswith("HTTP 503")
    assert any(sample.get("peers") == [] for sample in samples)
    assert all(sample["request_started_seconds"] <= sample["elapsed_seconds"] for sample in samples)


async def test_sampler_does_not_turn_authorization_failure_or_absent_data_into_zero_coverage(
    tmp_path,
):
    exp = make_experiment(tmp_path, duration_seconds=0.03, poll_interval_seconds=0.01)
    client = SimpleNamespace(get=AsyncMock(side_effect=ApiException(status=403)))
    with pytest.raises(ApiException):
        await exp._sample(client, "probe", utcnow(), tmp_path)
    client.get.side_effect = ApiException(status=503)
    with pytest.raises(TimeoutError, match="No successful"):
        await exp._sample(client, "probe", utcnow(), tmp_path)


async def test_trial_restarts_invalidate_result_and_still_archive_and_cleanup(
    tmp_path, monkeypatch
):
    exp = make_experiment(tmp_path)
    monkeypatch.setattr(DiscoveryExperiment, "deploy", AsyncMock())
    monkeypatch.setattr(DiscoveryExperiment, "_sample", AsyncMock())
    cleanup = Mock()
    monkeypatch.setattr(
        "src.deployments.experiments.discovery.experiment.get_cleanup", Mock(return_value=cleanup)
    )
    client = SimpleNamespace(
        wait_for_start=AsyncMock(return_value=utcnow()),
        observe_logs=Mock(),
        stop_observing=AsyncMock(),
        inventory=AsyncMock(
            return_value={"discovery-discv5-probe-0-0": {"peer_id": "probe", "restarts": 1}}
        ),
        logs=AsyncMock(return_value="logs"),
    )
    target = {"peer_id": "chosen", "pod": "target-0", "index": 0}
    await exp._trial(client, 0, "discv5", ["seed"], {}, set(), target)
    saved = json.loads((tmp_path / "trials/0/discv5/trial.json").read_text())
    assert saved["status"] == "invalid"
    assert saved["target_peer"] == target
    assert "restarted" in saved["error"]
    assert exp._failures
    cleanup.assert_called_once()
    assert (tmp_path / "trials/0/discv5/probe.log").read_text() == "logs"


async def test_dry_run_builds_all_groups_without_observing_or_sleeping(tmp_path, monkeypatch):
    exp = make_experiment(tmp_path)
    exp.dry_run = True
    sleep = AsyncMock()
    monkeypatch.setattr("src.deployments.experiments.discovery.experiment.asyncio.sleep", sleep)
    deploy = AsyncMock()
    monkeypatch.setattr(DiscoveryExperiment, "deploy", deploy)
    inventory = AsyncMock()
    monkeypatch.setattr(DiscoveryClient, "inventory", inventory)
    prepare_namespace = Mock()
    monkeypatch.setattr(
        "src.deployments.experiments.discovery.experiment.ensure_namespace", prepare_namespace
    )
    cleanup = Mock()
    monkeypatch.setattr(
        "src.deployments.experiments.discovery.experiment.cleanup_discovery", cleanup
    )
    await exp._run()
    inventory.assert_not_called()
    prepare_namespace.assert_not_called()
    cleanup.assert_not_called()
    sleep.assert_not_awaited()
    deployed = [obj for call in deploy.call_args_list for obj in call.args[0]]
    statefulsets = [obj for obj in deployed if obj.kind == "StatefulSet"]
    assert {obj.metadata.name: obj.spec.replicas for obj in statefulsets} == {
        "discovery-discv5-bootstrap": 1,
        "discovery-service-bootstrap": 1,
        "discovery-discv5-background": 500,
        "discovery-service-background": 500,
        "discovery-discv5-target": 1,
        "discovery-service-target": 1,
        "discovery-discv5-probe-0": 1,
        "discovery-service-probe-0": 1,
    }
    assert len([obj for obj in deployed if obj.kind == "Service"]) == 2
    # 1,006 pods are created across phases; both bootstraps leave before targets start.
    assert sum(obj.spec.replicas for obj in statefulsets) == 1006
    for obj in statefulsets:
        limit = 1000
        assert f"--max-connections={limit}" in obj.spec.template.spec.containers[0].args
        container = obj.spec.template.spec.containers[0]
        assert container.readiness_probe.http_get.path == "/debug/v1/info"
        env = {entry.name: entry.value for entry in container.env}
        if "-probe-" in obj.metadata.name:
            assert env["LOGOS_DISCOVERY_ADVERTISE_SERVICE"] == ""
            assert env["LOGOS_DISCOVERY_SEARCH_SERVICE"] == exp.config.target_service_id
            assert "DISCOVERY_TARGET_POD" not in env
        elif obj.metadata.name.endswith("-target"):
            assert env["LOGOS_DISCOVERY_ADVERTISE_SERVICE"] == exp.config.target_service_id
        else:
            assert env["LOGOS_DISCOVERY_ADVERTISE_SERVICE"] == exp.config.generic_service_id
    assert "backend" not in ExpConfig.model_fields
    assert run_discovery_analysis(exp) == {"status": "dry_run"}


async def test_one_failed_joiner_does_not_stop_the_other_arm(tmp_path, monkeypatch):
    exp = make_experiment(tmp_path)
    monkeypatch.setattr(DiscoveryExperiment, "deploy", AsyncMock())
    cleanup = Mock()
    monkeypatch.setattr(
        "src.deployments.experiments.discovery.experiment.get_cleanup", Mock(return_value=cleanup)
    )
    started = set()
    barrier = asyncio.Event()

    async def observe(self, client, pod, start, folder, *, record=None):
        started.add(folder.name)
        if started == set(BACKENDS):
            barrier.set()
        await asyncio.wait_for(barrier.wait(), timeout=1)
        if folder.name == "service":
            raise RuntimeError("service observation failed")
        (folder / "samples.jsonl").write_text(json.dumps(sample(1)) + "\n")

    async def inventory(pods):
        return {pod: {"peer_id": pod, "restarts": 0} for pod in pods}

    monkeypatch.setattr(DiscoveryExperiment, "_sample", observe)
    client = SimpleNamespace(
        wait_for_start=AsyncMock(return_value=utcnow()),
        observe_logs=Mock(),
        stop_observing=AsyncMock(),
        inventory=AsyncMock(side_effect=inventory),
        logs=AsyncMock(return_value="logs"),
    )
    previous_ids = set()
    outcomes = await asyncio.gather(
        *(
            exp._trial(client, 0, backend, [], {}, previous_ids, {"peer_id": f"chosen-{backend}"})
            for backend in BACKENDS
        )
    )
    assert [outcome["status"] for outcome in outcomes] == ["completed", "invalid"]
    assert cleanup.call_count == 2
    for backend in BACKENDS:
        assert (tmp_path / f"trials/0/{backend}/trial.json").exists()
        assert (tmp_path / f"trials/0/{backend}/probe.log").exists()
    assert exp._failures == ["Discovery service trial 0: service observation failed"]


async def test_namespace_setup_failure_prevents_workload_deployment(tmp_path, monkeypatch):
    exp = make_experiment(tmp_path)
    deploy = AsyncMock()
    monkeypatch.setattr(DiscoveryExperiment, "deploy", deploy)
    error = ApiException(status=403)
    monkeypatch.setattr(
        "src.deployments.experiments.discovery.experiment.ensure_namespace", Mock(side_effect=error)
    )
    with pytest.raises(ApiException) as caught:
        await exp._run()
    assert caught.value is error
    deploy.assert_not_called()


async def test_scoped_cleanup_runs_before_setup_and_after_setup_failure(tmp_path, monkeypatch):
    exp = make_experiment(tmp_path)
    cleanup = Mock()
    monkeypatch.setattr(
        "src.deployments.experiments.discovery.experiment.ensure_namespace",
        Mock(return_value=False),
    )
    monkeypatch.setattr(
        "src.deployments.experiments.discovery.experiment.cleanup_discovery", cleanup
    )
    monkeypatch.setattr(
        DiscoveryExperiment, "deploy", AsyncMock(side_effect=RuntimeError("setup failed"))
    )
    with pytest.raises(RuntimeError, match="setup failed"):
        with ExitStack() as exp._stack:
            await exp._run()
    assert cleanup.call_count == 2
    assert cleanup.call_args_list[0].kwargs == {"timeout": exp.config.startup_timeout}
    assert cleanup.call_args_list[1].args == ("test-ns", exp.api_client)


async def test_startup_cleanup_failure_prevents_deployment(tmp_path, monkeypatch):
    exp = make_experiment(tmp_path)
    monkeypatch.setattr(
        "src.deployments.experiments.discovery.experiment.ensure_namespace",
        Mock(return_value=False),
    )
    monkeypatch.setattr(
        "src.deployments.experiments.discovery.experiment.cleanup_discovery",
        Mock(side_effect=TimeoutError("stale pod")),
    )
    deploy = AsyncMock()
    monkeypatch.setattr(DiscoveryExperiment, "deploy", deploy)
    with pytest.raises(TimeoutError, match="stale pod"):
        await exp._run()
    deploy.assert_not_called()


def saved_ground_truth(tmp_path, service_id=None):
    (tmp_path / "ground_truth.json").write_text(
        json.dumps(
            {
                "execution": "parallel",
                "primary_metric": "time_to_target_peer_seconds",
                "target_service_id": service_id,
                "measurement": "sampled",
                "backends": {
                    backend: {
                        "targets": {"target-0": {"peer_id": f"target-{backend}"}},
                        "bootstrap": {"seed-0": {"peer_id": f"seed-{backend}"}},
                        "target_peer": {
                            "peer_id": f"target-{backend}",
                            "pod": "target-0",
                            "index": 0,
                        },
                    }
                    for backend in BACKENDS
                },
            }
        )
    )


def save_trial(tmp_path, backend, time, **kwargs):
    folder = tmp_path / "trials/0" / backend
    folder.mkdir(parents=True)
    (folder / "trial.json").write_text(
        json.dumps(record(backend=backend, pod=f"probe-{backend}", **kwargs))
    )
    origin = "Discv5" if backend == "discv5" else "Kademlia"
    (folder / "samples.jsonl").write_text(
        json.dumps(
            sample(
                time,
                peer(f"target-{backend}", origin),
                peer("target-service" if backend == "discv5" else "target-discv5", origin),
            )
        )
        + "\n"
    )


def test_paired_artifacts_produce_comparison_csv_and_combined_plot(tmp_path):
    exp = make_experiment(tmp_path, useful_peers=1, metrics_url="")
    saved_ground_truth(tmp_path)
    truth = json.loads((tmp_path / "ground_truth.json").read_text())
    truth.update(
        admission_mode="zero-parameters",
        admission_parameters={"safety_param": 0.0, "ip_sim_coefficient": 0.0},
        provider_preparation={
            "service": {"registration_seconds": 2},
            "discv5": {"settle_seconds": 10},
        },
    )
    (tmp_path / "ground_truth.json").write_text(json.dumps(truth))
    save_trial(tmp_path, "discv5", 2, target_age_at_search_seconds=12)
    save_trial(
        tmp_path,
        "service",
        4,
        backend_started_at="2026-11-20T10:00:03+00:00",
        target_age_at_search_seconds=20,
    )
    # Historical runs keep their saved count when current defaults have increased.
    (tmp_path / "metadata.json").write_text(json.dumps({"params": {"num_trials": 1}}))
    exp.config = exp.config.model_copy(update={"num_trials": 30})
    summary = run_discovery_analysis(exp)
    assert summary["num_trials"] == 1
    assert summary["primary_metric"] == "time_to_target_peer_seconds"
    for backend, seconds in (("discv5", 2), ("service", 4)):
        target = summary["backends"][backend]["aggregate"]["target_peer"]
        assert target["success_rate"] == 1
        assert target["median_seconds_among_found"] == seconds
    assert (
        summary["backends"]["discv5"]["aggregate"]["thresholds"]["100_percent"][
            "median_seconds_among_reached"
        ]
        == 2
    )
    assert (
        summary["backends"]["service"]["aggregate"]["thresholds"]["100_percent"][
            "median_seconds_among_reached"
        ]
        == 4
    )
    assert summary["valid_pairs"] == 1
    assert summary["paired_trials"][0]["startup_skew_seconds"] == 3
    assert summary["paired_trials"][0]["observation_overlap_seconds"] == 7
    assert summary["paired_trials"][0]["target_peer_seconds"] == {"discv5": 2, "service": 4}
    assert summary["paired_trials"][0]["target_peer_service_minus_discv5_seconds"] == 2
    assert (
        summary["paired_trials"][0]["thresholds"]["100_percent"]["service_minus_discv5_seconds"]
        == 2
    )
    for trial in summary["trials"]:
        assert trial["first_seen_seconds"] == {
            f"target-{trial['backend']}": 2 if trial["backend"] == "discv5" else 4
        }
    assert not (tmp_path / "analysis_data/coverage.png").exists()
    assert (tmp_path / "analysis_data/pair_latencies.png").stat().st_size > 0
    assert (tmp_path / "analysis_data/pair_results.csv").exists()
    assert (tmp_path / "analysis_data/target_peer.png").stat().st_size > 0
    for backend in BACKENDS:
        assert not (tmp_path / f"analysis_data/coverage_{backend}_0.csv").exists()
    with (tmp_path / "analysis_data/comparison.csv").open() as output:
        rows = list(csv.DictReader(output))
    assert [row["backend"] for row in rows] == list(BACKENDS)
    assert [row["100_percent_median_seconds_among_reached"] for row in rows] == ["2", "4"]
    assert [row["target_peer_median_seconds_among_found"] for row in rows] == ["2", "4"]
    assert [row["target_peer_id"] for row in rows] == ["target-discv5", "target-service"]
    assert [row["admission_mode"] for row in rows] == ["disabled", "zero-parameters"]
    assert [row["safety_param"] for row in rows] == ["", "0.0"]
    assert [row["ip_sim_coefficient"] for row in rows] == ["", "0.0"]
    assert summary["admission_parameters"] == {"safety_param": 0.0, "ip_sim_coefficient": 0.0}
    assert [row["registration_seconds"] for row in rows] == ["", "2"]
    assert [row["target_settle_seconds"] for row in rows] == ["10", ""]
    assert [row["median_target_age_at_search_seconds"] for row in rows] == ["12", "20"]
    assert (
        json.loads((tmp_path / "analysis_data/discovery_summary.json").read_text())["valid_pairs"]
        == 1
    )


def test_service_lookup_artifacts_remain_distinct_from_incidental_peer_store_sightings(tmp_path):
    exp = make_experiment(tmp_path, metrics_url="")
    service_id = exp.config.target_service_id
    saved_ground_truth(tmp_path, service_id=service_id)
    for backend in BACKENDS:
        save_trial(tmp_path, backend, 2, target_service_id=service_id)
    logs = (
        log_line(0, msg="Kademlia discovery started")
        + log_line(
            5,
            msg="Peer added via service discovery",
            source="service lookup",
            peerId="target-service",
            protocols=[service_id],
        )
        + log_line(6, msg="Service lookup complete", service=service_id, found=1)
    )
    (tmp_path / "trials/0/service/probe.log").write_text(logs)
    summary = run_discovery_analysis(exp)
    assert summary["paired_trials"][0]["target_peer_seconds"] == {"discv5": 2, "service": 2}
    service = summary["backends"]["service"]["aggregate"]["service_lookup"]
    assert service["found"] == 1
    assert service["median_seconds_among_found"] == 5
    assert summary["backends"]["discv5"]["aggregate"]["service_lookup"]["unavailable_trials"] == 1
    assert (tmp_path / "analysis_data/service_lookup.png").stat().st_size > 0
    with (tmp_path / "analysis_data/comparison.csv").open() as output:
        rows = list(csv.DictReader(output))
    assert float(rows[1]["service_lookup_median_seconds_among_found"]) == 5
    assert rows[0]["service_lookup_median_seconds_among_found"] == ""


def test_missing_arm_is_invalid_in_comparison_and_other_results_are_preserved(tmp_path):
    exp = make_experiment(tmp_path, useful_peers=1, metrics_url="")
    saved_ground_truth(tmp_path)
    save_trial(tmp_path, "discv5", 2)
    summary = run_discovery_analysis(exp)
    assert summary["valid_pairs"] == 0
    assert summary["backends"]["discv5"]["aggregate"]["valid_trials"] == 1
    assert summary["backends"]["service"]["aggregate"]["invalid_trials"] == 1
    pair = summary["paired_trials"][0]
    assert pair["invalid_backends"] == ["service"]
    assert pair["thresholds"]["100_percent"]["service_minus_discv5_seconds"] is None
    assert pair["service_minus_discv5_final_coverage"] is None
    assert pair["target_peer_service_minus_discv5_seconds"] is None


def test_paired_threshold_deltas_do_not_treat_timeouts_as_zero():
    discv5 = summarize_trial(record(), [sample(1, peer("a"))], {"a"}, 1, {"peer_id": "a"})
    service = summarize_trial(record(backend="service"), [sample(1)], {"b"}, 1, {"peer_id": "b"})
    pair = compare_pair(0, [discv5, service])
    assert pair["valid"]
    assert pair["thresholds"]["k"]["seconds"] == {"discv5": 1, "service": None}
    assert pair["thresholds"]["k"]["service_minus_discv5_seconds"] is None
    assert pair["target_peer_seconds"] == {"discv5": 1, "service": None}
    assert pair["target_peer_service_minus_discv5_seconds"] is None


def test_checkpoints_distinguish_five_and_ten_minutes_without_extending_old_runs():
    trial = summarize_trial(
        record(duration_seconds=600),
        [sample(450, peer("chosen"))],
        {"chosen"},
        1,
        {"peer_id": "chosen"},
    )
    summary = aggregate([trial])
    assert summary["checkpoints"]["300"]["target_peer"]["found"] == 0
    assert summary["checkpoints"]["300"]["target_peer"]["not_found"] == 1
    assert summary["checkpoints"]["600"]["target_peer"]["found"] == 1
    short = summarize_trial(
        record(duration_seconds=300),
        [sample(100, peer("chosen"))],
        {"chosen"},
        1,
        {"peer_id": "chosen"},
    )
    summary = aggregate([short])
    assert summary["checkpoints"]["300"]["target_peer"]["found"] == 1
    assert summary["checkpoints"]["600"]["target_peer"]["valid_trials"] == 0
    assert summary["checkpoints"]["600"]["target_peer"]["unavailable_trials"] == 1


def test_connectivity_diagnostics_are_bounded_by_the_search_window():
    logs = (
        log_line(0, msg="Incoming connection limit reached")
        + log_line(1, msg="Connection upgrade failed")
        + log_line(2, msg="Routing table remains below minimum", peers=1, minimum=10)
        + log_line(11, msg="Incoming connection limit reached")
    )
    result = connectivity_diagnostics(logs, record())
    assert result["events"]["Incoming connection limit reached"] == 1
    assert result["events"]["Connection upgrade failed"] == 1
    assert result["routing_sizes_when_below_minimum"] == [1]
    assert not connectivity_diagnostics(None, record())["available"]


def test_connectivity_diagnostics_expose_ignored_relay_configuration():
    logs = log_line(0, msg="Relay peer connections", inRelayConns="0/34", outRelayConns="0/16")
    logs += log_line(1, msg="relay peer limit reached, evicting peer")
    result = connectivity_diagnostics(logs, record(), expected_relay_target=20)
    assert result["observed_relay_targets"] == [50]
    assert result["relay_budget_matches_config"] is False
    assert result["events"]["relay peer limit reached, evicting peer"] == 1


def test_connection_limits_are_counted_inside_debug_errors_once_per_event():
    limit = "Total outgoing connections limit reached"
    protocol = "/logos/service-discovery/1.0.0"
    logs = log_line(
        0,
        msg="Protocol stream establishment failed",
        err=f"failed getOutgoingSlot: {limit}",
        protocols=[protocol],
    )
    logs += log_line(1, msg=limit, err=limit, protocols=[protocol])
    logs += log_line(2, msg="Connection upgrade failed", error="Incoming connection limit reached")
    logs += log_line(
        11, msg="Protocol stream establishment failed", err=limit, protocols=[protocol]
    )
    result = connectivity_diagnostics(logs, record())
    assert result["events"][limit] == 2
    assert result["events"]["Incoming connection limit reached"] == 1
    assert result["connection_limit_failures_by_protocol"] == {protocol: 2}


@pytest.mark.parametrize(
    "backend,stop_when_found,reason",
    [
        ("discv5", True, "target_peer_found"),
        ("discv5", False, "deadline"),
        ("service", True, "deadline"),
    ],
)
async def test_live_sampler_stops_on_goal_but_not_incidental_service_peer(
    tmp_path, backend, stop_when_found, reason
):
    exp = make_experiment(
        tmp_path, duration_seconds=0.07, poll_interval_seconds=0.01, stop_when_found=stop_when_found
    )
    client = DiscoveryClient(ApiClient(), "test-ns")
    client.get = AsyncMock(return_value=[peer("chosen", "UnknownOrigin")])
    trial = record(
        backend=backend,
        target_peer={"peer_id": "chosen"},
        target_service_id="/test/service",
        duration_seconds=0.07,
    )
    result = await exp._sample(client, "searcher", utcnow(), tmp_path, record=trial)
    assert result["stop_reason"] == reason
    rows = [json.loads(line) for line in (tmp_path / "samples.jsonl").read_text().splitlines()]
    if reason == "deadline":
        assert result["observed_duration_seconds"] == 0.07
        assert len(rows) > 1
    else:
        assert len(rows) == 1 and result["observed_duration_seconds"] < 0.07
    assert trial["stop_reason"] == reason
    client.api.api_client.close()


async def test_live_service_stop_requires_exact_native_lookup_and_takes_final_snapshot(tmp_path):
    from datetime import timedelta

    exp = make_experiment(tmp_path, duration_seconds=0.3, poll_interval_seconds=0.01)
    client = DiscoveryClient(ApiClient(), "test-ns")
    start = utcnow()
    service = "/test/service"

    def evidence(identity="chosen", protocol=service, source="service lookup"):
        return json.dumps(
            {
                "ts": (start + timedelta(milliseconds=1)).isoformat(),
                "msg": "Peer added via service discovery",
                "peerId": identity,
                "protocols": [protocol],
                "source": source,
            }
        )

    client._evidence["searcher"] = {
        evidence(identity="wrong"),
        evidence(protocol="/wrong"),
        evidence(source="startup"),
    }
    reads = 0

    async def get(*args):
        nonlocal reads
        reads += 1
        if reads == 2:
            client._evidence["searcher"].add(evidence())
        return [peer("chosen", "UnknownOrigin")]

    client.get = AsyncMock(side_effect=get)
    trial = record(backend="service", target_peer={"peer_id": "chosen"}, target_service_id=service)
    result = await exp._sample(client, "searcher", start, tmp_path, record=trial)
    assert result["stop_reason"] == "service_lookup_found"
    assert reads == 3  # Incidental sightings and wrong native evidence did not stop it.
    assert result["observed_duration_seconds"] < 0.3
    client.api.api_client.close()


def test_early_native_success_without_peer_sighting_is_unavailable_not_peer_timeout():
    target, service = {"peer_id": "chosen"}, "/test/service"
    trial = summarize_trial(
        record(
            backend="service",
            duration_seconds=120,
            observed_duration_seconds=4,
            stop_reason="service_lookup_found",
        ),
        [sample(1), {"elapsed_seconds": 4, "error": "REST failure"}],
        {"chosen"},
        1,
        target,
    )
    assert trial["valid"]
    assert not trial["target_peer"]["available"]
    assert not trial["target_peer"]["censored"]
    assert trial["polling"]["max_unobserved_gap_seconds"] == 3
    logs = log_line(0, msg="Kademlia discovery started") + log_line(
        3,
        msg="Peer added via service discovery",
        peerId="chosen",
        protocols=[service],
        source="service lookup",
    )
    trial["service_lookup"] = summarize_service_lookup(trial, logs, target, service)
    trial["discovery_goal"] = trial["service_lookup"]
    summary = aggregate([trial])
    assert summary["discovery_goal"]["success_rate"] == 1
    assert summary["target_peer"]["unavailable_trials"] == 1
    assert summary["checkpoints"]["120"]["discovery_goal"]["found"] == 1
    missing = summarize_service_lookup(
        trial, log_line(0, msg="Kademlia discovery started"), target, service
    )
    assert not missing["available"] and not missing["censored"]


def test_resource_queries_and_overlap_end_at_actual_search_stop(monkeypatch):
    from datetime import datetime

    start = datetime.fromisoformat(record()["backend_started_at"]).timestamp()
    response = Mock()
    response.json.return_value = {
        "status": "success",
        "data": {"result": [{"values": [[start, "1"], [start + 3, "3"], [start + 9, "20"]]}]},
    }
    get = Mock(return_value=response)
    monkeypatch.setattr("src.deployments.experiments.discovery.analysis.requests.get", get)
    trial = record(pod="searcher", duration_seconds=120, observed_duration_seconds=3)
    resource = query_resources(config(), "test", trial)
    assert resource["requested_end_timestamp"] == start + 3
    assert all(call.kwargs["params"]["end"] == start + 3 for call in get.call_args_list)
    assert resource["metrics"]["cpu_seconds"]["delta"] == 2
    arms = [
        summarize_trial({**trial, "backend": b}, [sample(1, peer("chosen"))], {"chosen"}, 1)
        for b in BACKENDS
    ]
    assert compare_pair(0, arms)["observation_overlap_seconds"] == 3


async def test_current_registration_rejects_twenty_minute_old_proof_until_natural_refresh(
    tmp_path, monkeypatch
):
    from datetime import datetime

    client = DiscoveryClient(ApiClient(), "test-ns")
    monkeypatch.setattr(
        "src.deployments.experiments.discovery.client.utcnow",
        lambda: datetime.fromisoformat("2026-11-20T10:20:00+00:00"),
    )
    declared = log_line(0, msg="Added provided service", service="/test/service", serviceId=[1])
    old = log_line(1, msg="Advert accepted", registrar="resident", serviceId=[1])
    fresh = (
        "2026-11-20T10:19:00Z "
        + json.dumps({"msg": "Advert accepted", "registrar": "resident", "serviceId": [1]})
        + "\n"
    )
    client.logs = AsyncMock(side_effect=[declared + old, fresh])
    monkeypatch.setattr("src.deployments.experiments.discovery.client.asyncio.sleep", AsyncMock())
    result = await client.wait_for_registration(
        "target",
        "/test/service",
        {"resident"},
        1,
        tmp_path / "registration.log",
        require_current=True,
    )
    assert client.logs.await_count == 2
    assert result["registrars"][0]["accepted_at"] == "2026-11-20T10:19:00+00:00"
    client.api.api_client.close()


@pytest.mark.parametrize(
    "message,service_hash",
    [
        ("Added provided service", [1, 2, 3]),
        ("Provided service advert stored", "d8756084be09...d7220d476395"),
    ],
)
async def test_registration_supports_both_upstream_log_formats(tmp_path, message, service_hash):
    client = DiscoveryClient(ApiClient(), "test-ns")
    logs = log_line(0, msg=message, service="/test/service", serviceId=service_hash)
    logs += log_line(1, msg="Advert accepted", serviceId=service_hash, registrar="target-self")
    logs += log_line(2, msg="Advert accepted", serviceId="wrong-hash", registrar="resident")
    logs += log_line(3, msg="Advert accepted", serviceId=service_hash, registrar="resident")
    client.logs = AsyncMock(return_value=logs)
    result = await client.wait_for_registration(
        "target", "/test/service", {"resident"}, 1, tmp_path / "registration.log"
    )
    assert result["registrar_id"] == "resident"
    assert result["accepted_at"] == "2026-11-20T10:00:03+00:00"
    assert message in client._retain_evidence("target", logs)
    with pytest.raises(ValueError, match="instead of"):
        await client.wait_for_registration(
            "target", "/wrong/service", {"resident"}, 1, tmp_path / "wrong.log"
        )
    await client.close()
    client.api.api_client.close()
