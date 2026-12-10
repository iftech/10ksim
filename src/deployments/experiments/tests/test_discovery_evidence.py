"""Native evidence remains available even when the first main-container log rotates."""

import asyncio
import json
import os
import subprocess
import tempfile
import time
from types import SimpleNamespace
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest
from kubernetes.client import ApiClient, V1EnvVar

from src.deployments.experiments.discovery.builders import build_nodes
from src.deployments.experiments.discovery.client import DiscoveryClient, backend_start, log_events
from src.deployments.experiments.discovery.config import ExpConfig
from src.deployments.experiments.discovery.evidence import CONTAINER, DIRECTORY, preserve_evidence

IMAGE = {"repo": "albertodst/logos-delivery", "tag": "v0.41.0-discovery-zero-params"}
DOCKER = pytest.mark.skipif(
    os.environ.get("DISCOVERY_DOCKER_TESTS") != "1",
    reason="Requires the existing Delivery image and local Docker",
)


def native(seconds=0, **event):
    return json.dumps({"ts": f"2026-11-27 12:00:{seconds:02d}.123+00:00", **event}) + "\n"


def test_start_and_event_times_come_from_native_json_not_forwarding_time():
    logs = native(msg="Kademlia discovery started") + native(2, msg="Service lookup complete")
    assert backend_start(logs, "service") == datetime(
        2026, 11, 27, 12, 0, 0, 123000, tzinfo=timezone.utc
    )
    assert [t.second for t, _ in log_events(logs)] == [0, 2]
    assert backend_start(json.dumps({"msg": "Kademlia discovery started"}), "service") is None
    assert backend_start(native(msg="Noise", err="Kademlia discovery started"), "service") is None
    cri = "2026-11-27T12:00:10.456789Z " + json.dumps(
        {"msg": "Kademlia discovery started", "ts": "2026-11-27 12:00:00.123+00:00"}
    )
    assert backend_start(cri, "service").second == 10  # Historical CRI semantics stay intact.


async def test_sidecar_reads_keep_early_events_and_do_not_use_native_time_as_cri_cursor(tmp_path):
    client = DiscoveryClient(ApiClient(), "test-ns", log_poll_interval=0.01)
    logs = native(msg="Kademlia discovery started") + native(
        1, msg="Added provided service", service="/rare", serviceId=[7]
    )
    logs += native(2, msg="Advert accepted", serviceId=[7], registrar="remote")
    client.api.api_client.call_api = Mock(
        side_effect=lambda *a, **kw: SimpleNamespace(
            read=lambda: logs.encode(), release_conn=lambda: None
        )
    )
    path = tmp_path / "events.log"
    client.observe_logs("target", path, container=CONTAINER, timestamps=False)
    try:
        start = await client.wait_for_start("target", "service", timeout=1)
        await client.logs("target", since_time=start)
        for call in client.api.api_client.call_api.call_args_list:
            query = dict(call.kwargs["query_params"])
            assert query["container"] == CONTAINER and query["timestamps"] is False
            assert "sinceTime" not in query
        result = await client.wait_for_registration(
            "target", "/rare", {"remote"}, 1, tmp_path / "registration.log"
        )
        assert result["remote_confirmed"]
        assert result["accepted_at"] == "2026-11-27T12:00:02.123000+00:00"
        assert path.read_text().count("Kademlia discovery started") == 1
    finally:
        await client.close()
        client.api.api_client.close()


async def test_native_registration_journal_deduplicates_full_replays(tmp_path, monkeypatch):
    client = DiscoveryClient(ApiClient(), "test-ns")
    declaration = native(msg="Added provided service", service="/rare", serviceId=[7])
    acceptance = native(1, msg="Advert accepted", serviceId=[7], registrar="remote")
    client.logs = AsyncMock(side_effect=[declaration, declaration + acceptance])
    monkeypatch.setattr("src.deployments.experiments.discovery.client.asyncio.sleep", AsyncMock())
    path = tmp_path / "registration.log"
    result = await client.wait_for_registration("target", "/rare", {"remote"}, 1, path)
    assert result["remote_confirmed"]
    assert path.read_text() == declaration + acceptance
    await client.close()
    client.api.api_client.close()


@pytest.mark.parametrize("role", ["target", "probe"])
def test_log_helper_preserves_original_node_flags_and_service_roles(role):
    cfg = ExpConfig(image=IMAGE, num_trials=2)
    group = build_nodes("test", cfg, "service", "test", 1, [], role=role)
    original = [
        *group.spec.template.spec.containers[0].command,
        *group.spec.template.spec.containers[0].args,
    ]
    preserve_evidence(group, cfg, role=role)
    node, helper = group.spec.template.spec.containers
    assert node.args[1:] == original
    assert helper.name == CONTAINER
    assert node.image == helper.image == str(cfg.image)
    env = {e.name: e.value for e in node.env}
    assert env["LOGOS_DISCOVERY_ADVERTISE_SERVICE"] == (
        "" if role == "probe" else cfg.target_service_id
    )
    assert env["LOGOS_DISCOVERY_SEARCH_SERVICE"] == (
        cfg.target_service_id if role == "probe" else cfg.generic_service_id
    )
    assert "Kademlia discovery started" in env["DISCOVERY_EVIDENCE_MESSAGES"]
    assert ("Provided service advert stored" in env["DISCOVERY_EVIDENCE_MESSAGES"]) == (
        role == "target"
    )
    assert ("Peer added via service discovery" in env["DISCOVERY_EVIDENCE_MESSAGES"]) == (
        role == "probe"
    )


def launch(container, cfg, folder):
    args = [
        "docker",
        "run",
        "-d",
        "--rm",
        "--platform",
        "linux/amd64",
        "--entrypoint",
        container.command[0],
        "-v",
        f"{folder}:{DIRECTORY}",
    ]
    for env in container.env:
        args += ["-e", f'{env.name}={"127.0.0.1" if env.name=="POD_IP" else env.value}']
    command = [
        arg.replace("$(POD_IP)", "127.0.0.1")
        for arg in container.command[1:] + (container.args or [])
    ]
    return subprocess.check_output([*args, str(cfg.image), *command], text=True).strip()


def stop(containers):
    for container in reversed(containers):
        subprocess.run(["docker", "stop", "-t", "1", container], capture_output=True)


@DOCKER
@pytest.mark.parametrize("backend", ["discv5", "service"])
def test_native_binary_emits_recoverable_start_before_late_reader(backend):
    cfg = ExpConfig(image=IMAGE, num_trials=1)
    group = preserve_evidence(
        build_nodes("local", cfg, backend, "local", 1, [], role="target"), cfg, role="target"
    )
    folder = Path(tempfile.mkdtemp(prefix=f"discovery-evidence-{backend}-", dir="/private/tmp"))
    containers = []
    try:
        containers.append(launch(group.spec.template.spec.containers[0], cfg, folder))
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            path = folder / "events.jsonl"
            if path.exists() and backend_start(path.read_text(), backend):
                break
            time.sleep(0.1)
        # Start reading only after the native event was emitted.
        containers.append(launch(group.spec.template.spec.containers[1], cfg, folder))
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            logs = subprocess.check_output(
                ["docker", "logs", containers[-1]], text=True, stderr=subprocess.STDOUT
            )
            declaration = any(
                event.get("msg") == "Provided service advert stored"
                and event.get("service") == cfg.target_service_id
                for _, event in log_events(logs)
            )
            if backend_start(logs, backend) and (backend != "service" or declaration):
                break
            time.sleep(0.1)
        start = backend_start(logs, backend)
        assert start is not None
        assert start == backend_start((folder / "events.jsonl").read_text(), backend)
        if backend == "service":
            assert declaration
        assert all(line.startswith("{") for line in logs.splitlines())
        print(
            json.dumps(
                {"backend": backend, "native_start": start.isoformat(), "artifacts": str(folder)}
            )
        )
    finally:
        stop(containers)


@DOCKER
def test_trace_burst_cannot_erase_start_and_lookup_evidence():
    cfg = ExpConfig(image=IMAGE, num_trials=1)
    group = build_nodes("local", cfg, "service", "local", 1, [], role="probe")
    node = group.spec.template.spec.containers[0]
    node.command = ["/bin/sh"]
    node.args = [
        "-ec",
        """printf '%s\\n' "$EVENT_START" "$EVENT_HIT"
awk 'BEGIN { s=""; for(i=0;i<256;i++) s=s"x"; for(i=0;i<5000;i++) print "{\\"msg\\":\\"Noise\\",\\"padding\\":\\""s"\\"}"; exit }'
printf '%s\\n' "$EVENT_DONE"
sleep 3600""",
    ]
    for name, event in {
        "EVENT_START": native(msg="Kademlia discovery started"),
        "EVENT_HIT": native(
            1,
            msg="Peer added via service discovery",
            peerId="target",
            protocols=["/rare"],
            source="service lookup",
        ),
        "EVENT_DONE": native(2, msg="Service lookup complete", service="/rare", found=1),
    }.items():
        node.env.append(V1EnvVar(name=name, value=event.strip()))
    preserve_evidence(group, cfg, role="probe")
    folder = Path(tempfile.mkdtemp(prefix="discovery-evidence-burst-", dir="/private/tmp"))
    containers = []
    try:
        containers.append(launch(group.spec.template.spec.containers[0], cfg, folder))
        deadline = time.monotonic() + 30
        path = folder / "events.jsonl"
        while time.monotonic() < deadline:
            if path.exists() and "Service lookup complete" in path.read_text():
                break
            time.sleep(0.1)
        assert path.exists() and "Service lookup complete" in path.read_text()
        remaining = subprocess.check_output(
            ["docker", "logs", "--tail", "100", containers[0]], text=True
        )
        assert backend_start(remaining, "service") is None
        assert path.stat().st_size < 2000
        containers.append(launch(group.spec.template.spec.containers[1], cfg, folder))
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            logs = subprocess.check_output(["docker", "logs", containers[-1]], text=True)
            if "Service lookup complete" in logs:
                break
            time.sleep(0.1)
        assert backend_start(logs, "service") is not None
        assert [event["msg"] for _, event in log_events(logs)] == [
            "Kademlia discovery started",
            "Peer added via service discovery",
            "Service lookup complete",
        ]
        print(
            json.dumps(
                {
                    "bulk_lines": 5000,
                    "preserved_bytes": path.stat().st_size,
                    "artifacts": str(folder),
                }
            )
        )
    finally:
        stop(containers)


async def test_single_native_json_line_is_read_raw_through_the_real_sdk(tmp_path):
    from io import BytesIO
    from urllib3.response import HTTPResponse

    api = ApiClient()
    payload = native(msg="Kademlia discovery started")
    api.rest_client.pool_manager.request = Mock(
        side_effect=lambda *args, **kw: HTTPResponse(
            body=BytesIO(payload.encode()),
            status=200,
            headers={"Content-Type": "text/plain"},
            preload_content=False,
        )
    )
    client = DiscoveryClient(api, "test-ns")
    client.observe_logs("target", tmp_path / "events.log", container=CONTAINER, timestamps=False)
    try:
        logs = await client.logs("target")
        assert logs == payload
        assert backend_start(logs, "service") is not None
        assert api.rest_client.pool_manager.request.call_args.kwargs["preload_content"] is False
    finally:
        await client.close()
        api.close()
