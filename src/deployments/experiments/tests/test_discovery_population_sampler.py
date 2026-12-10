"""Opt-in Docker checks for the actual shell sampler and native startup wrapper."""

import json, os, subprocess, tempfile, threading, time
import pytest
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from src.deployments.experiments.discovery_population.collector import decode_result

pytestmark = pytest.mark.skipif(
    os.environ.get("DISCOVERY_DOCKER_TESTS") != "1",
    reason="Requires local Delivery image and Docker",
)


def test_local_sampler_preserves_errors_and_peer_changes():
    info = {"listenAddresses": ["/ip4/127.0.0.1/tcp/60000/p2p/observer"], "enrUri": "enr:test"}
    count = 0

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            nonlocal count
            code = 200
            if self.path == "/debug/v1/info":
                data = info
            else:
                count += 1
                if count == 1:
                    code, data = 503, {"error": "temporary failure"}
                elif count == 2:
                    time.sleep(0.5)
                    data = []
                elif count == 3:
                    data = [
                        {
                            "multiaddr": "/ip4/10.0.0.1/tcp/1/p2p/b",
                            "origin": "UnknownOrigin",
                            "connected": "NotConnected",
                        }
                    ]
                elif count == 4:
                    data = [
                        {
                            "multiaddr": "/ip4/10.0.0.1/tcp/1/p2p/b",
                            "origin": "UnknownOrigin",
                            "connected": "NotConnected",
                        },
                        {
                            "multiaddr": "/ip4/10.0.0.2/tcp/1/p2p/b",
                            "origin": "Kademlia",
                            "connected": "Connected",
                        },
                    ]
                elif count == 6:
                    data = [
                        {"multiaddr": "bad-address", "origin": "Kademlia", "connected": "Connected"}
                    ]
                else:
                    data = [
                        {
                            "multiaddr": "/ip4/10.0.0.3/tcp/1/p2p/c",
                            "origin": "Kademlia",
                            "connected": "Connected",
                        }
                    ]
            payload = json.dumps(data).encode()
            self.send_response(code)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            try:
                self.wfile.write(payload)
            except BrokenPipeError:
                pass

    server = ThreadingHTTPServer(("0.0.0.0", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    folder = Path(tempfile.mkdtemp(prefix="discovery-local-smoke-", dir="/private/tmp"))
    (folder / "start.json").write_text(
        json.dumps(
            {"msg": "Kademlia discovery started", "ts": datetime.now(timezone.utc).isoformat()}
        )
    )
    script = Path("src/deployments/experiments/discovery_population/sampler.sh").read_text()
    args = [
        "docker",
        "run",
        "-d",
        "--rm",
        "--platform",
        "linux/amd64",
        "--entrypoint",
        "/bin/sh",
        "-v",
        f"{folder}:/obs",
    ]
    for k, v in dict(
        OBS_DIR="/obs",
        POD_NAME="observer",
        OBS_BACKEND="service",
        OBS_STARTUP_TIMEOUT=5,
        OBS_DURATION=8,
        OBS_INTERVAL=0.3,
        OBS_REQUEST_TIMEOUT=0.2,
        OBS_URL=f"http://host.docker.internal:{server.server_port}",
    ).items():
        args += ["-e", f"{k}={v}"]
    args += ["albertodst/logos-delivery:v0.41.0-discovery-zero-params", "-ec", script]
    container = subprocess.check_output(args, text=True).strip()
    try:
        deadline = time.monotonic() + 30
        while not (folder / "complete").exists() and time.monotonic() < deadline:
            time.sleep(0.1)
        logs = subprocess.check_output(
            ["docker", "logs", container], text=True, stderr=subprocess.STDOUT
        )
        (folder / "docker.log").write_text(logs)
        result = decode_result(logs, "observer", "service")
        rows = result["samples"]
        errors = [row for row in rows if "error" in row]
        assert len(errors) == 3, [(r.get("error"), r.get("added")) for r in rows]
        assert "503" in errors[0]["error"] and "timed out" in errors[1]["error"]
        assert "Invalid local peer response" in errors[2]["error"]
        assert any(
            r.get("updated", {}).get("b")
            == {"origins": ["Kademlia", "UnknownOrigin"], "connected": True}
            for r in rows
        )
        assert any("b" in r.get("removed", []) for r in rows)
        assert result["initial"] == result["final"] == info
        assert len(rows) == count, (len(rows), count)
        print(
            json.dumps(
                {
                    "artifact_folder": str(folder),
                    "samples": len(rows),
                    "error_gaps": len(errors),
                    "max_elapsed": max(r["elapsed_seconds"] for r in rows),
                    "hidden_http_retries": 0,
                }
            )
        )
    finally:
        subprocess.run(["docker", "stop", "-t", "1", container], capture_output=True)
        server.shutdown()


@pytest.mark.parametrize("backend", ["discv5", "service"])
def test_native_binary_start_is_captured_before_rest_sampling(backend):
    from src.deployments.experiments.discovery.builders import build_nodes
    from src.deployments.experiments.discovery_population.collector import add_collector
    from src.deployments.experiments.discovery_population.config import ExpConfig

    cfg = ExpConfig(
        image={"repo": "albertodst/logos-delivery", "tag": "v0.41.0-discovery-zero-params"},
        duration_seconds=6,
        poll_interval_seconds=0.5,
    )
    group = add_collector(build_nodes("local", cfg, backend, "local", 1, []), cfg, backend)
    folder = Path(tempfile.mkdtemp(prefix=f"discovery-native-{backend}-", dir="/private/tmp"))
    containers = []
    try:
        for container in group.spec.template.spec.containers:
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
                f"{folder}:/discovery-observations",
            ]
            if containers:
                args += ["--network", f"container:{containers[0]}"]
            for env in container.env:
                value = "observer" if env.name == "POD_NAME" else env.value
                if env.name == "POD_IP":
                    value = "127.0.0.1"
                args += ["-e", f"{env.name}={value}"]
            command = container.command[1:] + (container.args or [])
            command = [arg.replace("$(POD_IP)", "127.0.0.1") for arg in command]
            args += [str(cfg.image), *command]
            containers.append(subprocess.check_output(args, text=True).strip())
        deadline = time.monotonic() + 25
        while not (folder / "complete").exists() and time.monotonic() < deadline:
            time.sleep(0.1)
        logs = subprocess.check_output(
            ["docker", "logs", containers[-1]], text=True, stderr=subprocess.STDOUT
        )
        (folder / "sampler.log").write_text(logs)
        node_logs = subprocess.check_output(
            ["docker", "logs", containers[0]], text=True, stderr=subprocess.STDOUT
        )
        (folder / "node.log").write_text(node_logs)
        result = decode_result(logs, "observer", backend)
        assert result["initial"]["listenAddresses"] == result["final"]["listenAddresses"]
        assert result["samples"] and all("error" not in row for row in result["samples"])
        assert len(result["samples"]) <= 13  # Six seconds with a half-second interval.
        starts = [row["request_started_seconds"] for row in result["samples"]]
        assert all(b - a >= .35 for a, b in zip(starts, starts[1:]))
        assert result["marker"].strip() in node_logs
        assert result["backend_started_at"]
        print(
            json.dumps(
                {"backend": backend, "samples": len(result["samples"]), "artifacts": str(folder)}
            )
        )
    finally:
        for container in reversed(containers):
            subprocess.run(["docker", "stop", "-t", "1", container], capture_output=True)
