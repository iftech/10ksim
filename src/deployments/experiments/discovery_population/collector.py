"""Pod-local measurement and one bounded result export per observer."""

import asyncio
import base64
import copy
import io
import gzip
import json
from datetime import datetime
from pathlib import Path

from kubernetes.client import (
    ApiClient,
    V1Container,
    V1EmptyDirVolumeSource,
    V1EnvVar,
    V1EnvVarSource,
    V1ExecAction,
    V1ObjectFieldSelector,
    V1Probe,
    V1ResourceRequirements,
    V1Volume,
    V1VolumeMount,
)

from src.deployments.experiments.discovery.client import DiscoveryClient, START_MARKERS

COLLECTOR = "discovery-sampler"
DIRECTORY = "/discovery-observations"
BEGIN = "DISCOVERY_POPULATION_V1_BEGIN"
END = "DISCOVERY_POPULATION_V1_END"


def add_collector(group, config, backend):
    """Attach to residents only; the Delivery binary and all protocol flags stay intact."""
    spec = group.spec.template.spec
    node = spec.containers[0]
    scripts = Path(__file__).parent
    node.args = ["discovery-node", *node.command, *node.args]
    node.command = ["/bin/sh", "-ec", (scripts / "node_wrapper.sh").read_text()]
    node.env.extend(
        [
            V1EnvVar(name="OBS_DIR", value=DIRECTORY),
            V1EnvVar(name="OBS_MARKER", value=START_MARKERS[backend]),
        ]
    )
    node.volume_mounts = [V1VolumeMount(name="observations", mount_path=DIRECTORY)]
    spec.volumes = [
        V1Volume(name="observations", empty_dir=V1EmptyDirVolumeSource(size_limit="32Mi"))
    ]
    spec.containers.append(
        V1Container(
            name=COLLECTOR,
            image=str(config.image),
            image_pull_policy="IfNotPresent",
            command=["/bin/sh", "-ec", (scripts / "sampler.sh").read_text()],
            env=[
                V1EnvVar(
                    name="POD_NAME",
                    value_from=V1EnvVarSource(
                        field_ref=V1ObjectFieldSelector(field_path="metadata.name")
                    ),
                ),
                *[
                    V1EnvVar(name=key, value=str(value))
                    for key, value in {
                        "OBS_DIR": DIRECTORY,
                        "OBS_BACKEND": backend,
                        "OBS_URL": "http://127.0.0.1:8645",
                        "OBS_DURATION": config.duration_seconds,
                        "OBS_INTERVAL": config.poll_interval_seconds,
                        "OBS_STARTUP_TIMEOUT": config.startup_timeout,
                        "OBS_REQUEST_TIMEOUT": config.local_request_timeout_seconds,
                    }.items()
                ],
            ],
            volume_mounts=[V1VolumeMount(name="observations", mount_path=DIRECTORY)],
            # Completion signal only. The headless service publishes not-ready addresses.
            readiness_probe=V1Probe(
                _exec=V1ExecAction(command=["/bin/sh", "-ec", f"test -f {DIRECTORY}/complete"]),
                period_seconds=5,
                timeout_seconds=2,
                failure_threshold=1,
                success_threshold=1,
            ),
            resources=V1ResourceRequirements(
                requests={"cpu": "10m", "memory": "32Mi"},
                limits={"cpu": "250m", "memory": "128Mi"},
            ),
        )
    )
    return group


def pod_metadata(pod):
    statuses = pod.status.container_statuses or []
    return {
        "uid": pod.metadata.uid,
        "restarts": sum(status.restart_count or 0 for status in statuses),
        "images": {status.name: status.image_id for status in statuses},
    }


def stable_inventory(inventory):
    """ENR updates are normal; keep identity/address/UID/image/restart checks strict."""
    if inventory is None:
        return None
    return {
        pod: {key: value for key, value in node.items() if key != "enr"}
        for pod, node in inventory.items()
    }


def decode_result(logs, pod, backend):
    """Bound both compressed and inflated input; never trust partial log exports."""
    if len(logs) > 1_500_000 or logs.count(BEGIN) != 1 or logs.count(END) != 1:
        raise ValueError("Missing, duplicate or oversized sampler export")
    encoded = logs.split(BEGIN, 1)[1].split(END, 1)[0]
    compressed = base64.b64decode("".join(encoded.split()), validate=True)
    if len(compressed) > 1_048_576:
        raise ValueError("Compressed sampler export exceeds limit")
    with gzip.GzipFile(fileobj=io.BytesIO(compressed)) as source:
        payload = source.read(32 * 1024 * 1024 + 1)
    if len(payload) > 32 * 1024 * 1024:
        raise ValueError("Inflated sampler export exceeds limit")
    result = json.loads(payload)
    if result.get("error"):
        raise ValueError(result["error"])
    if result.get("version") != 1 or result.get("pod") != pod or result.get("backend") != backend:
        raise ValueError("Sampler identity or format mismatch")
    marker = json.loads(result["marker"])
    start = datetime.fromisoformat(result["backend_started_at"])
    if (
        marker.get("msg") != START_MARKERS[backend]
        or marker.get("ts") != result["backend_started_at"]
    ):
        raise ValueError("Sampler start does not match native discovery marker")
    if start.tzinfo is None:
        raise ValueError("Native start has no timezone")
    previous = -1
    for row in result["samples"]:
        if row["pod"] != pod or row["backend"] != backend:
            raise ValueError("Cross-node sampler data")
        begin, end = row["request_started_seconds"], row["elapsed_seconds"]
        if not 0 <= begin <= end or end < previous:
            raise ValueError("Invalid local observation timing")
        previous = end
    return result


class PopulationClient(DiscoveryClient):
    """Separate transport with explicit retries; never alter other experiment clients."""

    def __init__(self, api_client, namespace):
        configuration = copy.deepcopy(api_client.configuration)
        configuration.retries = 0
        configuration.connection_pool_maxsize = 32
        self.transport = ApiClient(configuration=configuration)
        self.transport.default_headers.update(api_client.default_headers)
        self.transport.cookie = api_client.cookie
        super().__init__(self.transport, namespace)

    async def pods(self, app):
        def list_all():
            pods, cursor = [], None
            while True:
                page = self.api.list_namespaced_pod(
                    self.namespace,
                    label_selector=f"app={app}",
                    limit=500,
                    _continue=cursor,
                    _request_timeout=(5, 15),
                )
                pods.extend(page.items)
                cursor = page.metadata._continue
                if not cursor:
                    return pods

        return await asyncio.to_thread(list_all)

    async def result(self, pod):
        # Same Accept fix as native logs: errors can be negotiated as Kubernetes JSON.
        return await asyncio.to_thread(
            self.transport.call_api,
            "/api/v1/namespaces/{namespace}/pods/{name}/log",
            "GET",
            path_params={"namespace": self.namespace, "name": pod},
            query_params=[("container", COLLECTOR), ("timestamps", False)],
            header_params={"Accept": "*/*"},
            response_type="str",
            auth_settings=["BearerToken"],
            _return_http_data_only=True,
            _request_timeout=(5, 15),
        )

    async def close(self):
        await super().close()
        self.transport.close()
