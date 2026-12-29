"""Attach a local peer sampler to each resident of a discovery network."""

from pathlib import Path

from kubernetes.client import (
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

from src.deployments.waku.builders.discovery import REST_PORT
from src.deployments.waku.discovery.client import START_MARKERS

COLLECTOR = "discovery-sampler"
DIRECTORY = "/discovery-observations"

SCRIPTS = Path(__file__).resolve().parents[1] / "discovery" / "scripts"


def add_collector(group, config, backend):
    """Attach to residents only; the Delivery binary and all protocol flags stay intact."""
    spec = group.spec.template.spec
    node = spec.containers[0]
    node.args = ["discovery-node", *node.command, *node.args]
    node.command = ["/bin/sh", "-ec", (SCRIPTS / "node_wrapper.sh").read_text()]
    node.env.extend(
        [
            V1EnvVar(name="OBS_DIR", value=DIRECTORY),
            V1EnvVar(name="OBS_MARKER", value=START_MARKERS[backend]),
        ]
    )
    mount = V1VolumeMount(name="observations", mount_path=DIRECTORY)
    node.volume_mounts = [*(node.volume_mounts or []), mount]
    spec.volumes = [
        *(spec.volumes or []),
        V1Volume(name="observations", empty_dir=V1EmptyDirVolumeSource(size_limit="32Mi")),
    ]
    spec.containers.append(_sampler(config, backend, mount))
    return group


def _sampler(config, backend, mount):
    return V1Container(
        name=COLLECTOR,
        image=str(config.image),
        image_pull_policy="IfNotPresent",
        command=["/bin/sh", "-ec", (SCRIPTS / "sampler.sh").read_text()],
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
                    "OBS_URL": f"http://127.0.0.1:{REST_PORT}",
                    "OBS_DURATION": config.duration_seconds,
                    "OBS_INTERVAL": config.poll_interval_seconds,
                    "OBS_STARTUP_TIMEOUT": config.startup_timeout,
                    "OBS_REQUEST_TIMEOUT": config.local_request_timeout_seconds,
                }.items()
            ],
        ],
        volume_mounts=[mount],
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
