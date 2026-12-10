"""Retain measurement events separately from high-volume native TRACE output."""

from pathlib import Path

from kubernetes.client import (
    V1Container,
    V1EmptyDirVolumeSource,
    V1EnvVar,
    V1ResourceRequirements,
    V1Volume,
    V1VolumeMount,
)

CONTAINER = "discovery-evidence"
DIRECTORY = "/discovery-evidence"
START_MESSAGES = {"Kademlia discovery started", "Starting discovery v5 search"}
TARGET_MESSAGES = START_MESSAGES | {
    "Added provided service",
    "Provided service advert stored",
    "Registering advert",
    "Advert accepted",
    "Waiting for registrar",
    "Failed to register ad",
    "Relay peer connections",
}
SEARCHER_MESSAGES = START_MESSAGES | {
    "Peer added via service discovery",
    "Service lookup complete",
    "Relay peer connections",
}


def preserve_evidence(group, config, *, role):
    """Wrap target/searcher stdout without changing the image, binary or protocol flags."""
    if role not in ("target", "probe"):
        raise ValueError("Only target and searcher groups need retained native evidence")
    spec = group.spec.template.spec
    node = spec.containers[0]
    messages = TARGET_MESSAGES if role == "target" else SEARCHER_MESSAGES
    node.args = ["discovery-node", *node.command, *node.args]
    node.command = ["/bin/sh", "-ec", Path(__file__).with_name("evidence_wrapper.sh").read_text()]
    node.env.extend(
        [
            V1EnvVar(name="DISCOVERY_EVIDENCE_DIR", value=DIRECTORY),
            V1EnvVar(name="DISCOVERY_EVIDENCE_MESSAGES", value="|".join(sorted(messages))),
        ]
    )
    mount = V1VolumeMount(name="discovery-evidence", mount_path=DIRECTORY)
    node.volume_mounts = [*(node.volume_mounts or []), mount]
    spec.volumes = [
        *(spec.volumes or []),
        V1Volume(name="discovery-evidence", empty_dir=V1EmptyDirVolumeSource(size_limit="8Mi")),
    ]
    spec.containers.append(
        V1Container(
            name=CONTAINER,
            image=str(config.image),
            image_pull_policy="IfNotPresent",
            command=[
                "/bin/sh",
                "-ec",
                'mkdir -p "$DISCOVERY_EVIDENCE_DIR"; '
                'touch "$DISCOVERY_EVIDENCE_DIR/events.jsonl"; '
                'exec tail -n +1 -F -s 0.1 "$DISCOVERY_EVIDENCE_DIR/events.jsonl"',
            ],
            env=[V1EnvVar(name="DISCOVERY_EVIDENCE_DIR", value=DIRECTORY)],
            volume_mounts=[mount],
            resources=V1ResourceRequirements(
                requests={"cpu": "5m", "memory": "16Mi"},
                limits={"cpu": "100m", "memory": "64Mi"},
            ),
        )
    )
    return group
