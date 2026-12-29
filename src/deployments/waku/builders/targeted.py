"""Retain measurement events separately from high-volume native TRACE output."""

from kubernetes.client import (
    V1Container,
    V1EnvVar,
    V1ResourceRequirements,
)

from src.deployments.waku.builders.discovery import DiscoveryBuilder, wrap_node
from src.deployments.waku.discovery.client import START_MARKERS
from src.deployments.waku.discovery.registration import SERVICE_DECLARATION_MESSAGES

NETWORK = DiscoveryBuilder(app="delivery-discovery", prefix="discovery")
CONTAINER = "discovery-evidence"
DIRECTORY = "/discovery-evidence"
START_MESSAGES = set(START_MARKERS.values())
TARGET_MESSAGES = START_MESSAGES | {
    *SERVICE_DECLARATION_MESSAGES,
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


def participant(namespace, config, backend, entries, trial=None):
    """Only the persistent target advertises the service requested by the searcher."""
    target = trial is None
    group = NETWORK.nodes(
        namespace,
        config,
        backend,
        "target" if target else f"probe-{trial}",
        1,
        entries,
        advertise=config.target_service_id if target else "",
        search=config.generic_service_id if target else config.target_service_id,
        log_level="TRACE" if target else "DEBUG",
    )
    return preserve_evidence(group, config, TARGET_MESSAGES if target else SEARCHER_MESSAGES)


def preserve_evidence(group, config, messages):
    """Preserve native event times when verbose Delivery logs rotate."""
    mount = wrap_node(
        group,
        "evidence_wrapper.sh",
        {
            "DISCOVERY_EVIDENCE_DIR": DIRECTORY,
            "DISCOVERY_EVIDENCE_MESSAGES": "|".join(sorted(messages)),
        },
        CONTAINER,
        DIRECTORY,
        "8Mi",
    )
    group.spec.template.spec.containers.append(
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
