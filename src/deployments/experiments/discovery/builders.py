"""An isolated kernel network, with only the selected discovery backend enabled."""

from typing import Literal

from kubernetes.client import (
    V1Container,
    V1ContainerPort,
    V1EnvVar,
    V1EnvVarSource,
    V1HTTPGetAction,
    V1LabelSelector,
    V1ObjectFieldSelector,
    V1ObjectMeta,
    V1PodSpec,
    V1PodTemplateSpec,
    V1Probe,
    V1ResourceRequirements,
    V1Service,
    V1ServicePort,
    V1ServiceSpec,
    V1StatefulSet,
    V1StatefulSetSpec,
)

from .config import Backend, NodeConfig

APP = "delivery-discovery"
REST_PORT = 8645
P2P_PORT = 60000
DISCV5_PORT = 9000


def group_name(backend: Backend, role: str, *, prefix: str = "discovery") -> str:
    return f"{prefix}-{backend}-{role}"


def build_service(
    namespace: str, backend: Backend, *, app: str = APP, prefix: str = "discovery"
) -> V1Service:
    return V1Service(
        api_version="v1",
        kind="Service",
        metadata=V1ObjectMeta(
            name=group_name(backend, "nodes", prefix=prefix),
            namespace=namespace,
            labels={"app": app, "discovery-backend": backend},
        ),
        spec=V1ServiceSpec(
            cluster_ip="None",
            publish_not_ready_addresses=True,
            selector={"app": app, "discovery-backend": backend},
            ports=[V1ServicePort(name="rest", port=REST_PORT, target_port="rest")],
        ),
    )


def node_args(
    config: NodeConfig, backend: Backend, bootstrap_entries: list[str], *, role: str = "ordinary"
) -> list[str]:
    service = backend == "service"
    flags = {
        "entry-layer": "kernel",
        # Cluster 0 avoids public-network presets; all participants serve shard 0.
        "cluster-id": "0",
        "num-shards-in-network": "1",
        "shard": "0",
        "relay": "true",
        "lightpush": "false",
        "store": "false",
        "filter": "false",
        "rln-relay": "false",
        "mix": "false",
        "peer-exchange": "false",
        "rendezvous": "false",
        "relay-peer-exchange": "false",
        "plugin-kad-discovery": "false",
        "enable-kad-discovery": str(service).lower(),
        "discv5-discovery": str(not service).lower(),
        "quic-support": "false",
        "listen-address": "0.0.0.0",
        "tcp-port": str(P2P_PORT),
        "nat": "extip:$(POD_IP)",
        "max-connections": str(
            config.bootstrap_max_connections if role == "bootstrap" else config.max_connections
        ),
        # Delivery's peer-manager constructor uses its default 50:50 allocation.
        # Keep the CLI and recorded expectation consistent with the original code.
        "relay-service-ratio": "50:50",
        "rest": "true",
        "rest-admin": "true",
        "rest-address": "0.0.0.0",
        "rest-port": str(REST_PORT),
        "metrics-server": "true",
        "metrics-server-address": "0.0.0.0",
        "metrics-server-port": "8008",
        # The discv5 search-start marker is DEBUG; both arms use identical logging.
        # Native remote-registration confirmations are TRACE. Searcher timing
        # still uses the same DEBUG logging in both arms.
        "log-level": "TRACE" if role == "target" else "DEBUG",
        "log-format": "JSON",
    }
    if service:
        flags.update(
            {
                "kad-service-lookup-interval": str(config.kad_service_lookup_interval),
                "kad-random-lookup-interval": str(config.kad_random_lookup_interval),
            }
        )
        bootstrap_flag = "kad-bootstrap-node"
    else:
        flags["discv5-udp-port"] = str(DISCV5_PORT)
        flags["discv5-enr-auto-update"] = "false"
        # Unlike --entry-node, this seeds only discovery, without static libp2p dials.
        bootstrap_flag = "discv5-bootstrap-node"
    return [f"--{key}={value}" for key, value in flags.items()] + [
        f"--{bootstrap_flag}={entry}" for entry in bootstrap_entries
    ]


def build_nodes(
    namespace: str,
    config: NodeConfig,
    backend: Backend,
    name: str,
    replicas: int,
    bootstrap_entries: list[str],
    *,
    role: Literal["ordinary", "bootstrap", "target", "probe"] = "ordinary",
    app: str = APP,
    prefix: str = "discovery",
) -> V1StatefulSet:
    labels = {"app": app, "discovery-backend": backend, "group": name}
    target_service = getattr(config, "target_service_id", None)
    if role in ("target", "probe") and target_service is None:
        raise ValueError("Target and probe roles require a configured target_service_id")
    container = V1Container(
        name="waku",
        image=str(config.image),
        image_pull_policy="IfNotPresent",
        command=[config.binary],
        args=node_args(config, backend, bootstrap_entries, role=role),
        env=[
            V1EnvVar(
                name="POD_IP",
                value_from=V1EnvVarSource(
                    field_ref=V1ObjectFieldSelector(field_path="status.podIP")
                ),
            ),
            V1EnvVar(
                name="LOGOS_DISCOVERY_ADVERTISE_SERVICE",
                value=(
                    ""
                    if role == "probe"
                    else target_service if role == "target" else config.generic_service_id
                ),
            ),
            V1EnvVar(
                name="LOGOS_DISCOVERY_SEARCH_SERVICE",
                value=target_service if role == "probe" else config.generic_service_id,
            ),
        ],
        ports=[
            V1ContainerPort(name="rest", container_port=REST_PORT),
            V1ContainerPort(name="metrics", container_port=8008),
            V1ContainerPort(name="p2p", container_port=P2P_PORT),
            V1ContainerPort(name="discv5", container_port=DISCV5_PORT, protocol="UDP"),
        ],
        # Background stabilization uses a timed warmup after REST readiness.
        # Searchers are observed from discovery start, before readiness.
        readiness_probe=V1Probe(
            http_get=V1HTTPGetAction(path="/debug/v1/info", port="rest"),
            period_seconds=2,
            timeout_seconds=2,
        ),
        resources=V1ResourceRequirements(
            requests={"cpu": config.cpu_request, "memory": config.memory_request},
            limits={"cpu": config.cpu_limit, "memory": config.memory_limit},
        ),
    )
    return V1StatefulSet(
        api_version="apps/v1",
        kind="StatefulSet",
        metadata=V1ObjectMeta(name=name, namespace=namespace, labels=labels),
        spec=V1StatefulSetSpec(
            service_name=group_name(backend, "nodes", prefix=prefix),
            replicas=replicas,
            pod_management_policy="Parallel",
            selector=V1LabelSelector(match_labels=labels),
            template=V1PodTemplateSpec(
                metadata=V1ObjectMeta(labels=labels),
                spec=V1PodSpec(
                    containers=[container],
                    termination_grace_period_seconds=10,
                ),
            ),
        ),
    )
