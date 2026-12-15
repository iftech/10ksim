"""Delivery nodes on separate discv5 and service discovery networks."""

from dataclasses import dataclass
from pathlib import Path

from kubernetes.client import (
    V1ContainerPort,
    V1EmptyDirVolumeSource,
    V1EnvVar,
    V1EnvVarSource,
    V1HTTPGetAction,
    V1ObjectFieldSelector,
    V1Probe,
    V1ResourceRequirements,
    V1Service,
    V1ServicePort,
    V1StatefulSet,
    V1Volume,
    V1VolumeMount,
)

from src.deployments.core.builders import StatefulSetBuilder
from src.deployments.core.configs.command import Command, CommandConfig
from src.deployments.core.configs.container import ContainerConfig
from src.deployments.core.configs.pod import PodSpecConfig, PodTemplateSpecConfig
from src.deployments.core.configs.service import ServiceConfig, ServiceSpecConfig, build_service
from src.deployments.core.configs.statefulset import (
    StatefulSetConfig,
    StatefulSetSpecConfig,
)
from src.deployments.waku.builders.helpers import WAKU_CONTAINER_NAME
from src.deployments.waku.discovery.config import BACKENDS, Backend, NodeConfig

REST_PORT = 8645
P2P_PORT = 60000
DISCV5_PORT = 9000
METRICS_PORT = 8008


def node_args(
    config: NodeConfig,
    backend: Backend,
    bootstrap_entries: list[str],
    *,
    bootstrap: bool = False,
    log_level: str = "DEBUG",
) -> list[str]:
    if backend not in BACKENDS:
        raise ValueError(f"Unknown discovery backend: {backend}")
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
        "listen-address": "0.0.0.0",
        "tcp-port": str(P2P_PORT),
        "nat": "extip:$(POD_IP)",
        "max-connections": str(
            config.bootstrap_max_connections if bootstrap else config.max_connections
        ),
        # Delivery's peer-manager constructor uses its default 50:50 allocation.
        "relay-service-ratio": "50:50",
        "rest": "true",
        "rest-admin": "true",
        "rest-address": "0.0.0.0",
        "rest-port": str(REST_PORT),
        "metrics-server": "true",
        "metrics-server-address": "0.0.0.0",
        "metrics-server-port": str(METRICS_PORT),
        # The discv5 search-start marker is DEBUG; both arms use identical logging.
        "log-level": log_level,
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


def _container(config: NodeConfig, args: list[str], advertise: str, search: str) -> ContainerConfig:
    return ContainerConfig(
        name=WAKU_CONTAINER_NAME,
        image=config.image,
        image_pull_policy="IfNotPresent",
        command_config=CommandConfig(
            single_k8s_command=True, commands=[Command(command=config.binary, args=args)]
        ),
        env=[
            V1EnvVar(
                name="POD_IP",
                value_from=V1EnvVarSource(
                    field_ref=V1ObjectFieldSelector(field_path="status.podIP")
                ),
            ),
            V1EnvVar(name="LOGOS_DISCOVERY_ADVERTISE_SERVICE", value=advertise),
            V1EnvVar(name="LOGOS_DISCOVERY_SEARCH_SERVICE", value=search),
        ],
        ports=[
            V1ContainerPort(name="rest", container_port=REST_PORT),
            V1ContainerPort(name="metrics", container_port=METRICS_PORT),
            V1ContainerPort(name="p2p", container_port=P2P_PORT),
            V1ContainerPort(name="discv5", container_port=DISCV5_PORT, protocol="UDP"),
        ],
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


@dataclass(frozen=True)
class DiscoveryBuilder:
    """Keep names, selectors and cleanup ownership consistent across both backends."""

    app: str
    prefix: str

    def name(self, backend: Backend, role: str) -> str:
        return f"{self.prefix}-{backend}-{role}"

    def labels(self, backend: Backend) -> dict[str, str]:
        return {"app": self.app, "discovery-backend": backend}

    def service(self, namespace: str, backend: Backend) -> V1Service:
        return build_service(
            ServiceConfig(
                name=self.name(backend, "nodes"),
                namespace=namespace,
                labels=self.labels(backend),
                service_spec=ServiceSpecConfig(
                    cluster_ip="None",
                    publish_not_ready_addresses=True,
                    selector=self.labels(backend),
                    ports=[V1ServicePort(name="rest", port=REST_PORT, target_port="rest")],
                ),
            )
        )

    def nodes(
        self,
        namespace: str,
        config: NodeConfig,
        backend: Backend,
        role: str,
        replicas: int,
        entries: list[str],
        *,
        advertise: str | None = None,
        search: str | None = None,
        log_level: str = "DEBUG",
    ) -> V1StatefulSet:
        name = self.name(backend, role)
        args = node_args(
            config, backend, entries, bootstrap=role == "bootstrap", log_level=log_level
        )
        # Empty advertisement makes a searcher a consumer only.
        container = _container(
            config,
            args,
            config.generic_service_id if advertise is None else advertise,
            search or config.generic_service_id,
        )
        pod = PodSpecConfig(container_configs=[container], termination_grace_period_seconds=10)
        spec = StatefulSetSpecConfig(
            service_name=self.name(backend, "nodes"),
            replicas=replicas,
            pod_template_spec_config=PodTemplateSpecConfig(pod_spec_config=pod),
        )
        builder = StatefulSetBuilder(
            config=StatefulSetConfig(
                name=name,
                namespace=namespace,
                pod_management_policy="Parallel",
                stateful_set_spec=spec,
            )
        )
        for key, value in self.labels(backend).items():
            builder.with_label(key, value)
        return builder.with_label("group", name).build()


SCRIPTS = Path(__file__).resolve().parents[1] / "discovery" / "scripts"


def wrap_node(group, script, env, volume, directory, size):
    """Run a local script with the original Delivery command and a shared emptyDir."""
    spec = group.spec.template.spec
    node = spec.containers[0]
    node.args = ["discovery-node", *node.command, *node.args]
    node.command = ["/bin/sh", "-ec", (SCRIPTS / script).read_text()]
    node.env.extend(V1EnvVar(name=k, value=v) for k, v in env.items())
    mount = V1VolumeMount(name=volume, mount_path=directory)
    node.volume_mounts = [*(node.volume_mounts or []), mount]
    spec.volumes = [
        *(spec.volumes or []),
        V1Volume(name=volume, empty_dir=V1EmptyDirVolumeSource(size_limit=size)),
    ]
    return mount
