"""Start isolated networks and seed participants from their own bootstrap nodes."""

import asyncio

from src.deployments.core.k8s_namespace import ensure_namespace
from src.deployments.waku.builders.discovery import DiscoveryBuilder

from .cleanup import cleanup_discovery
from .config import BACKENDS, Backend


def discovery_entry(backend: Backend, node: dict) -> str:
    entry = node.get("enr" if backend == "discv5" else "multiaddr")
    if not entry:
        raise ValueError(f"Missing {backend} discovery address for a resident entry point")
    return entry


async def prepare_namespace(exp, builder: DiscoveryBuilder):
    if exp.dry_run:
        return
    created = await asyncio.to_thread(ensure_namespace, exp.namespace, exp.api_client)
    exp.log_event({"event": "namespace_ready", "namespace": exp.namespace, "created": created})
    await asyncio.to_thread(
        cleanup_discovery,
        exp.namespace,
        exp.api_client,
        builder,
        timeout=exp.config.startup_timeout,
    )
    exp._stack.callback(cleanup_discovery, exp.namespace, exp.api_client, builder)


async def deploy_bootstraps(exp, builder: DiscoveryBuilder):
    await exp.deploy([builder.service(exp.namespace, backend) for backend in BACKENDS])
    groups = {
        backend: builder.nodes(
            exp.namespace, exp.config, backend, "bootstrap", exp.config.num_bootstrap_nodes, []
        )
        for backend in BACKENDS
    }
    await exp.deploy(list(groups.values()), timeout=exp.config.startup_timeout)
    return groups


def pod_names(group) -> list[str]:
    return [f"{group.metadata.name}-{i}" for i in range(group.spec.replicas)]
