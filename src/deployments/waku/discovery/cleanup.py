"""Recover interrupted runs, including pods whose StatefulSet has disappeared."""

import logging
import time

from kubernetes.client import ApiException, AppsV1Api, CoreV1Api, V1DeleteOptions, V1Preconditions

from src.deployments.waku.builders.discovery import DiscoveryBuilder

from .config import BACKENDS

logger = logging.getLogger(__name__)
REQUEST_TIMEOUT = (5, 15)


def _resources(namespace, builder, core, apps):
    def owned(obj):
        return (obj.metadata.labels or {}).get("app") == builder.app

    params = {"namespace": namespace, "_request_timeout": REQUEST_TIMEOUT}
    scoped = {**params, "label_selector": f"app={builder.app}"}
    controllers = apps.list_namespaced_stateful_set(**scoped).items
    pods = core.list_namespaced_pod(**scoped).items
    # Older Services lacked metadata labels. Require both the exact name and selector.
    names = {builder.name(backend, "nodes") for backend in BACKENDS}
    services = [
        obj
        for obj in core.list_namespaced_service(**params).items
        if owned(obj)
        or (
            not (obj.metadata.labels or {}).get("app")
            and obj.metadata.name in names
            and (obj.spec.selector or {}).get("app") == builder.app
        )
    ]
    return [obj for obj in controllers if owned(obj)], [obj for obj in pods if owned(obj)], services


def _remove(namespace, obj, delete, requested, *, foreground=False):
    # Core cleanup works by name. Recovery needs a UID precondition in case a name is reused.
    meta = obj.metadata
    if meta.uid in requested or meta.deletion_timestamp:
        return
    options = V1DeleteOptions(preconditions=V1Preconditions(uid=meta.uid))
    if foreground:
        options.propagation_policy = "Foreground"
    try:
        logger.info("Deleting discovery resource %s in %s", meta.name, namespace)
        delete(name=meta.name, namespace=namespace, body=options, _request_timeout=REQUEST_TIMEOUT)
        requested.add(meta.uid)
    except ApiException as error:
        if error.status not in (404, 409):
            raise


def cleanup_discovery(
    namespace: str, api_client, builder: DiscoveryBuilder, *, timeout=600, polling_interval=2
):
    """Wait for foreground deletion, explicitly removing only orphaned pods."""
    core, apps = CoreV1Api(api_client), AppsV1Api(api_client)
    requested = set()
    deadline = time.monotonic() + timeout
    while True:
        controllers, pods, services = _resources(namespace, builder, core, apps)
        if not (controllers or pods or services):
            return
        if time.monotonic() >= deadline:
            names = [obj.metadata.name for obj in controllers + pods + services]
            raise TimeoutError(f"Discovery cleanup timed out in {namespace}: {names}")
        for obj in controllers:
            _remove(namespace, obj, apps.delete_namespaced_stateful_set, requested, foreground=True)
        controller_uids = {obj.metadata.uid for obj in controllers}
        for pod in pods:
            owners = pod.metadata.owner_references or []
            if not any(o.kind == "StatefulSet" and o.uid in controller_uids for o in owners):
                _remove(namespace, pod, core.delete_namespaced_pod, requested)
        for obj in services:
            _remove(namespace, obj, core.delete_namespaced_service, requested)
        time.sleep(min(polling_interval, max(0, deadline - time.monotonic())))
