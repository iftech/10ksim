"""Recover an interrupted discovery run without clearing unrelated namespace resources."""

import logging
import time

from kubernetes.client import ApiException, AppsV1Api, CoreV1Api, V1DeleteOptions, V1Preconditions

from .builders import APP, group_name
from .config import BACKENDS

logger = logging.getLogger(__name__)
SELECTOR = f"app={APP}"
REQUEST_TIMEOUT = (5, 15)


def cleanup_discovery(
    namespace: str,
    api_client,
    *,
    timeout: int = 600,
    polling_interval: float = 2,
    app: str = APP,
    prefix: str = "discovery",
):
    """Delete this experiment's StatefulSets, leftover pods, and Services; wait for all.

    Controllers are deleted in the foreground. Pods left behind by a missing controller
    are deleted explicitly. Normal pod grace periods and resource finalizers are honored.
    """
    core, apps = CoreV1Api(api_client), AppsV1Api(api_client)
    services = {group_name(backend, "nodes", prefix=prefix) for backend in BACKENDS}
    selector = f"app={app}"
    requested = set()
    deadline = time.monotonic() + timeout

    def owns(obj):
        return (obj.metadata.labels or {}).get("app") == app

    def remove(kind, obj, method, *, foreground=False):
        key = kind, obj.metadata.uid
        if key in requested or obj.metadata.deletion_timestamp:
            return
        options = V1DeleteOptions(preconditions=V1Preconditions(uid=obj.metadata.uid))
        if foreground:
            options.propagation_policy = "Foreground"
        try:
            logger.info("Deleting discovery %s `%s` in `%s`", kind, obj.metadata.name, namespace)
            method(
                name=obj.metadata.name,
                namespace=namespace,
                body=options,
                _request_timeout=REQUEST_TIMEOUT,
            )
            requested.add(key)
        except ApiException as error:
            if error.status not in (404, 409):
                raise

    while True:
        controllers = [
            obj
            for obj in apps.list_namespaced_stateful_set(
                namespace=namespace, label_selector=selector, _request_timeout=REQUEST_TIMEOUT
            ).items
            if owns(obj)
        ]
        pods = [
            obj
            for obj in core.list_namespaced_pod(
                namespace=namespace, label_selector=selector, _request_timeout=REQUEST_TIMEOUT
            ).items
            if owns(obj)
        ]
        # Earlier manifests had no Service metadata labels. Recognize those only
        # by the experiment's exact Service names AND its app selector.
        owned_services = [
            obj
            for obj in core.list_namespaced_service(
                namespace=namespace, _request_timeout=REQUEST_TIMEOUT
            ).items
            if owns(obj)
            or (obj.metadata.name in services and (obj.spec.selector or {}).get("app") == app)
        ]
        if not controllers and not pods and not owned_services:
            logger.info("Discovery resources in `%s` are clean", namespace)
            return
        if time.monotonic() >= deadline:
            remaining = {
                "StatefulSet": [obj.metadata.name for obj in controllers],
                "Pod": [obj.metadata.name for obj in pods],
                "Service": [obj.metadata.name for obj in owned_services],
            }
            raise TimeoutError(f"Discovery cleanup timed out in `{namespace}`: {remaining}")
        for obj in controllers:
            remove("StatefulSet", obj, apps.delete_namespaced_stateful_set, foreground=True)
        controller_uids = {obj.metadata.uid for obj in controllers}
        for obj in pods:
            if not any(
                owner.kind == "StatefulSet" and owner.uid in controller_uids
                for owner in (obj.metadata.owner_references or [])
            ):
                remove("Pod", obj, core.delete_namespaced_pod)
        for obj in owned_services:
            remove("Service", obj, core.delete_namespaced_service)
        time.sleep(min(polling_interval, max(0, deadline - time.monotonic())))
