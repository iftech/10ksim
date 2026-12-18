"""Prepare a namespace without taking ownership of its contents or its cleanup."""

import logging

from kubernetes.client import ApiException, CoreV1Api, V1Namespace, V1ObjectMeta

logger = logging.getLogger(__name__)
REQUEST_TIMEOUT = (5, 30)


def ensure_namespace(namespace: str, api_client) -> bool:
    """Create a missing namespace. Return whether this call created it.

    Only 404 means missing; authorization and server failures must stop setup.
    The namespace itself is retained after the experiment cleans up its resources.
    """
    if not namespace:
        raise ValueError("An experiment namespace is required")
    api = CoreV1Api(api_client)
    try:
        existing = api.read_namespace(name=namespace, _request_timeout=REQUEST_TIMEOUT)
    except ApiException as error:
        if error.status != 404:
            raise
        try:
            api.create_namespace(
                body=V1Namespace(
                    api_version="v1", kind="Namespace", metadata=V1ObjectMeta(name=namespace)
                ),
                _request_timeout=REQUEST_TIMEOUT,
            )
            logger.info("Created namespace `%s`", namespace)
            return True
        except ApiException as error:
            if error.status != 409:
                raise
            # Another runner may have created it between our read and create.
            existing = api.read_namespace(name=namespace, _request_timeout=REQUEST_TIMEOUT)
    if getattr(getattr(existing, "status", None), "phase", None) == "Terminating":
        raise RuntimeError(f"Namespace `{namespace}` is terminating; wait for deletion to finish")
    logger.info("Using existing namespace `%s`", namespace)
    return False
