"""Read Delivery node identities through the Kubernetes pod proxy."""

import asyncio
import json
from copy import deepcopy

from kubernetes.client import ApiClient, CoreV1Api

from src.deployments.utils.async_utils import gather_cancel_on_error
from src.deployments.waku.builders.discovery import METRICS_PORT, REST_PORT

START_MARKERS = {
    "discv5": "Starting discovery v5 search",
    "service": "Kademlia discovery started",
}


def peer_id(multiaddr: str) -> str:
    """Reject missing or abbreviated IDs so two different peers cannot match."""
    address, separator, identity = multiaddr.rpartition("/p2p/")
    if not separator or not address or not identity or "/" in identity or "*" in identity:
        raise ValueError(f"Expected a full peer multiaddr, got {multiaddr!r}")
    return identity


def node_identity(info: dict) -> dict:
    addresses = info["listenAddresses"]
    identities = {peer_id(address) for address in addresses}
    if len(identities) != 1:
        raise ValueError("Node info must contain exactly one peer identity")
    # Keep initial contact on TCP even if Delivery also advertises QUIC.
    tcp = next((address for address in addresses if "/tcp/" in address), None)
    if tcp is None:
        raise ValueError("Node info has no TCP bootstrap address")
    return {"peer_id": identities.pop(), "multiaddr": tcp, "enr": info.get("enrUri")}


def pod_metadata(pod) -> dict:
    statuses = pod.status.container_statuses or []
    return {
        "uid": pod.metadata.uid,
        "restarts": sum(status.restart_count or 0 for status in statuses),
        "images": {status.name: status.image_id for status in statuses},
    }


def stable_inventory(inventory):
    """ENRs can refresh without a change of identity, address or running container."""
    if inventory is None:
        return None
    return {
        pod: {key: value for key, value in node.items() if key != "enr"}
        for pod, node in inventory.items()
    }


class DiscoveryClient:
    """Use a private connection pool so polling does not change the runner's retry policy."""

    def __init__(self, api_client: ApiClient, namespace: str, *, request_concurrency: int = 16):
        if request_concurrency < 1:
            raise ValueError("request_concurrency must be positive")
        configuration = deepcopy(api_client.configuration)
        configuration.retries = 0
        configuration.connection_pool_maxsize = request_concurrency
        self.transport = ApiClient(configuration=configuration)
        self.transport.default_headers.update(api_client.default_headers)
        self.transport.cookie = api_client.cookie
        self.api = CoreV1Api(self.transport)
        self.namespace = namespace
        self._request_slots = asyncio.Semaphore(request_concurrency)

    async def close(self):
        self.transport.close()

    async def _request(self, call, *args, **kwargs):
        async with self._request_slots:
            return await asyncio.to_thread(call, *args, **kwargs)

    async def get(self, pod: str, path: str, *, port=REST_PORT):
        def request():
            # The SDK's str conversion would return a Python repr instead of JSON.
            response = self.api.connect_get_namespaced_pod_proxy_with_path(
                name=f"{pod}:{port}",
                namespace=self.namespace,
                path=path.lstrip("/"),
                _preload_content=False,
                _request_timeout=(5, 10),
            )
            try:
                body = response.read()
                return body.decode() if port == METRICS_PORT else json.loads(body)
            finally:
                response.release_conn()

        return await self._request(request)

    async def _identify(self, name: str):
        identity = node_identity(await self.get(name, "/debug/v1/info"))
        pod = await self._request(
            self.api.read_namespaced_pod,
            name=name,
            namespace=self.namespace,
            _request_timeout=(5, 10),
        )
        return name, {**identity, **pod_metadata(pod)}

    async def inventory(self, pods, *, dry_run=False) -> dict:
        if dry_run:
            return {
                pod: {
                    "peer_id": f"<{pod}-identity>",
                    "enr": f"<{pod}-enr>",
                    "multiaddr": f"<{pod}-address>",
                }
                for pod in pods
            }
        return dict(await gather_cancel_on_error(*(self._identify(pod) for pod in pods)))

    async def pod_logs(self, pod, container, *, timestamps=False, timeout=15):
        """Read raw log text so the SDK cannot turn a single JSON event into Python repr."""

        def request():
            response = self.transport.call_api(
                "/api/v1/namespaces/{namespace}/pods/{name}/log",
                "GET",
                path_params={"namespace": self.namespace, "name": pod},
                query_params=[("container", container), ("timestamps", timestamps)],
                # Kubernetes may return plain text on success and a JSON error.
                header_params={"Accept": "*/*"},
                auth_settings=["BearerToken"],
                _preload_content=False,
                _return_http_data_only=True,
                _request_timeout=(5, timeout),
            )
            try:
                return response.read().decode()
            finally:
                response.release_conn()

        return await self._request(request)
