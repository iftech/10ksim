"""Fetch complete sampler exports through the bounded DiscoveryClient transport."""

import base64
import gzip
import io
import json
import zlib
from datetime import datetime

from src.deployments.waku.builders.population import COLLECTOR

from .client import START_MARKERS, DiscoveryClient

BEGIN = "DISCOVERY_POPULATION_V1_BEGIN"
END = "DISCOVERY_POPULATION_V1_END"


def decode_result(logs, pod, backend):
    """Bound both compressed and inflated input; never trust partial log exports."""
    if len(logs) > 1_500_000 or logs.count(BEGIN) != 1 or logs.count(END) != 1:
        raise ValueError("Missing, duplicate or oversized sampler export")
    encoded, marker, _ = logs.split(BEGIN, 1)[1].partition(END)
    if not marker:
        raise ValueError("Incomplete sampler export")
    compressed = base64.b64decode("".join(encoded.split()), validate=True)
    if len(compressed) > 1_048_576:
        raise ValueError("Compressed sampler export exceeds limit")
    try:
        with gzip.GzipFile(fileobj=io.BytesIO(compressed)) as source:
            payload = source.read(32 * 1024 * 1024 + 1)
    except (gzip.BadGzipFile, EOFError, zlib.error) as error:
        raise ValueError("Damaged sampler export") from error
    if len(payload) > 32 * 1024 * 1024:
        raise ValueError("Inflated sampler export exceeds limit")
    result = json.loads(payload)
    if result.get("error"):
        raise ValueError(result["error"])
    if result.get("version") != 1 or result.get("pod") != pod or result.get("backend") != backend:
        raise ValueError("Sampler identity or format mismatch")
    _validate_samples(result, pod, backend)
    return result


def _validate_samples(result, pod, backend):
    marker = json.loads(result["marker"])
    start = datetime.fromisoformat(result["backend_started_at"])
    if (
        marker.get("msg") != START_MARKERS[backend]
        or marker.get("ts") != result["backend_started_at"]
    ):
        raise ValueError("Sampler start does not match native discovery marker")
    if start.tzinfo is None:
        raise ValueError("Native start has no timezone")
    previous = -1
    for row in result["samples"]:
        if row["pod"] != pod or row["backend"] != backend:
            raise ValueError("Cross-node sampler data")
        begin, end = row["request_started_seconds"], row["elapsed_seconds"]
        if not 0 <= begin <= end or end < previous:
            raise ValueError("Invalid local observation timing")
        previous = end


class PopulationClient(DiscoveryClient):
    async def pods(self, app):
        def list_all():
            pods, cursor = [], None
            while True:
                page = self.api.list_namespaced_pod(
                    self.namespace,
                    label_selector=f"app={app}",
                    limit=500,
                    _continue=cursor,
                    _request_timeout=(5, 15),
                )
                pods.extend(page.items)
                cursor = page.metadata._continue
                if not cursor:
                    return pods

        return await self._request(list_all)

    async def result(self, pod):
        # Accept both plain log text and JSON errors from the Kubernetes proxy.
        return await self._request(
            self.transport.call_api,
            "/api/v1/namespaces/{namespace}/pods/{name}/log",
            "GET",
            path_params={"namespace": self.namespace, "name": pod},
            query_params=[("container", COLLECTOR), ("timestamps", False)],
            header_params={"Accept": "*/*"},
            response_type="str",
            auth_settings=["BearerToken"],
            _return_http_data_only=True,
            _request_timeout=(5, 15),
        )
