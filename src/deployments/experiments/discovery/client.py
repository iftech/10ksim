"""REST through the Kubernetes pod proxy; no ingress, curl image, or NodePort needed."""

import asyncio
import json
import logging
import re
from contextlib import suppress
from datetime import datetime, timedelta, timezone
from pathlib import Path

from kubernetes.client import ApiException, CoreV1Api
from urllib3.exceptions import HTTPError

from .builders import REST_PORT
from .config import Backend

START_MARKERS = {
    "discv5": "Starting discovery v5 search",
    "service": "Kademlia discovery started",
}
SERVICE_DECLARATION_MESSAGES = {"Added provided service", "Provided service advert stored"}
EVIDENCE_MESSAGES = {
    *START_MARKERS.values(),
    *SERVICE_DECLARATION_MESSAGES,
    "Advert accepted",
    "Waiting for registrar",
    "Registering advert",
    "Failed to register ad",
    "Service lookup complete",
    "Getting adverts",
    "Adverts found",
    "Peer added via service discovery",
    "Service table bootstrap complete",
    "Relay peer connections",
    "Connection upgrade failed",
    "Protocol stream establishment failed",
    "Address dial failed",
    "Incoming connection limit reached",
    "Total outgoing connections limit reached",
    "relay peer limit reached, evicting peer",
}
logger = logging.getLogger(__name__)


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def peer_id(multiaddr: str) -> str:
    """Return an unabridged peer ID from an address, never a short log identifier."""
    address, separator, identity = multiaddr.rpartition("/p2p/")
    if not separator or not address or not identity or "/" in identity or "*" in identity:
        raise ValueError(f"Expected a full peer multiaddr, got {multiaddr!r}")
    return identity


def service_lookup_matches(event: dict, provider_id: str, service_id: str) -> bool:
    return (
        event.get("msg") == "Peer added via service discovery"
        and event.get("source") == "service lookup"
        and event.get("peerId") == provider_id
        and isinstance(event.get("protocols"), list)
        and service_id in event["protocols"]
    )


def node_identity(info: dict) -> dict:
    addresses = info["listenAddresses"]
    identities = {peer_id(address) for address in addresses}
    if len(identities) != 1:
        raise ValueError("Node info must contain exactly one peer identity")
    tcp = next((address for address in addresses if "/tcp/" in address), None)
    if tcp is None:
        raise ValueError("Node info has no TCP bootstrap address")
    return {"peer_id": identities.pop(), "multiaddr": tcp, "enr": info.get("enrUri")}


def backend_start(logs: str, backend: Backend) -> datetime | None:
    """Use a preserved native event timestamp, or CRI timestamps for historical logs."""
    for timestamp, event in log_events(logs):
        if event.get("msg") == START_MARKERS[backend]:
            return timestamp
    # Retain support for historical plain-text messages with a real CRI timestamp.
    for line in logs.splitlines():
        if line.lstrip().startswith("{"):
            continue
        timestamp, _, message = line.partition(" ")
        if START_MARKERS[backend] not in message:
            continue
        start = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
        if start.tzinfo is None:
            raise ValueError("Backend startup log has no timezone")
        return start
    return None


def log_events(logs: str):
    """Read native JSON journals or historical JSON with authentic CRI prefixes."""
    for line in logs.splitlines():
        try:
            if line.lstrip().startswith("{"):
                event = json.loads(line)
                timestamp = event["ts"]
            else:
                timestamp, _, message = line.partition(" ")
                event = json.loads(message)
            time = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
        except (ValueError, TypeError, KeyError, AttributeError):
            continue
        if isinstance(event, dict) and time.tzinfo is not None:
            yield time, event


def registration_evidences(logs: str, service: str, resident_ids: set[str]) -> list[dict]:
    """Native confirmations at known remote residents, excluding self."""
    events = list(log_events(logs))
    service_hashes = [
        event["serviceId"]
        for _, event in events
        if event.get("msg") in SERVICE_DECLARATION_MESSAGES
        and event.get("service") == service
        and "serviceId" in event
    ]
    confirmations = []
    for time, event in events:
        if event.get("msg") != "Advert accepted" or event.get("serviceId") not in service_hashes:
            continue
        registrar = event.get("registrar", "")
        if not isinstance(registrar, str):
            continue
        abbreviated = re.fullmatch(r"([A-Za-z0-9]+)\.\.\.([A-Za-z0-9]+)", registrar)
        matches = [
            identity
            for identity in resident_ids
            if identity == registrar
            or (
                abbreviated
                and identity.startswith(abbreviated[1])
                and identity.endswith(abbreviated[2])
            )
        ]
        if len(matches) == 1:
            confirmations.append(
                {
                    "service_id": service,
                    "service_hash": event["serviceId"],
                    "registrar_id": matches[0],
                    "accepted_at": time.isoformat(),
                }
            )
    return confirmations


def registration_evidence(logs: str, service: str, resident_ids: set[str]) -> dict | None:
    """Return the first remote confirmation for callers requiring a single registrar."""
    return next(iter(registration_evidences(logs, service, resident_ids)), None)


class DiscoveryClient:
    def __init__(
        self, api_client, namespace: str, *, request_concurrency=None, log_poll_interval=0.5
    ):
        self.api = CoreV1Api(api_client)
        self.namespace = namespace
        self._evidence: dict[str, set[str]] = {}
        self._evidence_paths: dict[str, Path] = {}
        self._observers: dict[str, asyncio.Task] = {}
        self._log_sources: dict[str, tuple[str, bool]] = {}
        self._request_slots = (
            asyncio.Semaphore(request_concurrency) if request_concurrency is not None else None
        )
        self._log_poll_interval = log_poll_interval

    async def _request(self, call, *args, **kwargs):
        if self._request_slots is None:
            return await asyncio.to_thread(call, *args, **kwargs)
        async with self._request_slots:
            return await asyncio.to_thread(call, *args, **kwargs)

    def observe_logs(self, pod: str, path: Path, *, container="waku", timestamps=True) -> None:
        """Start before deployment readiness can let startup logs rotate away."""
        if pod in self._observers:
            raise ValueError(f"Already observing logs for {pod}")
        self._evidence_paths[pod] = path
        self._log_sources[pod] = (container, timestamps)
        path.write_text("")
        self._observers[pod] = asyncio.create_task(self._observe_logs(pod))

    async def _observe_logs(self, pod: str) -> None:
        cursor = None
        while True:
            try:
                logs = await self.logs(pod, since_time=cursor)
                for timestamp, _ in log_events(logs):
                    if cursor is None or timestamp > cursor:
                        cursor = timestamp
            except ApiException as error:
                if error.status not in (400, 404, 500, 502, 503, 504):
                    raise
            except HTTPError:
                pass
            # An event wait remains cancellable without blocking the event loop.
            with suppress(asyncio.TimeoutError):
                await asyncio.wait_for(asyncio.Event().wait(), timeout=self._log_poll_interval)

    async def stop_observing(self, pod: str) -> None:
        task = self._observers.pop(pod, None)
        if task is not None:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            except Exception:
                logger.exception("Log observation failed for %s", pod)

    async def close(self) -> None:
        await asyncio.gather(*(self.stop_observing(pod) for pod in list(self._observers)))

    def cached_service_lookup_hit(self, pod, provider_id, service_id, start, duration):
        """Use retained exact-provider evidence without adding another API polling loop."""
        times = [
            timestamp
            for line in self._evidence.get(pod, ())
            for timestamp, event in log_events(line)
            if service_lookup_matches(event, provider_id, service_id)
            and 0 <= (timestamp - start).total_seconds() <= duration
        ]
        return min(times) if times else None

    def _retain_evidence(self, pod: str, logs: str) -> str:
        retained = self._evidence.setdefault(pod, set())
        added = set()
        for line in logs.splitlines():
            for _, event in log_events(line):
                if event.get("msg") in EVIDENCE_MESSAGES and line not in retained:
                    added.add(line)
        if added:
            retained.update(added)
            if pod in self._evidence_paths:
                with self._evidence_paths[pod].open("a") as output:
                    output.write("\n".join(sorted(added)) + "\n")
        missing = retained.difference(logs.splitlines())
        if not missing:
            return logs
        # These are previously observed native events, not inferred timestamps.
        return "\n".join(sorted([*logs.splitlines(), *missing])) + "\n"

    async def get(self, pod: str, path: str):
        def request():
            # The SDK declares proxy responses as `str` and otherwise turns JSON
            # objects into Python repr strings. Read the original body instead.
            response = self.api.connect_get_namespaced_pod_proxy_with_path(
                name=f"{pod}:{REST_PORT}",
                namespace=self.namespace,
                path=path.lstrip("/"),
                _preload_content=False,
                _request_timeout=(5, 10),
            )
            try:
                return json.loads(response.read())
            finally:
                response.release_conn()

        return await self._request(request)

    async def logs(
        self,
        pod: str,
        *,
        since_time: datetime | None = None,
        retain_evidence: bool = True,
        container: str | None = None,
    ) -> str:
        # This SDK version omits sinceTime from its generated log method.
        # Use the same authenticated endpoint with its standard API query.
        selected, timestamps = self._log_sources.get(pod, ("waku", True))
        if container is not None:
            selected, timestamps = container, True
        query = [("container", selected), ("timestamps", timestamps)]
        if since_time is not None and timestamps:
            query.append(("sinceTime", since_time.isoformat()))
        kwargs = dict(
            path_params={"namespace": self.namespace, "name": pod},
            query_params=query,
            # The API server negotiates Kubernetes Status errors as JSON even
            # though successful pod-log responses contain plain text. Accept
            # both formats so an exclusive text/plain header cannot cause 406.
            header_params={"Accept": "*/*"},
            response_type="str",
            auth_settings=["BearerToken"],
            _return_http_data_only=True,
            _request_timeout=(5, 10),
        )

        def request():
            response = self.api.api_client.call_api(
                "/api/v1/namespaces/{namespace}/pods/{name}/log",
                "GET",
                **kwargs,
                **({"_preload_content": False} if not timestamps else {}),
            )
            if timestamps:
                return response
            # One native JSON event is valid JSON. The SDK's str deserializer
            # would otherwise convert it to Python repr and corrupt the journal.
            try:
                return response.read().decode("utf-8")
            finally:
                response.release_conn()

        logs = await self._request(request)
        return self._retain_evidence(pod, logs) if retain_evidence else logs

    async def inventory(self, pods: list[str]) -> dict:
        semaphore = asyncio.Semaphore(16)

        async def one(name):
            async with semaphore:
                info = node_identity(await self.get(name, "/debug/v1/info"))
                pod = await self._request(
                    self.api.read_namespaced_pod,
                    name=name,
                    namespace=self.namespace,
                    _request_timeout=(5, 10),
                )
                statuses = pod.status.container_statuses or []
                info.update(
                    uid=pod.metadata.uid,
                    restarts=sum(status.restart_count or 0 for status in statuses),
                    images={status.name: status.image_id for status in statuses},
                )
                return name, info

        return dict(await asyncio.gather(*(one(pod) for pod in pods)))

    async def wait_for_start(self, pod: str, backend: Backend, timeout: int) -> datetime:
        deadline = asyncio.get_running_loop().time() + timeout
        while asyncio.get_running_loop().time() < deadline:
            try:
                start = backend_start(await self.logs(pod), backend)
                if start is not None:
                    return start
            except ApiException as error:
                if error.status in (401, 403):
                    raise
                if error.status not in (400, 404, 500, 502, 503, 504):
                    raise
            except HTTPError:
                pass
            await asyncio.sleep(0.5)
        raise TimeoutError(f"No {backend} startup marker from {pod} within {timeout}s")

    async def wait_for_absent(self, pods: list[str], timeout: float) -> None:
        deadline = asyncio.get_running_loop().time() + timeout
        pending = set(pods)
        while pending and asyncio.get_running_loop().time() < deadline:
            for pod in list(pending):
                try:
                    await asyncio.to_thread(
                        self.api.read_namespaced_pod,
                        name=pod,
                        namespace=self.namespace,
                        _request_timeout=(5, 10),
                    )
                except ApiException as error:
                    if error.status != 404:
                        raise
                    pending.remove(pod)
            if pending:
                await asyncio.sleep(0.5)
        if pending:
            raise TimeoutError(f"Bootstrap pods still exist: {sorted(pending)}")

    async def wait_for_registration(
        self,
        pod: str,
        service: str,
        residents: set[str],
        timeout: float,
        log_path,
        *,
        minimum_registrars: int = 1,
        require_current: bool = False,
    ) -> dict:
        if not 1 <= minimum_registrars <= len(residents):
            raise ValueError("minimum_registrars must fit the known remote resident set")
        deadline = asyncio.get_running_loop().time() + timeout
        cursor = None
        seen_at_cursor = set()
        declarations = ""
        confirmations = {}
        first_confirmation = None
        latest_log_time = None
        log_path.write_text("")
        while asyncio.get_running_loop().time() < deadline:
            try:
                logs = await self.logs(pod, since_time=cursor)
            except HTTPError:
                await asyncio.sleep(min(1, max(0, deadline - asyncio.get_running_loop().time())))
                continue
            for timestamp, _ in log_events(logs):
                if latest_log_time is None or timestamp > latest_log_time:
                    latest_log_time = timestamp
            with log_path.open("a") as output:
                for line in logs.splitlines():
                    parsed = next(log_events(line), None)
                    if parsed is None:
                        if cursor is None:
                            output.write(line + "\n")
                        continue
                    time, _ = parsed
                    if time.tzinfo is None:
                        continue
                    if cursor is not None and (
                        time < cursor or (time == cursor and line in seen_at_cursor)
                    ):
                        continue
                    if cursor is None or time > cursor:
                        cursor, seen_at_cursor = time, set()
                    seen_at_cursor.add(line)
                    output.write(line + "\n")
            provided = {
                event.get("service")
                for _, event in log_events(logs)
                if event.get("msg") in SERVICE_DECLARATION_MESSAGES
            }
            if provided and service not in provided:
                raise ValueError(
                    f"{pod} advertises {provided!r} instead of {service}; use the patched discovery-service image and target role"
                )
            # Retain the declaration across log rotation; accepted events carry
            # the service hash, not its human-readable name.
            for time, event in log_events(logs):
                if (
                    event.get("msg") in SERVICE_DECLARATION_MESSAGES
                    and event.get("service") == service
                ):
                    declarations = f"{time.isoformat()} {json.dumps(event)}\n"
            for evidence in registration_evidences(declarations + logs, service, residents):
                if first_confirmation is None:
                    first_confirmation = evidence
                previous = confirmations.get(evidence["registrar_id"])
                if previous is None or evidence["accepted_at"] > previous["accepted_at"]:
                    confirmations[evidence["registrar_id"]] = evidence
            if confirmations:
                newest = max(
                    datetime.fromisoformat(item["accepted_at"]) for item in confirmations.values()
                )
                if latest_log_time is not None:
                    newest = max(newest, latest_log_time)
                if require_current:
                    newest = max(newest, utcnow())
                # Delivery advertisements expire after 900 seconds. A late third
                # acceptance must not count an expired earlier registration.
                cutoff = newest - timedelta(seconds=900)
                confirmations = {
                    peer: item
                    for peer, item in confirmations.items()
                    if datetime.fromisoformat(item["accepted_at"]) > cutoff
                }
            if len(confirmations) >= minimum_registrars:
                confirmed = sorted(confirmations.values(), key=lambda item: item["accepted_at"])
                return {
                    **first_confirmation,
                    "remote_confirmed": True,
                    "ready_at": confirmed[minimum_registrars - 1]["accepted_at"],
                    "registrar_count": len(confirmed),
                    "registrars": confirmed,
                }
            await asyncio.sleep(min(1, max(0, deadline - asyncio.get_running_loop().time())))
        raise TimeoutError(
            f"{pod}: no confirmed registration of {service} at {minimum_registrars} distinct remote background nodes within {timeout}s; confirmed {len(confirmations)}; inspect {log_path}"
        )
