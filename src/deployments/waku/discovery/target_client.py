"""Record native discovery events while targets and searchers run."""

import asyncio
import logging
from datetime import datetime, timezone

from kubernetes.client import ApiClient, ApiException, CoreV1Api
from kubernetes.stream import stream
from urllib3.exceptions import HTTPError

from src.deployments.core.k8s_cleanup import wait_for_cleanup
from src.deployments.waku.builders.helpers import WAKU_CONTAINER_NAME
from src.deployments.waku.builders.targeted import CONTAINER, SEARCHER_MESSAGES, TARGET_MESSAGES

from .client import DiscoveryClient
from .config import Backend
from .events import backend_start, log_events, service_lookup_matches
from .registration import RegistrationTracker

logger = logging.getLogger(__name__)
EVIDENCE_MESSAGES = TARGET_MESSAGES | SEARCHER_MESSAGES
RETRYABLE_LOG_STATUSES = {400, 404, 500, 502, 503, 504}


def utcnow():
    return datetime.now(timezone.utc)


class TargetClient(DiscoveryClient):
    def __init__(self, api_client, namespace, *, request_concurrency, log_poll_interval):
        super().__init__(api_client, namespace, request_concurrency=request_concurrency)
        self._evidence = {}
        self._evidence_paths = {}
        self._observers = {}
        self._log_poll_interval = log_poll_interval

    def observe_logs(self, pod, path):
        if pod in self._observers:
            raise ValueError(f"Already observing logs for {pod}")
        self._evidence_paths[pod] = path
        path.write_text("")
        self._observers[pod] = asyncio.create_task(self._observe_logs(pod))

    async def _observe_logs(self, pod):
        while True:
            try:
                await self.logs(pod)
            except ApiException as error:
                if error.status not in RETRYABLE_LOG_STATUSES:
                    raise
            except HTTPError:
                pass
            await asyncio.sleep(self._log_poll_interval)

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

        await super().close()

    def _sample_clock(self, pod):
        # stream temporarily replaces ApiClient.request. Keep concurrent log reads isolated.
        with ApiClient(configuration=self.transport.configuration) as transport:
            api = CoreV1Api(transport)
            before = utcnow()
            output = stream(
                api.connect_get_namespaced_pod_exec,
                pod,
                self.namespace,
                container=CONTAINER,
                command=["date", "-u", "+%Y-%m-%dT%H:%M:%S.%NZ"],
                stdout=True,
                stderr=True,
                _request_timeout=5,
            )
            after = utcnow()
        pod_time = datetime.fromisoformat((output or "").strip())
        if pod_time.tzinfo is None or after < before:
            raise ValueError("Invalid clock sample")
        midpoint = before + (after - before) / 2
        return {
            "clock_offset_seconds": (midpoint - pod_time).total_seconds(),
            "clock_round_trip_seconds": (after - before).total_seconds(),
        }

    async def clock_offset(self, pod):
        try:
            return await asyncio.wait_for(self._request(self._sample_clock, pod), timeout=6)
        except (ApiException, HTTPError, TimeoutError, ValueError) as error:
            logger.warning("Could not sample clock for %s: %s", pod, error)
            return {"clock_offset_seconds": None, "clock_offset_error": type(error).__name__}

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

    async def logs(self, pod, *, debug=False):
        if debug or pod not in self._evidence_paths:
            return await self.pod_logs(pod, WAKU_CONTAINER_NAME, timestamps=True, timeout=10)
        # Native timestamps predate sidecar forwarding. A CRI sinceTime cursor could lose events.
        logs = await self.pod_logs(pod, CONTAINER, timeout=10)
        return self._retain_evidence(pod, logs)

    async def wait_for_start(self, pod: str, backend: Backend, timeout: int) -> datetime:
        deadline = asyncio.get_running_loop().time() + timeout
        while asyncio.get_running_loop().time() < deadline:
            try:
                start = backend_start(await self.logs(pod), backend)
                if start is not None:
                    return start
            except ApiException as error:
                if error.status not in RETRYABLE_LOG_STATUSES:
                    raise
            except HTTPError:
                pass
            await asyncio.sleep(0.5)
        raise TimeoutError(f"No {backend} startup marker from {pod} within {timeout}s")

    async def wait_for_absent(self, pods, timeout):
        await asyncio.to_thread(
            wait_for_cleanup,
            {"Pod": pods},
            self.namespace,
            self.transport,
            timeout=timeout,
            polling_interval=0.5,
        )

    async def wait_for_registration(
        self,
        pod: str,
        service: str,
        residents: set[str],
        timeout: float,
        log_path,
        *,
        minimum_registrars: int = 1,
        window_seconds: float = 0,
    ) -> dict:
        if not 1 <= minimum_registrars <= len(residents):
            raise ValueError("minimum_registrars must fit the known remote resident set")
        deadline = asyncio.get_running_loop().time() + timeout
        tracker = RegistrationTracker(pod, service, residents, log_path)
        while asyncio.get_running_loop().time() < deadline:
            try:
                logs = await self.logs(pod)
            except ApiException as error:
                if error.status not in RETRYABLE_LOG_STATUSES:
                    raise
            except HTTPError:
                pass  # Retry transient log reads until the registration deadline.
            else:
                tracker.update(logs, utcnow(), window_seconds=window_seconds)
                result = tracker.result(minimum_registrars)
                if result is not None:
                    return result
            await asyncio.sleep(min(1, max(0, deadline - asyncio.get_running_loop().time())))
        raise TimeoutError(
            f"{pod}: no confirmed registration of {service} at {minimum_registrars} distinct remote background nodes within {timeout}s; confirmed {len(tracker.confirmations)}; inspect {log_path}"
        )
