"""Collect one export per resident, preserving incomplete observations on interruption."""

import asyncio
import json

from kubernetes.client import ApiException
from urllib3.exceptions import HTTPError

from src.deployments.utils.async_utils import gather_cancel_on_error
from src.deployments.waku.builders.helpers import WAKU_CONTAINER_NAME
from src.deployments.waku.builders.population import COLLECTOR

from .client import node_identity, pod_metadata, stable_inventory
from .network import write_json
from .sampler import decode_result


class PopulationExports:
    def __init__(self, exp, client, backends):
        self.exp = exp
        self.client = client
        self.backends = backends
        self.root = exp.output_folder
        self.pending = {pod: backend for backend, arm in backends.items() for pod in arm["pods"]}
        self.total = len(self.pending)
        self.baselines = {}

    async def collect(self, app):
        (self.root / "nodes").mkdir()
        (self.root / "samples").mkdir()
        for backend in self.backends:
            (self.root / "samples" / f"{backend}.jsonl").touch()
        cfg = self.exp.config
        # Allow staggered startup and two extra minutes for the last exports.
        deadline = asyncio.timeout(cfg.startup_timeout + cfg.duration_seconds + 120)
        reason = "Observation cancelled"
        try:
            async with deadline:
                await self._poll(app)
        except TimeoutError:
            if not deadline.expired():
                raise
            reason = "Local collector did not export before the experiment deadline"
            self.exp.fail_run(f"{len(self.pending)} residents: {reason}")
        finally:
            for pod, backend in self.pending.items():
                self._save_record(
                    pod, {"pod": pod, "backend": backend, "status": "invalid", "error": reason}
                )

    async def _poll(self, app):
        next_report = 0
        loop = asyncio.get_running_loop()
        while self.pending:
            try:
                pods = await self.client.pods(app)
            except (ApiException, HTTPError) as error:
                self._retry(error)
            else:
                ready, running = self._ready(pods)
                if loop.time() >= next_report:
                    self._report(running, len(ready))
                    next_report = loop.time() + 30
                await gather_cancel_on_error(
                    *(self._receive(pod, meta) for pod, meta in ready.items())
                )
            if self.pending:
                await asyncio.sleep(self.exp.config.startup_poll_interval_seconds)

    def _ready(self, pods):
        ready, running = {}, 0
        for item in pods:
            pod = item.metadata.name
            if pod not in self.pending:
                continue
            statuses = {status.name: status for status in item.status.container_statuses or []}
            if WAKU_CONTAINER_NAME not in statuses or COLLECTOR not in statuses:
                continue
            if statuses[WAKU_CONTAINER_NAME].state.running:
                running += 1
            meta = pod_metadata(item)
            if not all(meta["images"].values()):
                continue
            self.baselines.setdefault(pod, meta)
            if statuses[COLLECTOR].ready:
                ready[pod] = meta
        return ready, running

    def _report(self, running, transfers):
        self.exp.log_event(
            {
                "event": "population_progress",
                "residents": self.total,
                "results_received": self.total - len(self.pending),
                "pending_running": running,
                "exports_active": transfers,
                "sampling": "REST polled locally inside each resident pod",
            }
        )

    def _retry(self, error, pod=None):
        if isinstance(error, ApiException) and error.status in (401, 403):
            raise error
        event = "population_export_retry" if pod else "population_status_retry"
        self.exp.log_event({"event": event, "pod": pod, "error": str(error)})

    def _save_record(self, pod, record):
        write_json(self.root / "nodes" / f"{pod}.json", record)

    async def _receive(self, pod, final):
        backend = self.pending[pod]
        try:
            raw = await self.client.result(pod)
        except (ApiException, HTTPError) as error:
            self._retry(error, pod)
            return
        record = {"pod": pod, "backend": backend, "status": "invalid"}
        try:
            result = decode_result(raw, pod, backend)
            self._save_observation(result, pod, final, record)
        except (ValueError, KeyError, TypeError, AttributeError) as error:
            record["error"] = str(error)
            self.exp.fail_run(f"Population observation {pod}: {error}")
        if "initial" in record:
            self.backends[backend]["residents"][pod] = record["initial"]
        self._save_record(pod, record)
        del self.pending[pod]

    def _save_observation(self, result, pod, final, record):
        folder = self.root / "nodes"
        baseline = self.baselines[pod]
        record["backend_started_at"] = result["backend_started_at"]
        (folder / f"{pod}.start.log").write_text(result["marker"].rstrip() + "\n")
        record["initial"] = node_identity(result["initial"]) | baseline
        record["final"] = node_identity(result["final"]) | final
        record.update(successful_polls=0, failed_polls=0)
        path = self.root / "samples" / f"{record['backend']}.jsonl"
        with path.open("a") as output:
            for row in result["samples"]:
                if row["elapsed_seconds"] <= self.exp.config.duration_seconds:
                    key = "failed_polls" if "error" in row else "successful_polls"
                    record[key] += 1
                output.write(json.dumps(row) + "\n")
        if final["restarts"] or stable_inventory({pod: record["initial"]}) != stable_inventory(
            {pod: record["final"]}
        ):
            raise ValueError("Resident changed identity, image, UID, addresses, or restarted")
        if not record["successful_polls"]:
            raise ValueError("No successful local observations within discovery window")
        record["status"] = "completed"
