"""Sample every resident while two discovery networks form from a bootstrap."""

import asyncio
import json
from contextlib import ExitStack
from pathlib import Path

from kubernetes.client import ApiException
from urllib3.exceptions import HTTPError

from src.deployments.core.k8s_namespace import ensure_namespace
from src.deployments.experiments.base_experiment import BaseExperiment
from src.deployments.experiments.discovery.builders import build_nodes, build_service, group_name
from src.deployments.experiments.discovery.cleanup import cleanup_discovery
from src.deployments.experiments.discovery.client import (
    node_identity,
    peer_id,
)
from src.deployments.experiments.discovery.config import BACKENDS, Backend
from src.deployments.experiments.discovery.experiment import discovery_entry, write_json
from src.deployments.registry import experiment

from .config import ExpConfig
from .collector import (
    COLLECTOR,
    PopulationClient,
    add_collector,
    decode_result,
    pod_metadata,
    stable_inventory,
)

APP = "delivery-discovery-population"
PREFIX = "discovery-population"
RETRY_STATUSES = {400, 404, 429, 500, 502, 503, 504}


def name(backend: Backend, role: str) -> str:
    return group_name(backend, role, prefix=PREFIX)


def compact_peers(rows: list[dict]) -> dict:
    """Preserve identities, origin tags and connectivity, deduplicating multiaddresses."""
    if not isinstance(rows, list):
        raise ValueError("Admin API must return a peer list")
    peers = {}
    for row in rows:
        if not isinstance(row, dict) or not {"multiaddr", "origin", "connected"} <= row.keys():
            raise ValueError("Admin peer rows require multiaddr, origin and connected")
        identity = peer_id(row["multiaddr"])
        entry = peers.setdefault(identity, {"origins": set(), "connected": False})
        entry["origins"].add(row["origin"])
        entry["connected"] |= row["connected"] == "Connected"
    return {
        identity: {"origins": sorted(entry["origins"]), "connected": entry["connected"]}
        for identity, entry in peers.items()
    }


def peer_delta(previous: dict, current: dict) -> dict:
    return {
        "added": {
            identity: state for identity, state in current.items() if identity not in previous
        },
        "updated": {
            identity: state
            for identity, state in current.items()
            if identity in previous and state != previous[identity]
        },
        "removed": sorted(previous.keys() - current.keys()),
    }


@experiment(name="discovery-population")
class DiscoveryPopulationExperiment(BaseExperiment[ExpConfig]):
    """Use every resident as an observer, aligned to its own native discovery start."""

    post_run_analysis = (
        "src.deployments.experiments.discovery_population.analysis:run_population_analysis"
    )

    def _wait_until_clear(self, namespace: str, skip_check: bool):
        # _run performs scoped recovery before creating any resources.
        self.log_event({"event": "scoped_namespace_ready", "namespace": namespace})

    async def _limited(self, call, *args, **kwargs):
        async with self._requests:
            return await call(*args, **kwargs)

    async def _receive_node(self, client, backend, pod, baseline, final, output, record):
        folder = Path(self.output_folder) / "nodes"
        try:
            result = decode_result(await self._limited(client.result, pod), pod, backend)
            record["backend_started_at"] = result["backend_started_at"]
            (folder / f"{pod}.start.log").write_text(result["marker"].rstrip() + "\n")
            record["initial"] = node_identity(result["initial"]) | baseline
            record["final"] = node_identity(result["final"]) | final
            record.update(successful_polls=0, failed_polls=0)
            for row in result["samples"]:
                if row["elapsed_seconds"] <= self.config.duration_seconds:
                    key = "failed_polls" if "error" in row else "successful_polls"
                    record[key] += 1
                output.write(json.dumps(row) + "\n")
            output.flush()
            if (
                baseline != final
                or final["restarts"]
                or stable_inventory({pod: record["initial"]})
                != stable_inventory({pod: record["final"]})
            ):
                raise ValueError("Resident changed identity, image, UID, addresses, or restarted")
            if not record["successful_polls"]:
                raise ValueError("No successful local observations within discovery window")
            record["status"] = "completed"
        except ApiException as error:
            if error.status in (401, 403):
                record["error"] = f"HTTP {error.status}: {error.reason}"
                raise
            raise  # Transport/API failures are retried by the coordinator, without SDK retries.
        except HTTPError:
            raise
        except asyncio.CancelledError:
            record["error"] = "Observation cancelled"
            raise
        except Exception as error:
            record["error"] = str(error)
            self.fail_run(f"Population observation {pod}: {error}")
        finally:
            write_json(folder / f"{pod}.json", record)

    async def _observe_population(self, client, truth, records, outputs):
        expected = {
            pod: backend for backend in BACKENDS for pod in truth["backends"][backend]["pods"]
        }
        pending = set(expected)
        baselines, transfers = {}, {}
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.config.startup_timeout + self.config.duration_seconds + 120
        next_report = 0
        try:
            while pending and loop.time() < deadline:
                for pod, task in list(transfers.items()):
                    if not task.done():
                        continue
                    del transfers[pod]
                    try:
                        task.result()
                    except ApiException as error:
                        if error.status in (401, 403):
                            raise
                        self.log_event(
                            {"event": "population_export_retry", "pod": pod, "error": str(error)}
                        )
                        continue
                    except HTTPError as error:
                        self.log_event(
                            {"event": "population_export_retry", "pod": pod, "error": str(error)}
                        )
                        continue
                    pending.remove(pod)
                if not pending:
                    break
                try:
                    pods = await client.pods(APP)
                except ApiException as error:
                    if error.status in (401, 403):
                        raise
                    self.log_event({"event": "population_status_retry", "error": str(error)})
                    await asyncio.sleep(self.config.startup_poll_interval_seconds)
                    continue
                except HTTPError as error:
                    self.log_event({"event": "population_status_retry", "error": str(error)})
                    await asyncio.sleep(self.config.startup_poll_interval_seconds)
                    continue
                running = 0
                for item in pods:
                    pod = item.metadata.name
                    if pod not in pending:
                        continue
                    statuses = {
                        status.name: status for status in item.status.container_statuses or []
                    }
                    if {"waku", COLLECTOR} - statuses.keys():
                        continue
                    if statuses["waku"].state.running:
                        running += 1
                    meta = pod_metadata(item)
                    if not all(meta["images"].values()):
                        continue
                    baselines.setdefault(pod, meta)
                    if statuses[COLLECTOR].ready and pod not in transfers:
                        backend = expected[pod]
                        transfers[pod] = asyncio.create_task(
                            self._receive_node(
                                client,
                                backend,
                                pod,
                                baselines[pod],
                                meta,
                                outputs[backend],
                                records[backend][pod],
                            )
                        )
                if loop.time() >= next_report:
                    self.log_event(
                        {
                            "event": "population_progress",
                            "residents": len(expected),
                            "results_received": len(expected) - len(pending),
                            "pending_running": running,
                            "exports_active": len(transfers),
                            "sampling": "REST polled locally inside each resident pod",
                        }
                    )
                    next_report = loop.time() + 30
                await asyncio.sleep(self.config.startup_poll_interval_seconds)
            for pod in pending:
                backend = expected[pod]
                record = records[backend][pod]
                record["error"] = "Local collector did not export before the experiment deadline"
                self.fail_run(f"Population observation {pod}: {record['error']}")
        finally:
            for task in transfers.values():
                if not task.done():
                    task.cancel()
            await asyncio.gather(*transfers.values(), return_exceptions=True)
            for pod in pending:
                record = records[expected[pod]][pod]
                record.setdefault("error", "Observation cancelled")
                write_json(Path(self.output_folder) / "nodes" / f"{pod}.json", record)

    async def _run(self):
        root = Path(self.output_folder)
        if any((root / entry).exists() for entry in ("ground_truth.json", "samples", "nodes")):
            raise ValueError("Population artifacts already exist; choose a fresh output folder")
        self._requests = asyncio.Semaphore(self.config.request_concurrency)
        if not self.dry_run:
            created = await asyncio.to_thread(ensure_namespace, self.namespace, self.api_client)
            self.log_event(
                {"event": "namespace_ready", "created": created, "namespace": self.namespace}
            )
            await asyncio.to_thread(
                cleanup_discovery,
                self.namespace,
                self.api_client,
                timeout=self.config.startup_timeout,
                app=APP,
                prefix=PREFIX,
            )
            if getattr(self, "_stack", None) is not None:
                self._stack.callback(
                    cleanup_discovery, self.namespace, self.api_client, app=APP, prefix=PREFIX
                )
        client = PopulationClient(self.api_client, self.namespace)
        seeds = {}
        records = {backend: {} for backend in BACKENDS}
        truth = {
            "setup_status": "deploying",
            "experiment": "discovery-population",
            "num_nodes": self.config.num_nodes,
            "duration_seconds": self.config.duration_seconds,
            "poll_interval_seconds": self.config.poll_interval_seconds,
            "request_concurrency": self.config.request_concurrency,
            "max_connections": self.config.max_connections,
            "relay_peer_target": self.config.relay_peer_target,
            "admission_mode": self.config.admission_mode,
            "admission_parameters": self.config.admission_parameters,
            "service_id": self.config.generic_service_id,
            "bootstrap_retained": True,
            "clock": "Native JSON discovery-start UTC timestamp; pod-local monotonic sample offsets",
            "collection": "Pod-local REST sampler; one compressed export per resident",
            "measurement": "Other resident IDs observed in each peer store; excludes self, bootstrap and unknown IDs",
            "backends": {},
        }
        try:
            await self.deploy(
                [
                    build_service(self.namespace, backend, app=APP, prefix=PREFIX)
                    for backend in BACKENDS
                ]
            )
            await self.deploy(
                [
                    build_nodes(
                        self.namespace,
                        self.config,
                        backend,
                        name(backend, "bootstrap"),
                        self.config.num_bootstrap_nodes,
                        [],
                        role="bootstrap",
                        app=APP,
                        prefix=PREFIX,
                    )
                    for backend in BACKENDS
                ],
                timeout=self.config.startup_timeout,
            )
            for backend in BACKENDS:
                pods = [
                    f"{name(backend, 'bootstrap')}-{i}"
                    for i in range(self.config.num_bootstrap_nodes)
                ]
                seeds[backend] = (
                    {
                        pod: {
                            "peer_id": f"<{pod}-identity>",
                            "enr": f"<{pod}-enr>",
                            "multiaddr": f"<{pod}-address>",
                        }
                        for pod in pods
                    }
                    if self.dry_run
                    else await client.inventory(pods)
                )
                if not self.dry_run and any(node["restarts"] for node in seeds[backend].values()):
                    raise ValueError("Bootstrap restarted before resident deployment")
                truth["backends"][backend] = {
                    "bootstrap": seeds[backend],
                    "residents": {},
                    "pods": [
                        f"{name(backend, 'residents')}-{i}" for i in range(self.config.num_nodes)
                    ],
                }
            groups = [
                add_collector(
                    build_nodes(
                        self.namespace,
                        self.config,
                        backend,
                        name(backend, "residents"),
                        self.config.num_nodes,
                        [discovery_entry(backend, node) for node in seeds[backend].values()],
                        app=APP,
                        prefix=PREFIX,
                    ),
                    self.config,
                    backend,
                )
                for backend in BACKENDS
            ]
            if self.dry_run:
                await self.deploy(groups, wait_for_ready=False, timeout=self.config.startup_timeout)
                self.log_event("dry_run_done")
                return
            (root / "samples").mkdir()
            (root / "nodes").mkdir()
            truth["setup_status"] = "observing"
            write_json(root / "ground_truth.json", truth)
            with ExitStack() as files:
                outputs = {
                    backend: files.enter_context((root / "samples" / f"{backend}.jsonl").open("w"))
                    for backend in BACKENDS
                }
                for backend in BACKENDS:
                    records[backend] = {
                        pod: {"pod": pod, "backend": backend, "status": "invalid"}
                        for pod in truth["backends"][backend]["pods"]
                    }
                self.log_event(
                    {
                        "event": "population_observation_started",
                        "nodes_per_backend": self.config.num_nodes,
                    }
                )
                await self.deploy(groups, wait_for_ready=False, timeout=self.config.startup_timeout)
                await self._observe_population(client, truth, records, outputs)
            for backend in BACKENDS:
                final = await client.inventory(list(seeds[backend]))
                truth["backends"][backend]["bootstrap_final"] = final
                if stable_inventory(final) != stable_inventory(seeds[backend]):
                    self.fail_run(f"{backend} bootstrap changed during population observation")
            identities = [
                node["peer_id"]
                for backend in BACKENDS
                for node in [
                    *seeds[backend].values(),
                    *(
                        record["initial"]
                        for record in records[backend].values()
                        if "initial" in record
                    ),
                ]
            ]
            truth["identities_unique"] = len(identities) == len(set(identities))
            if not truth["identities_unique"]:
                self.fail_run("Population participants have duplicate peer identities")
            truth["setup_status"] = "completed"
            self.log_event("population_observation_finished")
        except asyncio.CancelledError:
            truth.update(setup_status="cancelled", setup_error="Experiment cancelled")
            raise
        except Exception as error:
            truth.update(setup_status="failed", setup_error=str(error))
            raise
        finally:
            await client.close()
            if not self.dry_run:
                for backend in BACKENDS:
                    for pod, record in records[backend].items():
                        if not (root / "nodes" / f"{pod}.json").exists():
                            record.setdefault(
                                "error", truth.get("setup_error", "Observation incomplete")
                            )
                            write_json(root / "nodes" / f"{pod}.json", record)
                    if backend in truth["backends"]:
                        truth["backends"][backend]["residents"] = {
                            pod: record["initial"]
                            for pod, record in records[backend].items()
                            if "initial" in record
                        }
                write_json(root / "ground_truth.json", truth)
