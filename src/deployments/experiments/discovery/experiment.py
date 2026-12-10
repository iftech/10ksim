"""Measure time for fresh Delivery nodes to learn a designated resident peer."""

import asyncio
import copy
import json
import logging
import random
from datetime import datetime, timedelta
from pathlib import Path

from kubernetes.client import ApiClient, ApiException
from urllib3.exceptions import HTTPError

from src.deployments.core.k8s_cleanup import get_cleanup
from src.deployments.core.k8s_namespace import ensure_namespace
from src.deployments.experiments.base_experiment import BaseExperiment
from src.deployments.registry import experiment

from .builders import build_nodes, build_service, group_name
from .cleanup import cleanup_discovery
from .client import DiscoveryClient, peer_id, utcnow
from src.utils.time_utils import get_future_time
from .config import BACKENDS, Backend, ExpConfig
from .evidence import CONTAINER as EVIDENCE_CONTAINER, preserve_evidence

logger = logging.getLogger(__name__)


def write_json(path: Path, value) -> None:
    path.write_text(json.dumps(value, indent=2) + "\n")


def discovery_entry(backend: Backend, node: dict) -> str:
    entry = node.get("enr" if backend == "discv5" else "multiaddr")
    if not entry:
        raise ValueError(f"Missing {backend} discovery address for a resident entry point")
    return entry


def stable_inventory(inventory):
    # An ENR can update without changing peer identity or addresses.
    return {
        pod: {key: value for key, value in node.items() if key != "enr"}
        for pod, node in inventory.items()
    }


async def gather_cancel_on_error(*coroutines):
    tasks = [asyncio.create_task(coroutine) for coroutine in coroutines]
    try:
        return await asyncio.gather(*tasks)
    except BaseException:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise


@experiment(name="discovery")
class DiscoveryExperiment(BaseExperiment[ExpConfig]):
    """Compare fresh searchers on mature meshes with one persistent target each."""

    post_run_analysis = "src.deployments.experiments.discovery.analysis:run_discovery_analysis"

    async def _wait_phase(self, name: str, seconds: float) -> dict:
        started = utcnow()
        self.log_event(
            {
                "event": f"{name}_started",
                "duration_seconds": seconds,
                "ready_at": get_future_time(timedelta(seconds=seconds)).isoformat(),
            }
        )
        remaining = seconds
        # Async sleeps keep log observers responsive and provide minute-by-minute progress.
        while remaining > 0:
            step = min(60, remaining)
            await asyncio.sleep(step)
            remaining -= step
            if remaining > 0:
                self.log_event({"event": f"{name}_progress", "remaining_seconds": remaining})
        result = {
            "started_at": started.isoformat(),
            "finished_at": utcnow().isoformat(),
            "duration_seconds": seconds,
        }
        self.log_event({"event": f"{name}_finished", **result})
        return result

    async def _sample(self, client: DiscoveryClient, pod: str, start, folder: Path, *, record=None):
        loop = asyncio.get_running_loop()
        offset = (utcnow() - start).total_seconds()
        if offset < 0:
            raise ValueError(
                "Backend timestamp is in the future; synchronize cluster/controller clocks"
            )
        anchor = loop.time()
        elapsed = lambda: offset + loop.time() - anchor
        next_poll = elapsed()
        successful = 0
        stop_reason = "deadline"
        target = (record or {}).get("target_peer")
        backend = (record or {}).get("backend")
        with (folder / "samples.jsonl").open("w") as output:
            while elapsed() < self.config.duration_seconds:
                # A subsequent REST read records the peer store after any known native hit.
                hit = (
                    client.cached_service_lookup_hit(
                        pod,
                        target["peer_id"],
                        record["target_service_id"],
                        start,
                        self.config.duration_seconds,
                    )
                    if target and backend == "service" and self.config.stop_when_found
                    else None
                )
                sample = {"request_started_seconds": elapsed()}
                try:
                    remaining = max(0.001, self.config.duration_seconds - elapsed())
                    peers = await asyncio.wait_for(client.get(pod, "/admin/v1/peers"), remaining)
                    if not isinstance(peers, list) or any(
                        not isinstance(peer, dict)
                        or not {"multiaddr", "origin", "connected"} <= peer.keys()
                        for peer in peers
                    ):
                        raise ValueError(
                            "Admin API must return peers with multiaddr, origin, connected"
                        )
                    sample["peers"] = peers
                except ApiException as error:
                    if error.status in (401, 403):
                        raise
                    sample["error"] = f"HTTP {error.status}: {error.reason}"
                except HTTPError as error:
                    sample["error"] = f"API transport error: {error}"
                except asyncio.TimeoutError:
                    sample["error"] = "REST read exceeded the remaining observation window"
                sample["elapsed_seconds"] = elapsed()
                if "peers" in sample and sample["elapsed_seconds"] <= self.config.duration_seconds:
                    successful += 1
                sample["timestamp"] = utcnow().isoformat()
                output.write(json.dumps(sample) + "\n")
                output.flush()
                if target and self.config.stop_when_found:
                    if hit is not None:
                        stop_reason = "service_lookup_found"
                        break
                    if (
                        backend == "discv5"
                        and sample["elapsed_seconds"] <= self.config.duration_seconds
                    ):
                        identities = set()
                        for entry in sample.get("peers", []):
                            try:
                                identities.add(peer_id(entry["multiaddr"]))
                            except (ValueError, AttributeError):
                                pass
                        if target["peer_id"] in identities:
                            stop_reason = "target_peer_found"
                            break
                next_poll = max(next_poll + self.config.poll_interval_seconds, elapsed())
                delay = min(next_poll, self.config.duration_seconds) - elapsed()
                if delay > 0:
                    await asyncio.sleep(delay)
        outcome = {
            "stop_reason": stop_reason,
            "observed_duration_seconds": min(elapsed(), self.config.duration_seconds),
            "sampling_finished_seconds": elapsed(),
            "observation_stopped_at": utcnow().isoformat(),
        }
        if record is not None:
            record.update(outcome)
        if not successful:
            raise TimeoutError("No successful peer-store samples within the observation window")
        return outcome

    async def _trial(
        self,
        client,
        index,
        backend: Backend,
        entries,
        residents,
        previous_probe_ids,
        target_peer,
        *,
        entry_pod=None,
        target_started_at=None,
        pair_config=None,
        cleanup_after=True,
        validate_residents=True,
        provider_preparation=None,
    ):
        cfg = pair_config or self.config
        name = group_name(backend, f"probe-{index}")
        pod = f"{name}-0"
        folder = Path(self.output_folder) / "trials" / str(index) / backend
        folder.mkdir(parents=True, exist_ok=True)
        record = {
            "trial": index,
            "pod": pod,
            "backend": backend,
            "status": "invalid",
            "duration_seconds": self.config.duration_seconds,
            "target_peer": target_peer,
            "target_service_id": cfg.target_service_id,
            "discovery_entries": entries,
            "entry_pod": entry_pod,
            "target_started_at": target_started_at,
            "admission_mode": self.config.admission_mode,
            "admission_parameters": (
                self.config.admission_parameters if backend == "service" else None
            ),
            "relay_peer_target": self.config.relay_peer_target,
            "max_connections": self.config.max_connections,
            "provider_preparation": provider_preparation or {},
            "log_time_source": "native_json",
        }
        nodes = preserve_evidence(
            build_nodes(self.namespace, cfg, backend, name, 1, entries, role="probe"),
            cfg,
            role="probe",
        )
        try:
            # Start polling before readiness; waiting for a mesh would bias the result.
            async with getattr(self, "_deploy_slots", asyncio.Semaphore(1)):
                client.observe_logs(
                    pod, folder / "evidence.log", container=EVIDENCE_CONTAINER, timestamps=False
                )
                await self.deploy(nodes, wait_for_ready=False)
                start = await client.wait_for_start(pod, backend, self.config.startup_timeout)
            record["backend_started_at"] = start.isoformat()
            if target_started_at is not None:
                record["target_age_at_search_seconds"] = (
                    start - datetime.fromisoformat(target_started_at)
                ).total_seconds()
            record["observation_ends_at"] = (
                start + timedelta(seconds=self.config.duration_seconds)
            ).isoformat()
            initial_probe = (await client.inventory([pod]))[pod]
            record["probe_initial"] = initial_probe
            if initial_probe["restarts"] or initial_probe["peer_id"] in previous_probe_ids:
                raise ValueError("Probe restarted or reused a previous trial's identity")
            previous_probe_ids.add(initial_probe["peer_id"])
            self.log_event({"event": "discovery_started", **record})
            await self._sample(client, pod, start, folder, record=record)

            probe = (await client.inventory([pod]))[pod]
            record["probe"] = probe
            if probe["restarts"] or stable_inventory({pod: probe}) != stable_inventory(
                {pod: initial_probe}
            ):
                raise ValueError("Probe changed identity, image, UID, addresses, or restarted")
            if validate_residents:
                current = await client.inventory(list(residents))
                if stable_inventory(current) != stable_inventory(residents):
                    raise ValueError(
                        "A resident changed identity, restarted, or changed image during the run"
                    )
            record["status"] = "completed"
        except asyncio.CancelledError:
            record["error"] = "Observation cancelled"
            raise
        except Exception as error:
            record["error"] = str(error)
            self.fail_run(f"Discovery {backend} trial {index}: {error}")
            logger.exception("Discovery %s trial %s failed", backend, index)
        finally:
            await client.stop_observing(pod)
            try:
                (folder / "probe.log").write_text(await client.logs(pod))
            except Exception:
                logger.exception("Could not capture %s logs", pod)
            if self.config.capture_debug_logs:
                try:
                    (folder / "probe_debug.log").write_text(
                        await client.logs(pod, container="waku", retain_evidence=False)
                    )
                except Exception:
                    logger.exception("Could not capture %s main-container diagnostics", pod)
                if entry_pod is not None:
                    try:
                        (folder / "entry_point.log").write_text(await client.logs(entry_pod))
                    except Exception:
                        logger.exception("Could not capture %s entry-point logs", entry_pod)
            # A new StatefulSet and process per trial, with no persistent peer store.
            if cleanup_after:
                cleanup = get_cleanup(self.api_client, self.namespace, [nodes.to_dict()])
                try:
                    await asyncio.to_thread(cleanup)
                except Exception as error:
                    record["cleanup_error"] = str(error)
                    record["status"] = "invalid"
                    self.fail_run(f"Discovery {backend} trial {index} cleanup: {error}")
                    logger.exception("Could not clean up %s", name)
            write_json(folder / "trial.json", record)
            self.log_event({"event": "discovery_finished", **record})
        return record

    async def _archive(self, client, pods, folder):
        for pod in pods:
            try:
                path = folder / f"{pod}.log"
                if path.exists():
                    path = folder / f"{pod}.final.log"
                path.write_text(await client.logs(pod))
            except Exception:
                logger.exception("Could not archive setup logs for %s", pod)

    async def _run(self):
        configuration = copy.deepcopy(self.api_client.configuration)
        configuration.retries = 0
        transport = ApiClient(configuration=configuration)
        transport.default_headers.update(self.api_client.default_headers)
        transport.cookie = self.api_client.cookie
        client = DiscoveryClient(
            transport,
            self.namespace,
            request_concurrency=self.config.request_concurrency,
            log_poll_interval=self.config.log_poll_interval_seconds,
        )
        try:
            await self._run_observed(client)
        finally:
            await client.close()
            transport.close()

    async def _run_observed(self, client: DiscoveryClient):
        root = Path(self.output_folder)
        if (root / "ground_truth.json").exists() or (root / "trials").exists():
            raise ValueError("Discovery artifacts already exist; choose a fresh output folder")
        self.log_event("run_start")
        if not self.dry_run:
            created = await asyncio.to_thread(ensure_namespace, self.namespace, self.api_client)
            self.log_event(
                {"event": "namespace_ready", "namespace": self.namespace, "created": created}
            )
            await asyncio.to_thread(
                cleanup_discovery,
                self.namespace,
                self.api_client,
                timeout=self.config.startup_timeout,
            )
            stack = getattr(self, "_stack", None)
            if stack is not None:
                stack.callback(cleanup_discovery, self.namespace, self.api_client)

        def groups(role, count, entries):
            return [
                build_nodes(
                    self.namespace,
                    self.config,
                    backend,
                    group_name(backend, role),
                    count,
                    entries[backend],
                    role="ordinary" if role == "background" else role,
                )
                for backend in BACKENDS
            ]

        await self.deploy([build_service(self.namespace, backend) for backend in BACKENDS])
        bootstrap_sets = groups(
            "bootstrap", self.config.num_bootstrap_nodes, {backend: [] for backend in BACKENDS}
        )
        await self.deploy(bootstrap_sets, timeout=self.config.startup_timeout)
        seed_names = {
            backend: [
                f"{group_name(backend, 'bootstrap')}-{i}"
                for i in range(self.config.num_bootstrap_nodes)
            ]
            for backend in BACKENDS
        }
        if self.dry_run:
            seeds = {
                backend: {
                    pod: {
                        "peer_id": f"<{pod}-identity>",
                        "enr": f"<{pod}-enr>",
                        "multiaddr": f"<{pod}-address>",
                    }
                    for pod in seed_names[backend]
                }
                for backend in BACKENDS
            }
        else:
            seeds = dict(
                zip(
                    BACKENDS,
                    await asyncio.gather(
                        *(client.inventory(seed_names[backend]) for backend in BACKENDS)
                    ),
                )
            )
        initial_entries = {
            backend: [discovery_entry(backend, node) for node in seeds[backend].values()]
            for backend in BACKENDS
        }
        await self.deploy(
            groups("background", self.config.num_nodes, initial_entries),
            timeout=self.config.startup_timeout,
        )
        background_names = {
            backend: [
                f"{group_name(backend, 'background')}-{i}" for i in range(self.config.num_nodes)
            ]
            for backend in BACKENDS
        }
        if self.dry_run:
            background = {
                backend: {
                    pod: {
                        "peer_id": f"<{pod}-identity>",
                        "enr": f"<{pod}-enr>",
                        "multiaddr": f"<{pod}-address>",
                    }
                    for pod in background_names[backend]
                }
                for backend in BACKENDS
            }
        else:
            await self._wait_phase("bootstrap_mesh_warmup", self.config.bootstrap_warmup_seconds)
            background = dict(
                zip(
                    BACKENDS,
                    await asyncio.gather(
                        *(client.inventory(background_names[backend]) for backend in BACKENDS)
                    ),
                )
            )
            if any(node["restarts"] for arm in background.values() for node in arm.values()):
                raise ValueError("A background node restarted during warmup")
            current_seeds = dict(
                zip(
                    BACKENDS,
                    await asyncio.gather(
                        *(client.inventory(seed_names[backend]) for backend in BACKENDS)
                    ),
                )
            )
            if any(
                stable_inventory(seeds[b]) != stable_inventory(current_seeds[b]) for b in BACKENDS
            ):
                raise ValueError("A bootstrap changed identity, image, or restarted during warmup")

        rng = random.Random(self.config.random_seed)
        target_index = rng.randrange(self.config.num_nodes)
        choices = [i for i in range(self.config.num_nodes) if i != target_index] or [target_index]
        searcher_indices = [rng.choice(choices) for _ in range(self.config.num_trials)]
        target_sets = {}
        target_info = {}
        for backend in BACKENDS:
            anchor = background_names[backend][target_index]
            name = group_name(backend, "target")
            entries = [discovery_entry(backend, background[backend][anchor])]
            target_info[backend] = {
                "target_pod": f"{name}-0",
                "target_peer": None,
                "target_entry_point": {"pod": anchor, "entries": entries},
            }
            target_sets[backend] = preserve_evidence(
                build_nodes(self.namespace, self.config, backend, name, 1, entries, role="target"),
                self.config,
                role="target",
            )
        pairs = [
            {
                "trial": index,
                "target_service_id": self.config.target_service_id,
                "target_anchor_index": target_index,
                "searcher_anchor_index": ordinal,
                "backends": {
                    backend: {
                        **target_info[backend],
                        "searcher_entry_point": {
                            "pod": background_names[backend][ordinal],
                            "entries": [
                                discovery_entry(
                                    backend, background[backend][background_names[backend][ordinal]]
                                )
                            ],
                        },
                    }
                    for backend in BACKENDS
                },
            }
            for index, ordinal in enumerate(searcher_indices)
        ]
        setup_logs = root / "setup_logs"
        if not self.dry_run:
            setup_logs.mkdir()
            await self._archive(client, [p for arm in seed_names.values() for p in arm], setup_logs)
            self.log_event("bootstrap_removal_started")
            await asyncio.to_thread(
                get_cleanup(
                    self.api_client, self.namespace, [obj.to_dict() for obj in bootstrap_sets]
                )
            )
            await client.wait_for_absent(
                [p for arm in seed_names.values() for p in arm], self.config.startup_timeout
            )
            self.log_event("bootstrap_removed")
        if self.dry_run:
            await self.deploy(list(target_sets.values()), timeout=self.config.startup_timeout)
            for pair in pairs:
                await self.deploy(
                    [
                        preserve_evidence(
                            build_nodes(
                                self.namespace,
                                self.config,
                                b,
                                group_name(b, f"probe-{pair['trial']}"),
                                1,
                                pair["backends"][b]["searcher_entry_point"]["entries"],
                                role="probe",
                            ),
                            self.config,
                            role="probe",
                        )
                        for b in BACKENDS
                    ],
                    wait_for_ready=False,
                )
            self.log_event("dry_run_done")
            return

        prep = {}
        truth = {
            "execution": "sequential_searchers",
            "num_trials": self.config.num_trials,
            "persistent_targets_per_backend": 1,
            "setup_status": "preparing_target",
            "warmup_seconds": self.config.warmup_seconds,
            "bootstrap_warmup_seconds": self.config.bootstrap_warmup_seconds,
            "search_window_seconds": self.config.duration_seconds,
            "stop_when_found": self.config.stop_when_found,
            "wait_for_service_registration": True,
            "min_remote_registrars": min(self.config.min_remote_registrars, self.config.num_nodes),
            "admission_mode": self.config.admission_mode,
            "admission_parameters": self.config.admission_parameters,
            "max_connections": self.config.max_connections,
            "relay_peer_target": self.config.relay_peer_target,
            "primary_metric": "time_to_discovery_goal_seconds",
            "target_service_id": self.config.target_service_id,
            "generic_service_id": self.config.generic_service_id,
            "random_seed": self.config.random_seed,
            "target_anchor_index": target_index,
            "bootstrap_removed": True,
            "bootstrap_removed_at": utcnow().isoformat(),
            "provider_preparation": prep,
            "pairs": pairs,
            "backends": {
                b: {
                    "bootstrap": seeds[b],
                    "background": background[b],
                    "targets": dict(background[b]),
                }
                for b in BACKENDS
            },
            "measurement": "Fresh searchers find one persistent target; discv5 uses peer-store sightings and service discovery requires the exact service lookup",
            "discv5_baseline": "Provider-ID discovery only; excludes service identification/validation",
            "clock": "Preserved native JSON event timestamps and synchronized controller UTC",
            "interpretation": "Rounds reuse a mature mesh and target; network caches and previous-searcher records persist, so rounds are correlated",
        }
        write_json(root / "ground_truth.json", truth)
        self._deploy_slots = asyncio.Semaphore(2)
        records, started_targets, active_probes = [], set(), set()
        try:

            async def start_target(backend):
                item = target_info[backend]
                pod = item["target_pod"]
                client.observe_logs(
                    pod,
                    setup_logs / f"{pod}.evidence.log",
                    container=EVIDENCE_CONTAINER,
                    timestamps=False,
                )
                started_targets.add(pod)
                await self.deploy([target_sets[backend]], timeout=self.config.startup_timeout)
                start = await client.wait_for_start(pod, backend, self.config.startup_timeout)
                provider = (await client.inventory([pod]))[pod]
                if provider["restarts"]:
                    raise ValueError(f"Target {pod} restarted during preparation")
                item["target_peer"] = {"pod": pod, "peer_id": provider["peer_id"]}
                truth["backends"][backend]["targets"][pod] = provider
                truth["backends"][backend]["target_peer"] = item["target_peer"]
                prep[backend] = {"backend_started_at": start.isoformat()}

            await gather_cancel_on_error(*(start_target(b) for b in BACKENDS))
            for pair in pairs:
                for b in BACKENDS:
                    pair["backends"][b]["target_peer"] = target_info[b]["target_peer"]
            residents = {b: truth["backends"][b]["targets"] for b in BACKENDS}
            identities = [
                n["peer_id"] for arm in [*seeds.values(), *residents.values()] for n in arm.values()
            ]
            if len(identities) != len(set(identities)):
                raise ValueError("Bootstrap, mesh and target identities must be unique")

            async def registration(path):
                result = await client.wait_for_registration(
                    target_info["service"]["target_pod"],
                    self.config.target_service_id,
                    {n["peer_id"] for n in background["service"].values()},
                    self.config.registration_timeout,
                    path,
                    minimum_registrars=truth["min_remote_registrars"],
                    require_current=True,
                )
                fresh = {
                    r["registrar_id"]
                    for r in result.get("registrars", [result])
                    if 0
                    <= (utcnow() - datetime.fromisoformat(r["accepted_at"])).total_seconds()
                    < 900
                }
                if len(fresh) < truth["min_remote_registrars"]:
                    raise ValueError("Target service has no sufficiently fresh remote registration")
                return result

            async def prepare_service():
                reg = await registration(setup_logs / "initial_registration.log")
                truth["provider_registration"] = reg
                start = datetime.fromisoformat(prep["service"]["backend_started_at"])
                accepted = datetime.fromisoformat(reg["accepted_at"])
                if accepted < start:
                    raise ValueError("Registration predates target startup")
                prep["service"].update(
                    accepted_at=reg["accepted_at"],
                    registration_seconds=(accepted - start).total_seconds(),
                    placement_ready_seconds=(
                        datetime.fromisoformat(reg.get("ready_at", reg["accepted_at"])) - start
                    ).total_seconds(),
                )
                await client.stop_observing(target_info["service"]["target_pod"])

            truth["setup_status"] = "warming_target_network"
            write_json(root / "ground_truth.json", truth)
            warmup, _ = await gather_cancel_on_error(
                self._wait_phase(
                    "target_network_warmup",
                    max(self.config.warmup_seconds, self.config.target_settle_seconds),
                ),
                prepare_service(),
            )
            truth["target_network_warmup"] = warmup
            await asyncio.gather(*(client.stop_observing(p) for p in started_targets))
            current = dict(
                zip(
                    BACKENDS,
                    await asyncio.gather(*(client.inventory(list(residents[b])) for b in BACKENDS)),
                )
            )
            if any(
                stable_inventory(current[b]) != stable_inventory(residents[b]) for b in BACKENDS
            ):
                raise ValueError("A mesh node or target changed during the warmup")
            truth["setup_status"] = "ready"
            write_json(root / "ground_truth.json", truth)
            previous_probe_ids = set(identities)
            for pair in pairs:
                index = pair["trial"]
                self.log_event({"event": "search_round_preparing", "trial": index})
                pair["provider_registration_at_search"] = await registration(
                    setup_logs / f"registration_before_round_{index}.log"
                )
                targets_now = await asyncio.gather(
                    *(client.inventory([target_info[b]["target_pod"]]) for b in BACKENDS)
                )
                for b, inventory in zip(BACKENDS, targets_now):
                    pod = target_info[b]["target_pod"]
                    if stable_inventory(inventory) != stable_inventory({pod: residents[b][pod]}):
                        raise ValueError("Persistent target changed between search rounds")
                active_probes = {group_name(b, f"probe-{index}") for b in BACKENDS}
                write_json(root / "ground_truth.json", truth)
                results = await gather_cancel_on_error(
                    *(
                        self._trial(
                            client,
                            index,
                            b,
                            pair["backends"][b]["searcher_entry_point"]["entries"],
                            residents[b],
                            previous_probe_ids,
                            target_info[b]["target_peer"],
                            entry_pod=pair["backends"][b]["searcher_entry_point"]["pod"],
                            target_started_at=prep[b]["backend_started_at"],
                            cleanup_after=True,
                            validate_residents=False,
                            provider_preparation=dict(prep[b]),
                        )
                        for b in BACKENDS
                    )
                )
                records.extend(results)
                if any(r.get("cleanup_error") for r in results):
                    raise RuntimeError("Searcher cleanup failed; no replacement was started")
                await client.wait_for_absent(
                    [r["pod"] for r in results], self.config.startup_timeout
                )
                active_probes.clear()
                pair["status"] = "completed"
                self.log_event(
                    {
                        "event": "search_round_finished",
                        "trial": index,
                        "outcomes": {
                            r["backend"]: r.get("stop_reason", r["status"]) for r in results
                        },
                    }
                )
            final = dict(
                zip(
                    BACKENDS,
                    await asyncio.gather(*(client.inventory(list(residents[b])) for b in BACKENDS)),
                )
            )
            truth["resident_stability"] = {
                b: stable_inventory(final[b]) == stable_inventory(residents[b]) for b in BACKENDS
            }
            for record in records:
                if not truth["resident_stability"][record["backend"]]:
                    record.update(
                        status="invalid", error="A mesh node or target changed during the run"
                    )
                    self.fail_run(f"Discovery {record['backend']} resident instability")
                write_json(
                    root / "trials" / str(record["trial"]) / record["backend"] / "trial.json",
                    record,
                )
            truth["setup_status"] = "completed"
            self.log_event("internal_run_finished")
        except asyncio.CancelledError:
            truth.update(setup_status="cancelled", setup_error="Experiment cancelled")
            raise
        except Exception as error:
            truth.update(setup_status="failed", setup_error=str(error))
            raise
        finally:
            await asyncio.gather(*(client.stop_observing(p) for p in started_targets))
            await self._archive(client, sorted(started_targets), setup_logs)
            members = [obj.to_dict() for obj in target_sets.values()] + [
                {"kind": "StatefulSet", "metadata": {"name": name}}
                for name in sorted(active_probes)
            ]
            try:
                await asyncio.to_thread(get_cleanup(self.api_client, self.namespace, members))
            except Exception as error:
                truth["cleanup_error"] = str(error)
                self.fail_run(f"Discovery target/searcher cleanup: {error}")
            write_json(root / "ground_truth.json", truth)
