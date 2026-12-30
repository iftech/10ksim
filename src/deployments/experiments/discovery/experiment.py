"""Measure time for fresh Delivery nodes to learn a designated resident peer."""

import asyncio
import logging
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import timedelta

from src.deployments.core.k8s_cleanup import get_cleanup
from src.deployments.experiments.base_experiment import BaseExperiment
from src.deployments.registry import experiment
from src.deployments.utils.async_utils import gather_cancel_on_error
from src.deployments.waku.builders.targeted import NETWORK, participant
from src.deployments.waku.discovery.client import stable_inventory
from src.deployments.waku.discovery.config import BACKENDS
from src.deployments.waku.discovery.network import (
    deploy_bootstraps,
    discovery_entry,
    pod_names,
    prepare_namespace,
    track_status,
    write_json,
)
from src.deployments.waku.discovery.target_client import TargetClient, utcnow

from .config import ExpConfig
from .searcher import run_searcher, trial_record
from .targets import Targets, ground_truth, plan_searches


async def inventories(client, names, dry_run=False):
    results = await gather_cancel_on_error(
        *(client.inventory(list(names[b]), dry_run=dry_run) for b in BACKENDS)
    )
    return dict(zip(BACKENDS, results))


async def check_stability(client, baseline):
    current = await inventories(client, baseline)
    return {b: stable_inventory(current[b]) == stable_inventory(baseline[b]) for b in BACKENDS}


def group_pods(groups):
    return {b: pod_names(group) for b, group in groups.items()}


logger = logging.getLogger(__name__)


@dataclass
class SearchRun:
    """State shared by sequential rounds on the same pair of networks."""

    targets: Targets
    truth: dict
    used_ids: set[str] = field(default_factory=set)
    active_probes: set[str] = field(default_factory=set)

    @property
    def residents(self):
        return {b: self.truth["backends"][b]["targets"] for b in BACKENDS}


@experiment(name="discovery")
class DiscoveryExperiment(BaseExperiment[ExpConfig]):
    """Compare fresh searchers on mature meshes with one persistent target each."""

    post_run_analysis = "src.analysis.post_run.discovery.targeted:run_discovery_analysis"

    async def _run(self):
        root = self.output_folder
        if (root / "ground_truth.json").exists() or (root / "trials").exists():
            raise ValueError("Discovery artifacts already exist; choose a fresh output folder")
        self.log_event("run_start")
        async with self._client() as client:
            await prepare_namespace(self, NETWORK)
            bootstraps = await deploy_bootstraps(self, NETWORK)
            seeds = await inventories(client, group_pods(bootstraps), self.dry_run)
            background = await self._deploy_mesh(client, seeds)
            info, pairs = plan_searches(self.config, background)
            targets = Targets(self, client, info)
            if self.dry_run:
                return await self._preview_searches(targets, pairs)

            await self._remove_bootstraps(client, bootstraps, targets.logs)
            truth = ground_truth(self.config, seeds, background, pairs)
            await self._measure_searches(client, SearchRun(targets, truth))

    async def _deploy_mesh(self, client, seeds):
        groups = {
            b: NETWORK.nodes(
                self.namespace,
                self.config,
                b,
                "background",
                self.config.num_nodes,
                [discovery_entry(b, node) for node in seeds[b].values()],
            )
            for b in BACKENDS
        }
        await self.deploy(list(groups.values()), timeout=self.config.startup_timeout)
        if self.dry_run:
            return await inventories(client, group_pods(groups), dry_run=True)
        await self._wait_phase("bootstrap_mesh_warmup", self.config.bootstrap_warmup_seconds)
        background = await inventories(client, group_pods(groups))
        if any(node["restarts"] for arm in background.values() for node in arm.values()):
            raise ValueError("A background node restarted during warmup")
        if not all((await check_stability(client, seeds)).values()):
            raise ValueError("A bootstrap changed identity, image, or restarted during warmup")
        return background

    async def _remove_bootstraps(self, client, groups, logs):
        pods = [pod for names in group_pods(groups).values() for pod in names]
        logs.mkdir()
        await self._archive(client, pods, logs)
        self.log_event("bootstrap_removal_started")
        await asyncio.to_thread(
            get_cleanup(self.api_client, self.namespace, [g.to_dict() for g in groups.values()])
        )
        await client.wait_for_absent(pods, self.config.startup_timeout)
        self.log_event("bootstrap_removed")

    async def _preview_searches(self, targets, pairs):
        await self.deploy(list(targets.groups.values()), timeout=self.config.startup_timeout)
        for pair in pairs:
            probes = [
                participant(
                    self.namespace,
                    self.config,
                    b,
                    pair["backends"][b]["searcher_entry_point"]["entries"],
                    pair["trial"],
                )
                for b in BACKENDS
            ]
            await self.deploy(probes, wait_for_ready=False)
        self.log_event("dry_run_done")

    async def _measure_searches(self, client, run: SearchRun):
        truth = run.truth
        root = self.output_folder
        write_json(root / "ground_truth.json", truth)
        records = []
        try:
            with track_status(truth):
                run.used_ids = await run.targets.deploy(truth)
                await self._warm_up(client, run)
                for pair in truth["pairs"]:
                    results = await self._search_round(client, run, pair)
                    records.extend(results)
                await self._validate_results(client, truth, run.residents, records)
                truth["setup_status"] = "completed"
                self.log_event("internal_run_finished")
        finally:
            await self._cleanup_searches(client, run)

    async def _warm_up(self, client, run: SearchRun):
        targets, truth = run.targets, run.truth
        root = self.output_folder
        truth["setup_status"] = "warming_target_network"
        write_json(root / "ground_truth.json", truth)
        warmup, _ = await gather_cancel_on_error(
            self._wait_phase(
                "target_network_warmup",
                max(self.config.warmup_seconds, self.config.target_settle_seconds),
            ),
            targets.prepare_service(truth),
        )
        truth["target_network_warmup"] = warmup
        await targets.stop_observers()
        if not all((await check_stability(client, run.residents)).values()):
            raise ValueError("A mesh node or target changed during the warmup")
        truth["setup_status"] = "ready"
        write_json(root / "ground_truth.json", truth)

    async def _search_round(self, client, run: SearchRun, pair):
        targets, truth = run.targets, run.truth
        index = pair["trial"]
        self.log_event({"event": "search_round_preparing", "trial": index})
        pair["provider_registration_at_search"] = await targets.registration(
            truth,
            f"registration_before_round_{index}.log",
            window_seconds=self.config.duration_seconds,
        )
        await targets.verify(run.residents)
        run.active_probes.update(NETWORK.name(b, f"probe-{index}") for b in BACKENDS)
        write_json(self.output_folder / "ground_truth.json", truth)
        trials = [
            trial_record(self.config, pair, b, truth["provider_preparation"][b]) for b in BACKENDS
        ]
        results = await gather_cancel_on_error(
            *(run_searcher(self, client, record, run.used_ids) for record in trials)
        )
        if any(r.get("cleanup_error") for r in results):
            raise RuntimeError("Searcher cleanup failed; no replacement was started")
        await client.wait_for_absent([r["pod"] for r in results], self.config.startup_timeout)
        run.active_probes.clear()
        pair["status"] = "completed"
        self.log_event(
            {
                "event": "search_round_finished",
                "trial": index,
                "outcomes": {r["backend"]: r.get("stop_reason", r["status"]) for r in results},
            }
        )
        return results

    async def _validate_results(self, client, truth, residents, records):
        root = self.output_folder
        truth["resident_stability"] = await check_stability(client, residents)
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

    async def _cleanup_searches(self, client, run: SearchRun):
        targets, truth = run.targets, run.truth
        root = self.output_folder
        await targets.stop_observers()
        await self._archive(client, sorted(targets.started), targets.logs)
        members = [obj.to_dict() for obj in targets.groups.values()] + [
            {"kind": "StatefulSet", "metadata": {"name": name}}
            for name in sorted(run.active_probes)
        ]
        try:
            await asyncio.to_thread(get_cleanup(self.api_client, self.namespace, members))
        except Exception as error:
            truth["cleanup_error"] = str(error)
            self.fail_run(f"Discovery target/searcher cleanup: {error}")
        write_json(root / "ground_truth.json", truth)

    async def _archive(self, client, pods, folder):
        for pod in pods:
            try:
                path = folder / f"{pod}.log"
                if path.exists():
                    path = folder / f"{pod}.final.log"
                path.write_text(await client.logs(pod))
            except Exception:
                logger.exception("Could not archive setup logs for %s", pod)

    async def _wait_phase(self, name: str, seconds: float) -> dict:
        started = utcnow()
        self.log_event(
            {
                "event": f"{name}_started",
                "duration_seconds": seconds,
                "ready_at": (started + timedelta(seconds=seconds)).isoformat(),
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

    @asynccontextmanager
    async def _client(self):
        client = TargetClient(
            self.api_client,
            self.namespace,
            request_concurrency=self.config.request_concurrency,
            log_poll_interval=self.config.log_poll_interval_seconds,
        )
        try:
            yield client
        finally:
            await client.close()
