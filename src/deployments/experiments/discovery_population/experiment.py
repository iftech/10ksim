"""Observe all residents from the moment their discovery protocol starts."""

import asyncio
import json
from contextlib import asynccontextmanager

from src.deployments.experiments.base_experiment import BaseExperiment
from src.deployments.registry import experiment
from src.deployments.waku.builders.discovery import DiscoveryBuilder
from src.deployments.waku.builders.population import add_collector
from src.deployments.waku.discovery.client import stable_inventory
from src.deployments.waku.discovery.config import BACKENDS
from src.deployments.waku.discovery.exports import PopulationExports
from src.deployments.waku.discovery.network import (
    deploy_bootstraps,
    discovery_entry,
    pod_names,
    prepare_namespace,
)
from src.deployments.waku.discovery.sampler import PopulationClient

from .config import ExpConfig

NETWORK = DiscoveryBuilder(app="delivery-discovery-population", prefix="discovery-population")


@experiment(name="discovery-population")
class DiscoveryPopulationExperiment(BaseExperiment[ExpConfig]):
    """Compare two isolated networks with a local sampler on each resident."""

    post_run_analysis = "src.analysis.post_run.discovery.population:run_population_analysis"

    def _wait_until_clear(self, namespace: str, skip_check: bool):
        # prepare_namespace already cleared this experiment's resources only.
        self.log_event({"event": "scoped_namespace_ready", "namespace": namespace})

    async def _run(self):
        self._check_output_folder()
        await prepare_namespace(self, NETWORK)
        async with self._record_run() as (client, truth):
            bootstraps = await deploy_bootstraps(self, NETWORK)
            residents = await self._build_residents(client, bootstraps, truth)
            await self._deploy_residents(residents)
            if self.dry_run:
                self.log_event("dry_run_done")
                return
            await self._measure(client, truth)
            await self._validate_population(client, truth)
            self.log_event("population_observation_finished")

    def _check_output_folder(self):
        if any(
            (self.output_folder / entry).exists()
            for entry in ("ground_truth.json", "samples", "nodes")
        ):
            raise ValueError("Population artifacts already exist. Choose a fresh output folder.")

    @asynccontextmanager
    async def _record_run(self):
        truth = self._ground_truth()
        client = PopulationClient(
            self.api_client, self.namespace, request_concurrency=self.config.request_concurrency
        )
        try:
            yield client, truth
            truth["setup_status"] = "completed"
        except asyncio.CancelledError:
            truth.update(setup_status="cancelled", setup_error="Experiment cancelled")
            raise
        except Exception as error:
            truth.update(setup_status="failed", setup_error=str(error))
            raise
        finally:
            await client.close()
            if not self.dry_run:
                self._save_inventory(truth)

    async def _build_residents(self, client, bootstraps, truth):
        groups = []
        for backend, bootstrap in bootstraps.items():
            seeds = await client.inventory(pod_names(bootstrap), dry_run=self.dry_run)
            if any(node.get("restarts") for node in seeds.values()):
                raise ValueError("Bootstrap restarted before resident deployment")
            entries = [discovery_entry(backend, node) for node in seeds.values()]
            group = NETWORK.nodes(
                self.namespace, self.config, backend, "residents", self.config.num_nodes, entries
            )
            groups.append(add_collector(group, self.config, backend))
            truth["backends"][backend] = {
                "bootstrap": seeds,
                "residents": {},
                "pods": pod_names(group),
            }
        return groups

    async def _deploy_residents(self, groups):
        # Sampler readiness signals a complete export. Start tracking pods immediately.
        await self.deploy(groups, wait_for_ready=False, timeout=self.config.startup_timeout)

    async def _measure(self, client, truth):
        truth["setup_status"] = "observing"
        self._save_inventory(truth)
        self.log_event(
            {"event": "population_observation_started", "nodes_per_backend": self.config.num_nodes}
        )
        await PopulationExports(self, client, truth["backends"]).collect(NETWORK.app)

    def _save_inventory(self, truth):
        (self.output_folder / "ground_truth.json").write_text(json.dumps(truth, indent=2) + "\n")

    async def _validate_population(self, client, truth):
        identities = []
        for backend in BACKENDS:
            arm = truth["backends"][backend]
            seeds = arm["bootstrap"]
            final = await client.inventory(list(seeds))
            arm["bootstrap_final"] = final
            if stable_inventory(final) != stable_inventory(seeds):
                self.fail_run(f"{backend} bootstrap changed during population observation")
            identities.extend(node["peer_id"] for node in seeds.values())
            identities.extend(node["peer_id"] for node in arm["residents"].values())
        truth["identities_unique"] = len(identities) == len(set(identities))
        if not truth["identities_unique"]:
            self.fail_run("Population participants have duplicate peer identities")

    def _ground_truth(self):
        return {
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
