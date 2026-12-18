"""Select paired seeds, start persistent targets and verify remote registration."""

import asyncio
import random
from datetime import datetime
from pathlib import Path

from src.deployments.utils.async_utils import gather_cancel_on_error
from src.deployments.waku.builders.targeted import NETWORK, participant
from src.deployments.waku.discovery.client import stable_inventory
from src.deployments.waku.discovery.config import BACKENDS
from src.deployments.waku.discovery.network import discovery_entry
from src.deployments.waku.discovery.registration import ADVERT_TTL_SECONDS
from src.deployments.waku.discovery.target_client import utcnow


def entry_point(background, backend, ordinal):
    pod = f"{NETWORK.name(backend,'background')}-{ordinal}"
    return {"pod": pod, "entries": [discovery_entry(backend, background[backend][pod])]}


def plan_searches(config, background):
    rng = random.Random(config.random_seed)
    target_index = rng.randrange(config.num_nodes)
    choices = [i for i in range(config.num_nodes) if i != target_index] or [target_index]
    searcher_indices = [rng.choice(choices) for _ in range(config.num_trials)]

    targets = {
        b: {
            "target_pod": f"{NETWORK.name(b,'target')}-0",
            "target_peer": None,
            "target_entry_point": entry_point(background, b, target_index),
        }
        for b in BACKENDS
    }
    pairs = []
    for index, ordinal in enumerate(searcher_indices):
        arms = {
            b: {**targets[b], "searcher_entry_point": entry_point(background, b, ordinal)}
            for b in BACKENDS
        }
        pairs.append(
            {
                "trial": index,
                "target_service_id": config.target_service_id,
                "target_anchor_index": target_index,
                "searcher_anchor_index": ordinal,
                "backends": arms,
            }
        )
    return targets, pairs


class Targets:
    def __init__(self, exp, client, info):
        self.exp = exp
        self.client = client
        self.config = exp.config
        self.info = info
        self.logs = Path(exp.output_folder) / "setup_logs"
        self.started = set()
        self.groups = {
            b: participant(exp.namespace, self.config, b, info[b]["target_entry_point"]["entries"])
            for b in BACKENDS
        }

    async def deploy(self, truth):
        await gather_cancel_on_error(*(self._start(b, truth) for b in BACKENDS))
        for pair in truth["pairs"]:
            for b in BACKENDS:
                pair["backends"][b]["target_peer"] = self.info[b]["target_peer"]
        identities = [
            node["peer_id"]
            for arm in truth["backends"].values()
            for role in ("bootstrap", "targets")
            for node in arm[role].values()
        ]
        if len(identities) != len(set(identities)):
            raise ValueError("Bootstrap, mesh and target identities must be unique")
        return set(identities)

    async def _start(self, backend, truth):
        item = self.info[backend]
        pod = item["target_pod"]
        self.client.observe_logs(
            pod,
            self.logs / f"{pod}.evidence.log",
        )
        self.started.add(pod)
        await self.exp.deploy([self.groups[backend]], timeout=self.config.startup_timeout)
        start = await self.client.wait_for_start(pod, backend, self.config.startup_timeout)
        provider = (await self.client.inventory([pod]))[pod]
        if provider["restarts"]:
            raise ValueError(f"Target {pod} restarted during preparation")
        item["target_peer"] = {"pod": pod, "peer_id": provider["peer_id"]}
        truth["backends"][backend]["targets"][pod] = provider
        truth["backends"][backend]["target_peer"] = item["target_peer"]
        truth["provider_preparation"][backend] = {"backend_started_at": start.isoformat()}

    async def registration(self, truth, filename):
        background = truth["backends"]["service"]["background"]
        result = await self.client.wait_for_registration(
            self.info["service"]["target_pod"],
            self.config.target_service_id,
            {n["peer_id"] for n in background.values()},
            self.config.registration_timeout,
            self.logs / filename,
            minimum_registrars=truth["min_remote_registrars"],
        )
        fresh = {
            r["registrar_id"]
            for r in result.get("registrars", [result])
            if 0
            <= (utcnow() - datetime.fromisoformat(r["accepted_at"])).total_seconds()
            < ADVERT_TTL_SECONDS
        }
        if len(fresh) < truth["min_remote_registrars"]:
            raise ValueError("Target service has no sufficiently fresh remote registration")
        return result

    async def prepare_service(self, truth):
        prep = truth["provider_preparation"]
        reg = await self.registration(truth, "initial_registration.log")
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
        await self.client.stop_observing(self.info["service"]["target_pod"])

    async def verify(self, residents):
        targets_now = await asyncio.gather(
            *(self.client.inventory([self.info[b]["target_pod"]]) for b in BACKENDS)
        )
        for b, inventory in zip(BACKENDS, targets_now):
            pod = self.info[b]["target_pod"]
            if stable_inventory(inventory) != stable_inventory({pod: residents[b][pod]}):
                raise ValueError("Persistent target changed between search rounds")

    async def stop_observers(self):
        await asyncio.gather(*(self.client.stop_observing(p) for p in self.started))


def ground_truth(config, seeds, background, pairs):
    return {
        "execution": "sequential_searchers",
        "num_trials": config.num_trials,
        "persistent_targets_per_backend": 1,
        "setup_status": "preparing_target",
        "warmup_seconds": config.warmup_seconds,
        "bootstrap_warmup_seconds": config.bootstrap_warmup_seconds,
        "search_window_seconds": config.duration_seconds,
        "stop_when_found": config.stop_when_found,
        "wait_for_service_registration": True,
        "min_remote_registrars": min(config.min_remote_registrars, config.num_nodes),
        "admission_mode": config.admission_mode,
        "admission_parameters": config.admission_parameters,
        "max_connections": config.max_connections,
        "relay_peer_target": config.relay_peer_target,
        "primary_metric": "time_to_discovery_goal_seconds",
        "target_service_id": config.target_service_id,
        "generic_service_id": config.generic_service_id,
        "random_seed": config.random_seed,
        "target_anchor_index": pairs[0]["target_anchor_index"],
        "bootstrap_removed": True,
        "bootstrap_removed_at": utcnow().isoformat(),
        "provider_preparation": {},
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
