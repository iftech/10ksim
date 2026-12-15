"""Offline analysis of paired searches in the two isolated discovery networks."""

import json
import statistics
from datetime import datetime
from pathlib import Path

import numpy as np

from src.analysis.plotting.discovery.targeted import (
    CHECKPOINTS_SECONDS,
    plot_pair_latencies,
    plot_target_peer,
)
from src.deployments.waku.builders.targeted import NETWORK
from src.deployments.waku.discovery.config import BACKENDS

from . import save_csv
from .targeted_resources import (
    resource_columns,
    resource_summary,
    searcher_resources,
    snapshot_summary,
)
from .trials import (
    connectivity_diagnostics,
    observation_duration,
    summarize_service_lookup,
    summarize_trial,
)


def latency_summary(trials: list[dict], metric: str, deadline: float | None = None) -> dict:
    selected = [
        trial[metric]
        for trial in trials
        if trial.get(metric, {}).get("available")
        and (deadline is None or trial["duration_seconds"] >= deadline)
    ]
    times = [
        measurement["seconds"]
        for measurement in selected
        if measurement["found"] and (deadline is None or measurement["seconds"] <= deadline)
    ]
    return {
        "valid_trials": len(selected),
        "found": len(times),
        "not_found": len(selected) - len(times),
        "unavailable_trials": len(trials) - len(selected),
        "success_rate": len(times) / len(selected) if selected else None,
        "median_seconds_among_found": statistics.median(times) if times else None,
        "min_seconds_among_found": min(times) if times else None,
        "max_seconds_among_found": max(times) if times else None,
        **{
            f"p{p}_seconds_among_found": float(np.percentile(times, p)) if times else None
            for p in (10, 25, 75, 90)
        },
    }


def aggregate(trials: list[dict]) -> dict:
    valid = [trial for trial in trials if trial["valid"]]
    thresholds = {}
    for name in ("k", "50_percent", "90_percent", "100_percent"):
        times = [
            trial["thresholds"][name]["seconds"]
            for trial in valid
            if trial["thresholds"][name]["reached"]
        ]
        thresholds[name] = {
            "valid_trials": len(valid),
            "reached": len(times),
            "not_reached": sum(
                trial["thresholds"][name]["attainable"] and not trial["thresholds"][name]["reached"]
                for trial in valid
            ),
            "unattainable": sum(not trial["thresholds"][name]["attainable"] for trial in valid),
            "median_seconds_among_reached": statistics.median(times) if times else None,
            "min_seconds_among_reached": min(times) if times else None,
            "max_seconds_among_reached": max(times) if times else None,
        }
    return {
        "valid_trials": len(valid),
        "invalid_trials": len(trials) - len(valid),
        "thresholds": thresholds,
        "target_peer": latency_summary(valid, "target_peer"),
        "service_lookup": latency_summary(valid, "service_lookup"),
        "discovery_goal": latency_summary(valid, "discovery_goal"),
        "checkpoints": {
            str(seconds): {
                metric: latency_summary(valid, metric, deadline=seconds)
                for metric in ("target_peer", "service_lookup", "discovery_goal")
            }
            for seconds in CHECKPOINTS_SECONDS
        },
        "median_final_coverage": (
            statistics.median(trial["final_coverage"] for trial in valid) if valid else None
        ),
    }


def compare_pair(index: int, trials: list[dict]) -> dict:
    arms = {trial["backend"]: trial for trial in trials if trial["trial"] == index}
    valid = all(backend in arms and arms[backend]["valid"] for backend in BACKENDS)
    timing = all(backend in arms and "backend_started_at" in arms[backend] for backend in BACKENDS)
    starts = (
        {
            backend: datetime.fromisoformat(arms[backend]["backend_started_at"]).timestamp()
            for backend in BACKENDS
        }
        if timing
        else {}
    )
    thresholds = {}
    for name in ("k", "50_percent", "90_percent", "100_percent"):
        times = {
            backend: arms[backend]["thresholds"][name]["seconds"] if backend in arms else None
            for backend in BACKENDS
        }
        comparable = valid and all(time is not None for time in times.values())
        thresholds[name] = {
            "seconds": times,
            "service_minus_discv5_seconds": (
                times["service"] - times["discv5"] if comparable else None
            ),
        }
    target_times = {
        backend: arms[backend].get("target_peer", {}).get("seconds") if backend in arms else None
        for backend in BACKENDS
    }
    target_comparable = valid and all(time is not None for time in target_times.values())
    return {
        "trial": index,
        "valid": valid,
        "invalid_backends": [
            backend for backend in BACKENDS if backend not in arms or not arms[backend]["valid"]
        ],
        "startup_skew_seconds": abs(starts["service"] - starts["discv5"]) if timing else None,
        "observation_overlap_seconds": (
            max(
                0,
                min(starts[backend] + observation_duration(arms[backend]) for backend in BACKENDS)
                - max(starts.values()),
            )
            if timing
            else None
        ),
        "thresholds": thresholds,
        "target_peer_seconds": target_times,
        "target_peer_service_minus_discv5_seconds": (
            target_times["service"] - target_times["discv5"] if target_comparable else None
        ),
        "service_minus_discv5_final_coverage": (
            arms["service"]["final_coverage"] - arms["discv5"]["final_coverage"] if valid else None
        ),
    }


def comparison_rows(backends: dict) -> list[dict]:
    rows = []
    for backend, result in backends.items():
        aggregate = result["aggregate"]
        row = {
            "backend": backend,
            "pairs": result.get(
                "pair_count", aggregate["valid_trials"] + aggregate["invalid_trials"]
            ),
            "targets": result["target_count"],
            "valid_trials": aggregate["valid_trials"],
            "invalid_trials": aggregate["invalid_trials"],
            "median_final_coverage": aggregate["median_final_coverage"],
            "target_peer_id": (result.get("target_peer") or {}).get("peer_id"),
            "admission_mode": result.get("admission_mode"),
            "safety_param": (result.get("admission_parameters") or {}).get("safety_param"),
            "ip_sim_coefficient": (result.get("admission_parameters") or {}).get(
                "ip_sim_coefficient"
            ),
            "registration_seconds": result.get("provider_preparation", {}).get(
                "registration_seconds"
            ),
            "placement_ready_seconds": result.get("provider_preparation", {}).get(
                "placement_ready_seconds"
            ),
            "target_settle_seconds": result.get("provider_preparation", {}).get("settle_seconds"),
            "median_target_age_at_search_seconds": result.get(
                "median_target_age_at_search_seconds"
            ),
        }
        for key, value in aggregate["target_peer"].items():
            row[f"target_peer_{key}"] = value
        for key, value in aggregate["service_lookup"].items():
            row[f"service_lookup_{key}"] = value
        for key, value in aggregate["discovery_goal"].items():
            row[f"discovery_goal_{key}"] = value
        for seconds, checkpoint in aggregate["checkpoints"].items():
            for metric, checkpoint_result in checkpoint.items():
                for key in (
                    "valid_trials",
                    "found",
                    "not_found",
                    "unavailable_trials",
                    "success_rate",
                ):
                    row[f"{metric}_by_{seconds}_seconds_{key}"] = checkpoint_result[key]
        for name, threshold in aggregate["thresholds"].items():
            for key in ("median_seconds_among_reached", "reached", "not_reached", "unattainable"):
                row[f"{name}_{key}"] = threshold[key]
        row.update(resource_columns(result))
        rows.append(row)
    return rows


def write_pair_results(trials: list[dict], destination: Path) -> None:
    rows = []
    for trial in trials:
        target = trial.get("target_peer", {})
        service = trial.get("service_lookup", {})
        goal = trial.get("discovery_goal", {})
        prep = trial.get("provider_preparation", {})
        rows.append(
            {
                "pair": trial["trial"],
                "backend": trial["backend"],
                "valid": trial["valid"],
                "error": trial.get("error"),
                "searcher_pod": trial["pod"],
                "target_pod": target.get("pod"),
                "target_peer_id": target.get("peer_id"),
                "target_service_id": trial.get("target_service_id"),
                "entry_pod": trial.get("entry_pod"),
                "duration_seconds": trial["duration_seconds"],
                "observed_duration_seconds": observation_duration(trial),
                "polling_started_seconds": trial.get("polling_started_seconds"),
                "clock_offset_seconds": trial.get("clock_offset_seconds"),
                "clock_round_trip_seconds": trial.get("clock_round_trip_seconds"),
                "stop_reason": trial.get("stop_reason"),
                "discovery_goal_kind": trial.get("discovery_goal_kind"),
                "discovery_goal_available": goal.get("available"),
                "discovery_goal_found": goal.get("found"),
                "discovery_goal_seconds": goal.get("seconds"),
                "discovery_goal_timeout": goal.get("censored"),
                "target_age_at_search_seconds": trial.get("target_age_at_search_seconds"),
                "registration_seconds": prep.get("registration_seconds"),
                "placement_ready_seconds": prep.get("placement_ready_seconds"),
                "target_available": target.get("available"),
                "target_found": target.get("found"),
                "target_seconds": target.get("seconds"),
                "target_timeout": target.get("censored"),
                "target_origin": target.get("origin_at_first_observation"),
                "target_connected_seconds": target.get("connected_seconds"),
                "service_lookup_available": service.get("available"),
                "service_lookup_found": service.get("found"),
                "service_lookup_seconds": service.get("seconds"),
                "service_lookup_timeout": service.get("censored"),
            }
        )
    save_csv(destination, rows)


def _resident_ids(truth):
    if set(truth.get("backends", {})) != set(BACKENDS):
        raise ValueError("Ground truth must include both discv5 and service discovery networks")
    targets = {
        backend: {node["peer_id"] for node in truth["backends"][backend]["targets"].values()}
        for backend in BACKENDS
    }
    identities = [
        node["peer_id"]
        for arm in truth["backends"].values()
        for role in ("targets", "bootstrap")
        for node in arm[role].values()
    ]
    if any(not arm for arm in targets.values()) or len(set(identities)) != len(identities):
        raise ValueError("Both networks need nonempty targets and unique, separate peer identities")
    return targets


def _read_trial(root, config, truth, targets, index, backend, plan):
    folder = root / "trials" / str(index) / backend
    record_path = folder / "trial.json"
    record = (
        json.loads(record_path.read_text())
        if record_path.exists()
        else {
            "trial": index,
            "backend": backend,
            "status": "invalid",
            "pod": f"{NETWORK.name(backend, f'probe-{index}')}-0",
            "duration_seconds": config.duration_seconds,
            "error": "Missing trial artifact",
        }
    )
    if record["backend"] != backend or record["trial"] != index:
        raise ValueError(f"Trial/backend mismatch in {record_path}")
    path = folder / "samples.jsonl"
    samples = [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []
    target_peer = (
        plan["backends"][backend]["target_peer"]
        if plan
        else truth["backends"][backend].get("target_peer")
    )
    service_id = plan["target_service_id"] if plan else truth.get("target_service_id")
    if (
        truth.get("execution") in ("concurrent_pairs", "sequential_searchers")
        and truth.get("setup_status") != "completed"
    ):
        record.update(
            status="invalid",
            error=truth.get("setup_error", "Batch stability was not confirmed"),
        )
    trial = summarize_trial(
        record,
        samples,
        targets[backend],
        config.useful_peers,
        target_peer=target_peer,
    )
    log_path = folder / "probe.log"
    logs = log_path.read_text() if log_path.exists() else None
    trial["service_lookup"] = summarize_service_lookup(
        trial,
        logs,
        target_peer,
        service_id,
    )
    trial["discovery_goal_kind"] = "service_lookup" if backend == "service" else "target_peer"
    trial["discovery_goal"] = trial[trial["discovery_goal_kind"]]
    entry_log = folder / "entry_point.log"
    debug_path = folder / "probe_debug.log"
    trial["connectivity"] = {
        "searcher": connectivity_diagnostics(
            (
                debug_path.read_text()
                if debug_path.exists()
                else (None if record.get("log_time_source") == "native_json" else logs)
            ),
            trial,
            truth.get("relay_peer_target"),
        ),
        "entry_point": connectivity_diagnostics(
            entry_log.read_text() if entry_log.exists() else None,
            trial,
            truth.get("relay_peer_target"),
        ),
    }
    return trial


def _backends(trials, truth, targets):
    backends = {}
    for backend in BACKENDS:
        arm_trials = [trial for trial in trials if trial["backend"] == backend]
        target_ages = [
            trial["target_age_at_search_seconds"]
            for trial in arm_trials
            if trial["valid"] and trial.get("target_age_at_search_seconds") is not None
        ]
        backends[backend] = {
            "target_count": len(targets[backend]),
            "pair_count": len(arm_trials),
            "target_peer": truth["backends"][backend].get("target_peer"),
            "aggregate": aggregate(arm_trials),
            "resources": resource_summary(arm_trials),
            "searcher_final_snapshot": snapshot_summary(arm_trials),
            "admission_mode": truth.get("admission_mode") if backend == "service" else "disabled",
            "admission_parameters": (
                truth.get("admission_parameters") if backend == "service" else None
            ),
            "provider_preparation": (truth.get("provider_preparation") or {}).get(backend, {}),
            "median_target_age_at_search_seconds": (
                statistics.median(target_ages) if target_ages else None
            ),
        }
    return backends


def _summary(truth, trials, targets, trial_count, config):
    backends = _backends(trials, truth, targets)
    pairs = [compare_pair(index, trials) for index in range(trial_count)]
    return {
        "execution": truth.get("execution", "parallel"),
        "num_trials": trial_count,
        "persistent_targets_per_backend": truth.get("persistent_targets_per_backend"),
        "warmup_seconds": truth.get("warmup_seconds"),
        "target_network_warmup": truth.get("target_network_warmup"),
        "bootstrap_warmup_seconds": truth.get("bootstrap_warmup_seconds"),
        "search_window_seconds": truth.get("search_window_seconds"),
        "stop_when_found": truth.get("stop_when_found"),
        "interpretation": truth.get("interpretation", "Trials within a shared mesh are correlated"),
        "primary_metric": truth.get("primary_metric", "origin_attributed_coverage"),
        "backends": backends,
        "paired_trials": pairs,
        "valid_pairs": sum(pair["valid"] for pair in pairs),
        "measurement": truth["measurement"],
        "setup_status": truth.get("setup_status"),
        "wait_for_service_registration": truth.get("wait_for_service_registration"),
        "bootstrap_removed": truth.get("bootstrap_removed"),
        "provider_registration": truth.get("provider_registration"),
        "min_remote_registrars": truth.get("min_remote_registrars"),
        "provider_preparation": truth.get("provider_preparation"),
        "admission_mode": truth.get("admission_mode"),
        "admission_parameters": truth.get("admission_parameters"),
        "max_connections": truth.get("max_connections"),
        "relay_peer_target": truth.get("relay_peer_target"),
        "setup_error": truth.get("setup_error"),
        "target_service_id": truth.get("target_service_id"),
        "generic_service_id": truth.get("generic_service_id"),
        "discv5_baseline": truth.get("discv5_baseline"),
        "clock": truth.get("clock", "Historical CRI timestamps and synchronized controller UTC"),
        "timing": "Peer-store sightings use sampled times; lookup events use preserved native timestamps, or historical CRI timestamps",
        "poll_interval_seconds": config.poll_interval_seconds,
        "trials": trials,
    }


def run_discovery_analysis(experiment):
    if experiment.dry_run:
        return {"status": "dry_run"}
    root = Path(experiment.output_folder)
    truth = json.loads((root / "ground_truth.json").read_text())
    targets = _resident_ids(truth)
    config = experiment.config
    trial_count = truth.get("num_trials", config.num_trials)
    plans = {p["trial"]: p for p in truth.get("pairs", [])}
    trials = [
        _read_trial(root, config, truth, targets, index, backend, plans.get(index))
        for index in range(trial_count)
        for backend in BACKENDS
    ]
    for trial in trials:
        trial["resources"] = searcher_resources(config, experiment.namespace, trial)
    summary = _summary(truth, trials, targets, trial_count, config)
    out = root / "analysis_data"
    out.mkdir(exist_ok=True)
    (out / "discovery_summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    save_csv(out / "comparison.csv", comparison_rows(summary["backends"]))
    write_pair_results(trials, out / "pair_results.csv")
    plot_pair_latencies(trials, out / "pair_latencies.png")
    plot_target_peer(trials, out / "target_peer.png")
    plot_target_peer(trials, out / "service_lookup.png", metric="service_lookup")
    plot_target_peer(trials, out / "discovery_goal.png", metric="discovery_goal")
    return summary
