"""Offline discovery latency analysis and bounded, per-probe resource measurements."""

import csv
import json
import logging
import math
import statistics
from datetime import datetime
from pathlib import Path

import requests
import numpy as np

from .builders import group_name
from .client import backend_start, log_events, peer_id, service_lookup_matches
from .config import BACKENDS

logger = logging.getLogger(__name__)
CHECKPOINTS_SECONDS = (30, 60, 120, 300, 600)


def observation_duration(record: dict) -> float:
    return record.get("observed_duration_seconds", record["duration_seconds"])


def observation_complete(record: dict) -> bool:
    return observation_duration(record) >= record["duration_seconds"]


def connectivity_diagnostics(
    logs: str | None, record: dict, expected_relay_target: int | None = None
) -> dict:
    """Keep transport/routing failures visible alongside lookup timeouts."""
    if logs is None or "backend_started_at" not in record:
        return {"available": False}
    start = datetime.fromisoformat(record["backend_started_at"])
    messages = {
        "Connection upgrade failed": 0,
        "Protocol stream establishment failed": 0,
        "Incoming connection limit reached": 0,
        "Total outgoing connections limit reached": 0,
        "Routing table remains below minimum": 0,
        "relay peer limit reached, evicting peer": 0,
        "Address dial failed": 0,
    }
    routing_sizes = []
    relay_budgets = []
    limit_protocols = {}
    for timestamp, event in log_events(logs):
        if not 0 <= (timestamp - start).total_seconds() <= record["duration_seconds"]:
            continue
        message = event.get("msg")
        if message in messages:
            messages[message] += 1
        # At DEBUG the connection manager's TRACE limit message is suppressed,
        # but the dialer repeats the reason inside its err/error field.
        error_details = " ".join(str(event.get(key, "")) for key in ("err", "error", "reason"))
        limited = False
        for limit in (
            "Incoming connection limit reached",
            "Total outgoing connections limit reached",
        ):
            if message == limit or limit in error_details:
                limited = True
                if message != limit:
                    messages[limit] += 1
        if limited and isinstance(event.get("protocols"), list):
            for protocol in {p for p in event["protocols"] if isinstance(p, str)}:
                limit_protocols[protocol] = limit_protocols.get(protocol, 0) + 1
        if message == "Relay peer connections":
            try:
                inbound = int(event["inRelayConns"].split("/")[1])
                outbound = int(event["outRelayConns"].split("/")[1])
            except (KeyError, IndexError, ValueError, AttributeError):
                continue
            relay_budgets.append(inbound + outbound)
        if message in (
            "Routing table below minimum, re-seeding",
            "Routing table remains below minimum",
        ):
            if isinstance(event.get("peers"), int):
                routing_sizes.append(event["peers"])
    return {
        "available": True,
        "events": messages,
        "connection_limit_failures_by_protocol": limit_protocols,
        "routing_sizes_when_below_minimum": routing_sizes,
        "observed_relay_targets": sorted(set(relay_budgets)),
        "configured_relay_target": expected_relay_target,
        "relay_budget_matches_config": (
            all(target == expected_relay_target for target in relay_budgets)
            if expected_relay_target is not None and relay_budgets
            else None
        ),
        "interpretation": "Observed log events, including nested errors; counts are not unique failed connections. No logged failure does not prove connectivity",
    }


def summarize_service_lookup(
    record: dict, logs: str | None, target_peer: dict | None, service_id: str | None
) -> dict:
    """Require a matching service advertisement returned by a service lookup."""
    result = {
        "available": False,
        "found": False,
        "seconds": None,
        "censored": False,
        "service_id": service_id,
    }
    if record["backend"] != "service":
        return {**result, "reason": "discv5 does not query this service namespace"}
    if not service_id or not target_peer:
        return {**result, "reason": "No preselected service/provider in ground truth"}
    if record.get("target_service_id", service_id) != service_id:
        raise ValueError("Trial service differs from the preselected ground-truth service")
    if logs is None or "backend_started_at" not in record:
        return {**result, "reason": "Missing archived logs or discovery startup timestamp"}
    start = datetime.fromisoformat(record["backend_started_at"])
    try:
        archived_start = backend_start(logs, "service")
    except ValueError:
        archived_start = None
    if archived_start != start:
        return {**result, "reason": "Archived logs do not include this trial's discovery startup"}
    hits, completed = [], []
    for time, event in log_events(logs):
        elapsed = (time - start).total_seconds()
        if not 0 <= elapsed <= record["duration_seconds"]:
            continue
        if event.get("msg") == "Service lookup complete" and event.get("service") == service_id:
            completed.append({"seconds": elapsed, "found": event.get("found")})
        if service_lookup_matches(event, target_peer["peer_id"], service_id):
            hits.append(elapsed)
    valid = record["valid"]
    if not hits and not observation_complete(record):
        return {
            **result,
            "reason": "Observation stopped before the deadline without archived lookup proof",
        }
    return {
        **result,
        "available": True,
        "found": valid and bool(hits),
        "seconds": min(hits) if valid and hits else None,
        "censored": valid and not hits,
        "completed_lookups": completed,
        "measurement": "Preserved event timestamp of the first matching provider advertisement returned by a service lookup",
    }


def summarize_trial(
    record: dict, samples: list[dict], targets: set[str], k: int, target_peer: dict | None = None
) -> dict:
    """Time the designated peer regardless of origin; retain attributed coverage separately."""
    if target_peer and record.get("target_peer") and target_peer != record["target_peer"]:
        raise ValueError("Trial target peer differs from the preselected ground-truth target")
    target_peer = target_peer or record.get("target_peer")
    if target_peer and target_peer["peer_id"] not in targets:
        raise ValueError("The designated peer must belong to the resident target set")
    duration = record["duration_seconds"]
    thresholds = {
        "k": k,
        "50_percent": math.ceil(len(targets) * 0.5),
        "90_percent": math.ceil(len(targets) * 0.9),
        "100_percent": len(targets),
    }
    first_seen, first_connected, first_known, first_origin = {}, {}, {}, {}
    curve = [{"elapsed_seconds": 0, "discovered": 0, "coverage": 0, "connected": 0}]
    valid_polls, failed_polls, malformed_rows, late_polls = 0, 0, 0, 0
    first_poll, last_poll, max_gap = None, None, 0
    for sample in sorted(samples, key=lambda sample: sample["elapsed_seconds"]):
        elapsed = sample["elapsed_seconds"]
        if elapsed > duration:
            late_polls += 1
            continue
        if elapsed < 0:
            raise ValueError("Negative sample time")
        if "error" in sample:
            failed_polls += 1
            continue
        valid_polls += 1
        if first_poll is None:
            first_poll = elapsed
        max_gap = max(max_gap, elapsed - (last_poll or 0))
        last_poll = elapsed
        for peer in sample["peers"]:
            try:
                identity = peer_id(peer["multiaddr"])
            except (KeyError, ValueError):
                malformed_rows += 1
                continue
            if identity not in targets:
                continue
            first_known.setdefault(identity, elapsed)
            first_origin.setdefault(identity, peer.get("origin"))
            if str(peer.get("connected", "")).lower() == "connected":
                first_connected.setdefault(identity, elapsed)
            origin = str(peer.get("origin", "")).lower()
            expected_origin = "kademlia" if record["backend"] == "service" else "discv5"
            if origin == expected_origin:
                first_seen.setdefault(identity, elapsed)
        curve.append(
            {
                "elapsed_seconds": elapsed,
                "discovered": len(first_seen),
                "coverage": len(first_seen) / len(targets),
                "connected": len(first_connected),
            }
        )
    max_gap = max(max_gap, observation_duration(record) - (last_poll or 0))
    ordered = sorted(first_seen.values())
    valid = record["status"] == "completed" and valid_polls > 0
    identity = target_peer["peer_id"] if target_peer else None
    target_found = valid and identity in first_known
    target_available = target_peer is not None and (target_found or observation_complete(record))
    return {
        **record,
        "valid": valid,
        "target_peer": {
            **(target_peer or {}),
            "available": target_available,
            "found": target_found,
            "seconds": first_known[identity] if target_found else None,
            "censored": valid and target_available and not target_found,
            "reason": (
                None
                if target_available
                else "No selected target or observation stopped before the deadline without a peer-store sighting"
            ),
            "connected_seconds": first_connected.get(identity) if valid else None,
            "discovery_origin_seconds": first_seen.get(identity) if valid else None,
            "origin_at_first_observation": first_origin.get(identity),
        },
        "target_count": len(targets),
        "discovered": len(first_seen),
        "final_coverage": len(first_seen) / len(targets),
        "connected": len(first_connected),
        "thresholds": {
            name: {
                "required": count,
                "attainable": count <= len(targets),
                "reached": valid and len(ordered) >= count,
                "seconds": ordered[count - 1] if valid and len(ordered) >= count else None,
            }
            for name, count in thresholds.items()
        },
        "polling": {
            "successful": valid_polls,
            "failed": failed_polls,
            "after_deadline": late_polls,
            "malformed_peer_rows": malformed_rows,
            "first_success_seconds": first_poll,
            "last_success_seconds": last_poll,
            "max_unobserved_gap_seconds": max_gap,
        },
        "first_seen_seconds": first_seen,
        "first_known_seconds": first_known,
        "first_connected_seconds": first_connected,
        "coverage_curve": curve,
    }


def counter_cost(points: list[list]) -> dict:
    """Difference between available scrapes, never silently across counter resets."""
    values = sorted((float(time), float(value)) for time, value in points)
    if len(values) < 2:
        return {"available": False, "reason": "Fewer than two metric samples"}
    if any(not math.isfinite(value) for _, value in values):
        return {"available": False, "reason": "Non-finite metric sample"}
    if any(right[1] < left[1] for left, right in zip(values, values[1:])):
        return {"available": False, "reason": "Counter reset during the measurement"}
    return {
        "available": True,
        "delta": values[-1][1] - values[0][1],
        "sample_start_timestamp": values[0][0],
        "sample_end_timestamp": values[-1][0],
        "sampled_duration_seconds": values[-1][0] - values[0][0],
    }


def query_resources(config, namespace: str, trial: dict) -> dict:
    if not config.metrics_url:
        return {"available": False, "reason": "Metrics URL disabled"}
    if "backend_started_at" not in trial:
        return {"available": False, "reason": "Backend did not start"}
    start = datetime.fromisoformat(trial["backend_started_at"]).timestamp()
    end = start + observation_duration(trial)
    labels = f"namespace={json.dumps(namespace)},pod={json.dumps(trial['pod'])}"
    queries = {
        "cpu_seconds": f'sum(max by (cpu) (container_cpu_usage_seconds_total{{{labels},container="waku"}}))',
        "received_bytes": f'sum(max by (interface) (container_network_receive_bytes_total{{{labels},interface!="lo"}}))',
        "transmitted_bytes": f'sum(max by (interface) (container_network_transmit_bytes_total{{{labels},interface!="lo"}}))',
    }
    result = {
        "scope": "Newcomer container CPU and pod network traffic, including REST polling",
        "requested_start_timestamp": start,
        "requested_end_timestamp": end,
        "metrics": {},
    }
    for name, query in queries.items():
        try:
            response = requests.get(
                config.metrics_url.rstrip("/") + "/query_range",
                params={
                    "query": query,
                    "start": start,
                    "end": end,
                    "step": config.metrics_step_seconds,
                },
                timeout=30,
            )
            response.raise_for_status()
            data = response.json()
            if data.get("status") != "success":
                raise ValueError(f"Metrics query failed: {data}")
            series = data["data"]["result"]
            if len(series) > 1:
                raise ValueError("Resource query returned multiple aggregates")
            points = series[0].get("values", []) if series else []
            points = [point for point in points if start <= float(point[0]) <= end]
            result["metrics"][name] = {"query": query, "samples": points, **counter_cost(points)}
        except Exception as error:
            logger.warning("Resource query %s for %s failed: %s", name, trial["pod"], error)
            result["metrics"][name] = {"available": False, "query": query, "reason": str(error)}
    result["available"] = all(metric["available"] for metric in result["metrics"].values())
    return result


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


def plot_target_peer(trials: list[dict], destination: Path, metric: str = "target_peer") -> None:
    """Empirical success curves, including every valid selected-target trial in the denominator."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, ax = plt.subplots(figsize=(10, 5))
    colors = {"discv5": "#2563eb", "service": "#ea580c"}
    for backend in BACKENDS:
        eligible = [
            trial
            for trial in trials
            if trial["backend"] == backend
            and trial["valid"]
            and trial.get(metric, {}).get("available")
        ]
        if not eligible:
            continue
        found = sorted(trial[metric]["seconds"] for trial in eligible if trial[metric]["found"])
        deadline = max(trial["duration_seconds"] for trial in eligible)
        ax.step(
            [0, *found, deadline],
            [
                0,
                *(100 * i / len(eligible) for i in range(1, len(found) + 1)),
                100 * len(found) / len(eligible),
            ],
            where="post",
            color=colors[backend],
            label=f"{backend}: {len(found)}/{len(eligible)} found",
        )
    ax.set(
        xlabel="Seconds since discovery startup",
        ylabel=(
            "Trials with a verified service lookup hit (%)"
            if metric == "service_lookup"
            else (
                "Searchers meeting the discovery goal (%)"
                if metric == "discovery_goal"
                else "Trials that learned the provider ID (%)"
            )
        ),
        ylim=(0, 105),
    )
    if ax.lines:
        ax.legend()
        deadline = max(trial["duration_seconds"] for trial in trials if trial["valid"])
        for seconds in CHECKPOINTS_SECONDS:
            if seconds <= deadline:
                ax.axvline(seconds, color="gray", linestyle=":", alpha=0.5)
    ax.grid(alpha=0.25)
    fig.tight_layout()
    fig.savefig(destination, dpi=150)
    plt.close(fig)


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


def resource_summary(trials: list[dict]) -> dict:
    summary = {}
    for name in ("cpu_seconds", "received_bytes", "transmitted_bytes"):
        available = [
            trial.get("resources", {}).get("metrics", {}).get(name, {})
            for trial in trials
            if trial["valid"]
        ]
        available = [metric for metric in available if metric.get("available")]
        summary[name] = {
            "available_trials": len(available),
            "median_delta": (
                statistics.median(metric["delta"] for metric in available) if available else None
            ),
            "median_sampled_duration_seconds": (
                statistics.median(metric["sampled_duration_seconds"] for metric in available)
                if available
                else None
            ),
        }
    return summary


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
        for name, resource in result["resources"].items():
            row[f"{name}_median_delta"] = resource["median_delta"]
            row[f"{name}_available_trials"] = resource["available_trials"]
            row[f"{name}_median_sampled_duration_seconds"] = resource[
                "median_sampled_duration_seconds"
            ]
        rows.append(row)
    return rows


def run_discovery_analysis(experiment) -> dict:
    if experiment.dry_run:
        return {"status": "dry_run"}
    root = Path(experiment.output_folder)
    truth = json.loads((root / "ground_truth.json").read_text())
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
    out = root / "analysis_data"
    out.mkdir(parents=True, exist_ok=True)
    trials = []
    pair_plans = {p["trial"]: p for p in truth.get("pairs", [])}
    metadata_path = root / "metadata.json"
    saved_trials = (
        json.loads(metadata_path.read_text()).get("params", {}).get("num_trials")
        if metadata_path.exists()
        else None
    )
    trial_count = truth.get("num_trials", saved_trials or experiment.config.num_trials)
    for index in range(trial_count):
        for backend in BACKENDS:
            folder = root / "trials" / str(index) / backend
            record_path = folder / "trial.json"
            record = (
                json.loads(record_path.read_text())
                if record_path.exists()
                else {
                    "trial": index,
                    "backend": backend,
                    "status": "invalid",
                    "pod": f"{group_name(backend, f'probe-{index}')}-0",
                    "duration_seconds": experiment.config.duration_seconds,
                    "error": "Missing trial artifact",
                }
            )
            if record["backend"] != backend or record["trial"] != index:
                raise ValueError(f"Trial/backend mismatch in {record_path}")
            path = folder / "samples.jsonl"
            samples = (
                [json.loads(line) for line in path.read_text().splitlines()]
                if path.exists()
                else []
            )
            plan = pair_plans.get(index)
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
                experiment.config.useful_peers,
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
            trial["discovery_goal_kind"] = (
                "service_lookup" if backend == "service" else "target_peer"
            )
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
            trial["resources"] = query_resources(experiment.config, experiment.namespace, record)
            trials.append(trial)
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
            "admission_mode": truth.get("admission_mode") if backend == "service" else "disabled",
            "admission_parameters": (
                truth.get("admission_parameters") if backend == "service" else None
            ),
            "provider_preparation": (truth.get("provider_preparation") or {}).get(backend, {}),
            "median_target_age_at_search_seconds": (
                statistics.median(target_ages) if target_ages else None
            ),
        }
    pairs = [compare_pair(index, trials) for index in range(trial_count)]
    summary = {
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
        "poll_interval_seconds": experiment.config.poll_interval_seconds,
        "trials": trials,
    }
    (out / "discovery_summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    rows = comparison_rows(backends)
    with (out / "comparison.csv").open("w", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    # The network-wide origin-coverage denominator is irrelevant to rare-service search.
    (out / "coverage.png").unlink(missing_ok=True)
    write_pair_results(trials, out / "pair_results.csv")
    plot_pair_latencies(trials, out / "pair_latencies.png")
    plot_target_peer(trials, out / "target_peer.png")
    plot_target_peer(trials, out / "service_lookup.png", metric="service_lookup")
    plot_target_peer(trials, out / "discovery_goal.png", metric="discovery_goal")
    for backend, result in backends.items():
        logger.info("Discovery %s results: %s", backend, result["aggregate"])
    return summary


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
    with destination.open("w", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def plot_pair_latencies(trials: list[dict], destination: Path) -> None:
    """Show individual samples and mark right-censored results at their window end."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, axes = plt.subplots(2, 1, figsize=(11, 8), sharex=True)
    for ax, metric, title in zip(
        axes,
        ("target_peer", "service_lookup"),
        ("Provider ID observed", "Verified rare-service lookup"),
    ):
        for backend, color, shift in (("discv5", "#2563eb", -0.12), ("service", "#ea580c", 0.12)):
            selected = [
                t
                for t in trials
                if t["backend"] == backend and t["valid"] and t.get(metric, {}).get("available")
            ]
            successes = [t for t in selected if t[metric]["found"]]
            timeouts = [t for t in selected if not t[metric]["found"]]
            if selected:
                ax.scatter(
                    [t["trial"] + shift for t in successes],
                    [t[metric]["seconds"] for t in successes],
                    color=color,
                    label=f"{backend}: {len(successes)}/{len(selected)} found",
                    s=30,
                )
                if timeouts:
                    ax.scatter(
                        [t["trial"] + shift for t in timeouts],
                        [t["duration_seconds"] for t in timeouts],
                        color=color,
                        marker="x",
                        label=f"{backend}: timeout at window end",
                        s=45,
                    )
        ax.set(title=title, ylabel="Seconds since searcher discovery startup", ylim=(0, None))
        ax.grid(alpha=0.25)
        if ax.collections:
            ax.legend()
    indices = sorted({t["trial"] for t in trials})
    axes[-1].set_xticks(indices[:: max(1, len(indices) // 15)])
    axes[-1].set_xlabel("Search round index")
    invalid = sum(not t["valid"] for t in trials)
    fig.suptitle(f"Individual observations on shared meshes; {invalid} invalid trials excluded")
    fig.tight_layout()
    fig.savefig(destination, dpi=150)
    plt.close(fig)
