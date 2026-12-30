"""Reconstruct compact peer-store deltas and compare all resident trajectories."""

import csv
import json
import math
import statistics
from datetime import datetime
from pathlib import Path

import numpy as np

from src.analysis.cache import current_cache, file_source
from src.analysis.plotting.discovery.population import plot_curves, plot_heatmap
from src.analysis.plotting.discovery.resources import plot_resources
from src.deployments.waku.discovery.client import stable_inventory
from src.deployments.waku.discovery.config import BACKENDS

from . import save_csv
from .population_resources import PopulationResources

METRICS = ("discovered", "known", "connected", "discovered_backend", "known_backend")


def distribution(values: list) -> dict:
    if not values:
        return {key: None for key in ("min", "p10", "median", "p90", "max", "mean")} | {"nodes": 0}
    return {
        "nodes": len(values),
        "min": min(values),
        "max": max(values),
        "p10": float(np.percentile(values, 10)),
        "median": statistics.median(values),
        "p90": float(np.percentile(values, 90)),
        "mean": statistics.mean(values),
    }


def reconstruct(record: dict, samples: list, residents: set, duration: float) -> list:
    """Exclude self and bootstrap. Keep cumulative sightings across evictions and origin changes."""
    if "initial" not in record:
        return []
    targets = residents - {record["initial"]["peer_id"]}
    origin = "Discv5" if record["backend"] == "discv5" else "Kademlia"
    current = {}
    seen = set()
    tagged_seen = set()
    curve = []
    for row in sorted(samples, key=lambda x: x["elapsed_seconds"]):
        seconds = row["elapsed_seconds"]
        if not 0 <= seconds <= duration:
            continue
        point = {
            "elapsed_seconds": seconds,
            "request_started_seconds": row["request_started_seconds"],
            "timestamp": row["timestamp"],
            "error": row.get("error"),
            "rejected": row.get("rejected", 0),
            "id_only": row.get("id_only", 0),
        }
        if "error" in row:
            curve.append(point | {metric: None for metric in METRICS})
            continue
        for identity in row["removed"]:
            current.pop(identity, None)
        current.update(row["added"])
        current.update(row["updated"])
        known = current.keys() & targets
        tagged = {identity for identity in known if origin in current[identity]["origins"]}
        seen.update(known)
        tagged_seen.update(tagged)
        curve.append(
            point
            | {
                "discovered": len(seen),
                "known": len(known),
                "connected": sum(current[identity]["connected"] for identity in known),
                "discovered_backend": len(tagged_seen),
                "known_backend": len(tagged),
            }
        )
    return curve


def align_curve(curve: list, grid: list, max_age: float) -> list:
    """No observations before first success; explicit failures and stale readings are gaps."""
    index = 0
    last = None
    result = []
    for seconds in grid:
        while index < len(curve) and curve[index]["elapsed_seconds"] <= seconds:
            last = curve[index]
            index += 1
        result.append(
            last
            if last is not None
            and not last["error"]
            and seconds - last["elapsed_seconds"] <= max_age
            else None
        )
    return result


def node_summary(record: dict, curve: list, denominator: int, eligible: bool) -> dict:
    successful = [point for point in curve if point["error"] is None]
    valid = eligible and record.get("status") == "completed" and bool(successful)
    result = {
        "pod": record["pod"],
        "backend": record["backend"],
        "valid": valid,
        "error": record.get("error")
        or (None if eligible else "Incomplete population inventory or unstable bootstrap"),
        "backend_started_at": record.get("backend_started_at"),
        "peer_id": (record.get("initial") or {}).get("peer_id"),
        "denominator": denominator,
        "successful_polls": len(successful),
        "failed_polls": sum(point["error"] is not None for point in curve),
        "first_observation_seconds": successful[0]["elapsed_seconds"] if successful else None,
        "last_observation_seconds": successful[-1]["elapsed_seconds"] if successful else None,
        "last_observed_discovered": successful[-1]["discovered"] if successful and valid else None,
        "last_observed_known": successful[-1]["known"] if successful and valid else None,
        "last_observed_discovered_backend": (
            successful[-1]["discovered_backend"] if successful and valid else None
        ),
        "max_request_seconds": max(
            (point["elapsed_seconds"] - point["request_started_seconds"] for point in curve),
            default=None,
        ),
    }
    for fraction in (0.5, 0.9, 1.0):
        count = math.ceil(denominator * fraction)
        times = [point["elapsed_seconds"] for point in successful if point["discovered"] >= count]
        result[f"time_to_{int(fraction * 100)}_percent_seconds"] = (
            min(times) if valid and times else None
        )
    return result


def _read_samples(path, pods):
    cache = current_cache.get()
    source_key = file_source(path.parent, path.name) if cache else None
    if source_key:
        cached = cache.load("population", (source_key, pods))
        if cached is not None:
            return cached
    samples = {pod: [] for pod in pods}
    with path.open() as source:
        for line in source:
            row = json.loads(line)
            samples[row["pod"]].append(row)
    if source_key:
        cache.store("population", (source_key, pods), samples)
    return samples


def _observer(root, backend, pod, samples, identities, eligible, cfg, grid):
    path = root / "nodes" / f"{pod}.json"
    record = (
        json.loads(path.read_text())
        if path.exists()
        else {
            "pod": pod,
            "backend": backend,
            "status": "invalid",
            "error": "Missing observer record",
        }
    )
    curve = reconstruct(record, samples, identities, cfg.duration_seconds)
    summary = node_summary(record, curve, cfg.num_nodes - 1, eligible)
    aligned = (
        align_curve(curve, grid, 1.5 * cfg.poll_interval_seconds)
        if summary["valid"]
        else [None] * len(grid)
    )
    last = aligned[-1]
    summary["end_window_observation_available"] = last is not None
    for metric in ("discovered", "known", "discovered_backend"):
        summary[f"final_{metric}"] = last[metric] if last is not None else None
    return summary, curve, aligned


def _start_offsets(nodes):
    starts = {
        node["pod"]: datetime.fromisoformat(node["backend_started_at"])
        for node in nodes
        if node["backend_started_at"] is not None
    }
    earliest = min(starts.values(), default=None)
    for node in nodes:
        start = starts.get(node["pod"])
        node["start_offset_from_first_node_seconds"] = (
            (start - earliest).total_seconds() if start else None
        )
    return (max(starts.values()) - earliest).total_seconds() if starts else None


def _aggregate(backend, aligned, grid):
    for index, seconds in enumerate(grid):
        points = [curve[index] for curve in aligned.values() if curve[index] is not None]
        for metric in METRICS:
            yield {
                "backend": backend,
                "elapsed_seconds": float(seconds),
                "metric": metric,
                **distribution([point[metric] for point in points]),
            }


def _threshold(valid, percent):
    key = f"time_to_{percent}_percent_seconds"
    times = [node[key] for node in valid if node[key] is not None]
    return {
        "reached": len(times),
        "not_reached": len(valid) - len(times),
        "median_seconds_among_reached": statistics.median(times) if times else None,
    }


def _backend_summary(nodes, expected, inventory_size, complete, stable):
    valid = [node for node in nodes if node["valid"]]
    available = sum(node["end_window_observation_available"] for node in valid)
    return {
        "requested_nodes": expected,
        "backend_start_spread_seconds": _start_offsets(nodes),
        "inventoried_nodes": inventory_size,
        "complete_unique_inventory": complete,
        "bootstrap_stable": stable,
        "valid_nodes": len(valid),
        "invalid_nodes": len(nodes) - len(valid),
        "comparison_valid": len(valid) == available == expected,
        "nodes_with_end_window_observation": available,
        "other_residents_per_node": expected - 1,
        **{
            key: distribution([node[key] for node in valid if node[key] is not None])
            for key in ("final_discovered", "final_known", "final_discovered_backend")
        },
        "thresholds": {str(p): _threshold(valid, p) for p in (50, 90, 100)},
    }


def _analyze_backend(root, backend, arm, cfg, grid, counts):
    identities = {node["peer_id"] for node in arm["residents"].values()}
    bootstrap_ids = {node["peer_id"] for node in arm["bootstrap"].values()}
    complete = len(arm["residents"]) == len(identities) == cfg.num_nodes and identities.isdisjoint(
        bootstrap_ids
    )
    stable = stable_inventory(arm.get("bootstrap_final")) == stable_inventory(arm["bootstrap"])
    samples = _read_samples(root / "samples" / f"{backend}.jsonl", arm["pods"])
    nodes, aligned = [], {}
    resources = PopulationResources(cfg.duration_seconds, cfg.poll_interval_seconds)
    with (root / "analysis_data" / f"{backend}_peer_diagnostics.jsonl").open("w") as diagnostics:
        for pod in arm["pods"]:
            rows = samples.pop(pod)
            node, curve, aligned[pod] = _observer(
                root, backend, pod, rows, identities, complete and stable, cfg, grid
            )
            nodes.append(node)
            if node["valid"]:
                resources.add(rows, diagnostics)
            counts.writerows(
                {"backend": backend, "pod": pod, "valid_observer": node["valid"], **point}
                for point in curve
            )
    summary = _backend_summary(nodes, cfg.num_nodes, len(identities), complete, stable)
    summary["resources"] = resources.summary()
    plot_heatmap(backend, arm["pods"], aligned, grid, cfg.num_nodes - 1, root / "analysis_data")
    return summary, nodes, list(_aggregate(backend, aligned, grid))


def _summary(truth, cfg, backends):
    return {
        "experiment": "discovery-population",
        "setup_status": truth["setup_status"],
        "comparison_valid": truth.get("identities_unique", False)
        and all(arm["comparison_valid"] for arm in backends.values()),
        "duration_seconds": cfg.duration_seconds,
        "poll_interval_seconds": cfg.poll_interval_seconds,
        "max_connections": truth["max_connections"],
        "relay_peer_target": truth["relay_peer_target"],
        "admission_mode": truth["admission_mode"],
        "admission_parameters": truth["admission_parameters"],
        "measurement": truth["measurement"],
        "backends": backends,
        "interpretation": "Resident observations within a network are correlated, not independent experiment repetitions. Bands describe the 10th–90th percentiles of observed nodes, not confidence intervals.",
        "origin_metric": "Observed peer-store origin tags; these can be overwritten. Any-origin sightings do not prove service-advertisement lookup success.",
        "missing_data": "Failed polls and readings older than 1.5 sampling intervals are gaps; sample counts are in population_curves.csv.",
    }


def run_population_analysis(experiment):
    if experiment.dry_run:
        return {"status": "dry_run"}
    root = Path(experiment.output_folder)
    out = root / "analysis_data"
    out.mkdir(exist_ok=True)
    truth = json.loads((root / "ground_truth.json").read_text())
    cfg = experiment.config
    grid = list(np.arange(0, cfg.duration_seconds, cfg.poll_interval_seconds)) + [
        float(cfg.duration_seconds)
    ]
    denominator = cfg.num_nodes - 1
    all_nodes, aggregate_rows, backends = [], [], {}
    with (out / "population_counts.csv").open("w", newline="") as output:
        counts = csv.DictWriter(
            output,
            fieldnames=[
                "backend",
                "pod",
                "valid_observer",
                "elapsed_seconds",
                "request_started_seconds",
                "timestamp",
                "error",
                "rejected",
                "id_only",
                *METRICS,
            ],
        )
        counts.writeheader()
        for backend in BACKENDS:
            backends[backend], nodes, rows = _analyze_backend(
                root, backend, truth["backends"][backend], cfg, grid, counts
            )
            all_nodes.extend(nodes)
            aggregate_rows.extend(rows)
    save_csv(out / "population_nodes.csv", all_nodes)
    save_csv(out / "population_curves.csv", aggregate_rows)
    plot_resources(backends, out)
    plot_curves(aggregate_rows, out, denominator)
    summary = _summary(truth, cfg, backends)
    (out / "population_summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    return summary
