"""Reconstruct compact peer-store deltas and compare all resident trajectories."""

import csv
import json
import math
import statistics
from datetime import datetime
from pathlib import Path

import numpy as np

from src.deployments.experiments.discovery.config import BACKENDS
from src.deployments.experiments.discovery.experiment import write_json

from .collector import stable_inventory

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
    """Counts exclude self/bootstrap; cumulative sightings survive eviction and retagging."""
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


def save_csv(path: Path, rows: list, fields=None):
    with path.open("w", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=fields or list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def plot_curves(rows: list, out: Path, denominator: int):
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    specs = [
        ("discovered", "discovered_peers.png", "Other resident IDs ever observed", False),
        ("known", "known_peers.png", "Other residents currently in the peer store", False),
        ("connected", "connected_peers.png", "Connected resident peers", False),
        (
            "discovered_backend",
            "discovery_origin.png",
            "Resident IDs observed with backend origin",
            False,
        ),
        ("discovered", "coverage.png", "Other residents ever observed (%)", True),
    ]
    for metric, filename, ylabel, percent in specs:
        fig, ax = plt.subplots(figsize=(10, 5))
        for backend, color in (("discv5", "#2563eb"), ("service", "#ea580c")):
            selected = [
                row for row in rows if row["backend"] == backend and row["metric"] == metric
            ]
            scale = 100 / denominator if percent else 1

            def values(key):
                return [
                    float(row[key]) * scale if row[key] is not None else np.nan for row in selected
                ]

            x = [row["elapsed_seconds"] for row in selected]
            ax.step(x, values("median"), where="post", color=color, label=f"{backend} median")
            ax.fill_between(
                x,
                values("p10"),
                values("p90"),
                color=color,
                alpha=0.18,
                step="post",
                label=f"{backend} 10–90% of nodes",
            )
        ax.set(
            xlabel="Seconds since each node's discovery startup",
            ylabel=ylabel,
            ylim=(0, 105 if percent else 1.05 * denominator),
            xlim=(0, max(row["elapsed_seconds"] for row in rows)),
        )
        ax.axhline(100 if percent else denominator, color="#777777", linestyle="--", linewidth=0.6)
        ax.legend()
        ax.grid(alpha=0.25)
        fig.tight_layout()
        fig.savefig(out / filename, dpi=150)
        plt.close(fig)


def plot_heatmap(backend: str, pods: list, aligned: dict, grid: list, denominator: int, out: Path):
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    data = np.array(
        [
            [
                point["discovered"] * 100 / denominator if point is not None else np.nan
                for point in aligned[pod]
            ]
            for pod in pods
        ]
    )
    cmap = plt.get_cmap("viridis").copy()
    cmap.set_bad("#eeeeee")
    fig, ax = plt.subplots(figsize=(10, max(4, min(12, len(pods) / 40))))
    step = grid[1] - grid[0]
    view = ax.imshow(
        np.ma.masked_invalid(data),
        aspect="auto",
        interpolation="nearest",
        cmap=cmap,
        vmin=0,
        vmax=100,
        extent=(-step / 2, grid[-1] + step / 2, len(pods) - 0.5, -0.5),
    )
    ticks = sorted(set(np.linspace(0, len(pods) - 1, min(10, len(pods)), dtype=int)))
    ax.set_yticks(ticks, [pods[index].rsplit("-", 1)[-1] for index in ticks])
    ax.set(
        xlabel="Seconds since each node's discovery startup",
        ylabel="Resident ordinal",
        title=f"{backend}: every resident (grey = unavailable)",
        xlim=(0, grid[-1]),
    )
    fig.colorbar(view, ax=ax, label="Other resident IDs ever observed (%)")
    fig.tight_layout()
    fig.savefig(out / f"per_node_{backend}.png", dpi=150)
    plt.close(fig)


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
    all_nodes = []
    all_points = []
    aggregate_rows = []
    backends = {}
    for backend in BACKENDS:
        arm = truth["backends"][backend]
        identities = {node["peer_id"] for node in arm["residents"].values()}
        bootstrap_ids = {node["peer_id"] for node in arm["bootstrap"].values()}
        complete = (
            len(arm["residents"]) == cfg.num_nodes
            and len(identities) == cfg.num_nodes
            and not identities.intersection(bootstrap_ids)
        )
        bootstrap_stable = stable_inventory(arm.get("bootstrap_final")) == stable_inventory(
            arm.get("bootstrap")
        )
        samples = {pod: [] for pod in arm["pods"]}
        with (root / "samples" / f"{backend}.jsonl").open() as source:
            for line in source:
                row = json.loads(line)
                samples[row["pod"]].append(row)
        aligned = {}
        nodes = []
        for pod in arm["pods"]:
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
            curve = reconstruct(record, samples[pod], identities, cfg.duration_seconds)
            summary = node_summary(record, curve, denominator, complete and bootstrap_stable)
            all_points.extend(
                {"backend": backend, "pod": pod, "valid_observer": summary["valid"], **point}
                for point in curve
            )
            aligned[pod] = (
                align_curve(curve, grid, 1.5 * cfg.poll_interval_seconds)
                if summary["valid"]
                else [None] * len(grid)
            )
            last = aligned[pod][-1]
            summary["end_window_observation_available"] = last is not None
            for metric in ("discovered", "known", "discovered_backend"):
                summary[f"final_{metric}"] = last[metric] if last is not None else None
            nodes.append(summary)
        starts = {
            node["pod"]: datetime.fromisoformat(node["backend_started_at"])
            for node in nodes
            if node["backend_started_at"] is not None
        }
        earliest = min(starts.values()) if starts else None
        for node in nodes:
            node["start_offset_from_first_node_seconds"] = (
                (starts[node["pod"]] - earliest).total_seconds() if node["pod"] in starts else None
            )
        all_nodes.extend(nodes)
        for index, seconds in enumerate(grid):
            for metric in METRICS:
                values = [
                    aligned[pod][index][metric]
                    for pod in arm["pods"]
                    if aligned[pod][index] is not None
                ]
                aggregate_rows.append(
                    {
                        "backend": backend,
                        "elapsed_seconds": float(seconds),
                        "metric": metric,
                        **distribution(values),
                    }
                )
        valid = [node for node in nodes if node["valid"]]
        backends[backend] = {
            "requested_nodes": cfg.num_nodes,
            "backend_start_spread_seconds": (
                (max(starts.values()) - earliest).total_seconds() if starts else None
            ),
            "inventoried_nodes": len(identities),
            "complete_unique_inventory": complete,
            "bootstrap_stable": bootstrap_stable,
            "valid_nodes": len(valid),
            "invalid_nodes": len(nodes) - len(valid),
            "comparison_valid": len(valid) == cfg.num_nodes
            and all(node["end_window_observation_available"] for node in valid),
            "nodes_with_end_window_observation": sum(
                node["end_window_observation_available"] for node in nodes
            ),
            "other_residents_per_node": denominator,
            "final_discovered": distribution(
                [node["final_discovered"] for node in valid if node["final_discovered"] is not None]
            ),
            "final_known": distribution(
                [node["final_known"] for node in valid if node["final_known"] is not None]
            ),
            "final_discovered_backend": distribution(
                [
                    node["final_discovered_backend"]
                    for node in valid
                    if node["final_discovered_backend"] is not None
                ]
            ),
            "thresholds": {
                str(percent): {
                    "reached": sum(
                        node[f"time_to_{percent}_percent_seconds"] is not None for node in valid
                    ),
                    "not_reached": sum(
                        node[f"time_to_{percent}_percent_seconds"] is None for node in valid
                    ),
                    "median_seconds_among_reached": (
                        statistics.median(times)
                        if (
                            times := [
                                node[f"time_to_{percent}_percent_seconds"]
                                for node in valid
                                if node[f"time_to_{percent}_percent_seconds"] is not None
                            ]
                        )
                        else None
                    ),
                }
                for percent in (50, 90, 100)
            },
        }
        plot_heatmap(backend, arm["pods"], aligned, grid, denominator, out)
    save_csv(out / "population_nodes.csv", all_nodes)
    save_csv(
        out / "population_counts.csv",
        all_points,
        fields=[
            "backend",
            "pod",
            "valid_observer",
            "elapsed_seconds",
            "request_started_seconds",
            "timestamp",
            "error",
            *METRICS,
        ],
    )
    save_csv(out / "population_curves.csv", aggregate_rows)
    plot_curves(aggregate_rows, out, denominator)
    summary = {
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
    write_json(out / "population_summary.json", summary)
    return summary
