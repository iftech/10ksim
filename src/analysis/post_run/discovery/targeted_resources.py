"""Searcher costs from a final process snapshot and the observed cAdvisor window."""

import json
import logging
import math
import statistics
from datetime import datetime, timezone

from src.analysis.metrics import scrape_utils
from src.analysis.metrics.discovery import outgoing, summarize

from .trials import observation_duration

logger = logging.getLogger(__name__)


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


def _samples(config, query, start, end):
    request = scrape_utils.create_promql(
        config.metrics_url.rstrip("/") + "/",
        query,
        datetime.fromtimestamp(start, timezone.utc),
        datetime.fromtimestamp(end, timezone.utc),
        config.metrics_step_seconds,
    )
    response = scrape_utils.get_query_data(request)
    if response.is_err():
        raise ValueError(response.err())
    series = response.unwrap()["data"]["result"]
    if len(series) > 1:
        raise ValueError("Resource query returned multiple aggregates")
    points = series[0].get("values", []) if series else []
    return [point for point in points if start <= float(point[0]) <= end]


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
            points = _samples(config, query, start, end)
            result["metrics"][name] = {"query": query, "samples": points, **counter_cost(points)}
        except Exception as error:
            logger.warning("Resource query %s for %s failed: %s", name, trial["pod"], error)
            result["metrics"][name] = {"available": False, "query": query, "reason": str(error)}
    result["available"] = all(metric["available"] for metric in result["metrics"].values())
    return result


def searcher_resources(config, namespace, trial):
    result = query_resources(config, namespace, trial)
    metrics = trial.get("process_snapshot", {})
    result["process_snapshot"] = {**metrics, **outgoing(metrics, trial["backend"])}
    result["snapshot_seconds"] = trial.get("snapshot_seconds")
    result["snapshot_error"] = trial.get("snapshot_error")
    return result


def snapshot_summary(trials):
    snapshots = []
    for trial in trials:
        if trial["valid"]:
            resources = trial["resources"]
            values = resources["process_snapshot"].copy()
            if resources["snapshot_seconds"] is not None:
                values["snapshot_seconds"] = resources["snapshot_seconds"]
            snapshots.append(values)
    return summarize(snapshots)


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


def resource_columns(result):
    row = {}
    for name in (
        "cpu_seconds",
        "rss_bytes",
        "snapshot_seconds",
        "discovery_out_bytes",
        "discv5_in_bytes",
        "discv5_out_bytes",
        "service_sent_bytes",
        "service_reply_bytes",
        "kad_sent_bytes",
        "kad_received_bytes",
    ):
        metric = result.get("searcher_final_snapshot", {}).get(name, {})
        row[f"snapshot_{name}_median"] = metric.get("median")
        row[f"snapshot_{name}_trials"] = metric.get("available", 0)
    for name, resource in result["resources"].items():
        row[f"{name}_median_delta"] = resource["median_delta"]
        row[f"{name}_available_trials"] = resource["available_trials"]
        row[f"{name}_median_sampled_duration_seconds"] = resource["median_sampled_duration_seconds"]
    return row
