"""Align resident counters with peer-list evidence while processing one pod at a time."""

import json
from collections import defaultdict
from statistics import mean, median

from src.analysis.metrics.discovery import outgoing, snapshot, summarize


def _changes(current, previous, window, interval, bucket):
    changes = {}
    for key, value in current.items():
        if key in ("rss_bytes", "cached_ads"):
            bucket[key].append(value)
        elif key in previous and 0 < window <= 1.5 * interval and value >= previous[key]:
            changes[key] = value - previous[key]
            bucket[key + "_per_second"].append(changes[key] / window)
    return changes


def _traffic(backend, changes, window, bucket):
    total = outgoing(changes, backend) if backend else {}
    if not total:
        return 0, 0
    sent = total["discovery_out_bytes"]
    bucket["mean_discovery_out_bytes_per_second"].append(sent / window)
    if backend == "service":
        for part in ("kad_sent_bytes", "service_sent_bytes"):
            bucket["mean_" + part + "_per_second"].append(changes[part] / window)
    return sent, window


def _diagnose(row, current, changes, bucket, diagnostics):
    anomaly = int(bool(row.get("rejected") or row.get("id_only")))
    bucket["affected_nodes"].append(anomaly)
    if anomaly or row.get("error"):
        fields = (
            "backend",
            "pod",
            "timestamp",
            "elapsed_seconds",
            "error",
            "rejected",
            "id_only",
            "examples",
        )
        evidence = {key: row.get(key) for key in fields}
        removed = row.get("removed", [])
        evidence.update(
            metrics=current,
            counter_changes=changes,
            removed_count=len(removed),
            removed_examples=removed[:5],
        )
        diagnostics.write(json.dumps(evidence) + "\n")
    return anomaly


def _node_summary(series, affected, sent, covered):
    result = {"affected_polls": affected}
    if covered:
        result.update(
            discovery_out_bytes=sent,
            discovery_out_window_seconds=covered,
            discovery_out_bytes_per_second=sent / covered,
        )
    for key, points in series.items():
        if key == "rss_bytes":
            result["median_rss_bytes"] = median(v for _, v in points)
            result["peak_sampled_rss_bytes"] = max(v for _, v in points)
        elif key not in ("cached_ads", "process_start") and len(points) >= 2:
            elapsed = points[-1][0] - points[0][0]
            if elapsed > 0 and all(b[1] >= a[1] for a, b in zip(points, points[1:])):
                result[key] = points[-1][1] - points[0][1]
                result[key + "_per_second"] = result[key] / elapsed
                result[key + "_window_seconds"] = elapsed
    return result


def _timeline(bins, interval):
    timeline = []
    for index, bucket in sorted(bins.items()):
        point = {"seconds": index * interval}
        for key, values in bucket.items():
            point[key] = (
                sum(values)
                if key in ("affected_nodes", "ads_expired_per_second")
                else mean(values) if key.startswith("mean_") else median(values)
            )
            point[key + "_samples"] = len(values)
        timeline.append(point)
    return timeline


class PopulationResources:
    def __init__(self, duration, interval):
        self.duration = duration
        self.interval = interval
        self.bins = defaultdict(lambda: defaultdict(list))
        self.nodes = []

    def add(self, rows, diagnostics):
        series = defaultdict(list)
        previous = {}
        last_time = None
        affected = 0
        sent = covered = 0.0
        for row in rows:
            t = row.get("metric_seconds", row["elapsed_seconds"])
            if not 0 <= t <= self.duration:
                continue
            current = snapshot(row.get("metrics", ""))
            for key, value in current.items():
                series[key].append((t, value))
            bucket = self.bins[int(t // self.interval)]
            window = t - last_time if last_time is not None else 0
            changes = _changes(current, previous, window, self.interval, bucket)
            amount, elapsed = _traffic(row.get("backend"), changes, window, bucket)
            sent += amount
            covered += elapsed
            affected += _diagnose(row, current, changes, bucket, diagnostics)
            previous, last_time = current, t
        self.nodes.append(_node_summary(series, affected, sent, covered))

    def summary(self):
        return {
            "per_node": summarize(self.nodes),
            "affected_nodes": sum(node["affected_polls"] > 0 for node in self.nodes),
            "affected_polls": sum(node["affected_polls"] for node in self.nodes),
            "timeline": _timeline(self.bins, self.interval),
        }
