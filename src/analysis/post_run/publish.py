"""Publish a run's data to the DST dashboard, which keeps it past the lab's retention."""

import csv
import json
import logging
import os
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import requests

from src.analysis.metrics.config import MetricToScrape, ScrapeConfig
from src.analysis.plotting.latency_plotter import latency_percentiles
from src.analysis.post_run.metrics import run_scrape_config

logger = logging.getLogger(__name__)

DASHBOARD_URL = "https://api.dashboard.lab.vac.dev"
TOKEN_ENV = "DST_DASHBOARD_TOKEN"
DATASOURCE = "victoria-metrics"
LOGS_DATASOURCE = "victoria-logs"
TIMEOUT_S = 600
# The dashboard answers a create only once every dataset is fetched and stored.
CREATE_TIMEOUT_S = (10, 3600)
SETTLE_POLL_S = 60
SETTLE_LIMIT_S = 3600
# The name the run's scraped CSVs share, kept so a fetch writes the same files.
SCRAPE_LABEL = "scrape_label"
SCRAPE_INTERVAL = "30s"
# Labels every series carries; the others tell a pod's series apart.
TARGET_LABELS = {
    "__name__",
    "cluster",
    "container",
    "endpoint",
    "instance",
    "job",
    "metrics_path",
    "namespace",
    "node",
    "pod",
    "pod-node",
    "prometheus",
    "service",
    "uid",
}
CONTAINER_METRICS = [
    "container_cpu_usage_seconds_total",
    "container_cpu_cfs_periods_total",
    "container_cpu_cfs_throttled_periods_total",
    "container_memory_working_set_bytes",
    "container_memory_rss",
]
POD_METRICS = ["container_network_receive_bytes_total", "container_network_transmit_bytes_total"]
KUBE_METRICS = {"kube_pod_info": ["node"], "kube_pod_start_time": []}
# The dashboard parses only the nimlibp2p tracer's log lines.
LOG_EXPERIMENTS = "nimlibp2p"
MUXERS = {"quic": "QUIC", "yamux": "Yamux", "mplex": "Mplex"}
SHAPING = {
    "network_delay": "{} ms delay",
    "network_bandwidth_mbit": "{} Mbit/s",
    "network_loss_pct": "{}% loss",
}
LOG_FIELDS = {
    "sent": {"timestamp": "datetime", "msgId": "integer", "pod_name": "string"},
    "received": {
        "timestamp": "datetime",
        "msgId": "integer",
        "sentAt": "datetime",
        "delayMs": "float",
        "pod_name": "string",
    },
}
SUMMARY = Path("analysis_data/summary")
CROSS_CHECK = Path("analysis_data/delivery_cross_check.json")
NODE_BANDS = [
    (
        "mesh-size",
        "Mesh size per node",
        "libp2p_gossipsub_peers_per_topic_mesh",
        {},
        {"yLabel": "Mesh peers"},
    ),
    ("connected-peers", "Connected peers per node", "libp2p_peers", {}, {"yLabel": "Peers"}),
    (
        "bandwidth-in",
        "libp2p bandwidth in per node",
        "libp2p_network_bytes_total",
        {"filter": {"direction": "^in$"}, "rate": True},
        {"yUnit": "bytes/s"},
    ),
    (
        "bandwidth-out",
        "libp2p bandwidth out per node",
        "libp2p_network_bytes_total",
        {"filter": {"direction": "^out$"}, "rate": True},
        {"yUnit": "bytes/s"},
    ),
    (
        "cpu",
        "CPU per node",
        "container_cpu_usage_seconds_total",
        {"rate": True},
        {"yLabel": "Cores"},
    ),
    ("memory", "Memory per node", "container_memory_working_set_bytes", {}, {"yUnit": "bytes"}),
]
UNCHANGED = "unchanged"
UNCHANGED_RULE = (
    "A whole-run metric that every pod of the run reports with the same labels and value for the "
    "whole run is not stored as a dataset; `metrics` gives those labels and that value."
)


class PublishError(Exception):
    pass


def _utc(dt: datetime) -> str:
    return (dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt).isoformat()


def _schema(fields: Dict[str, str]) -> List[dict]:
    return [{"name": name, "type": kind} for name, kind in fields.items()]


def metric_dataset(metric: MetricToScrape, config: ScrapeConfig) -> dict:
    labels = metric.extract_field.split("-")
    labels += [label for label in ("container", "metrics_path") if getattr(metric, label)]
    return {
        "name": metric.folder_name.strip("/"),
        "datasource": DATASOURCE,
        "timeRange": {"start": _utc(config.start), "end": _utc(config.end)},
        "query": {
            "expr": metric.query.replace("$__rate_interval", config.rate_interval),
            "step": config.step,
        },
        "schema": _schema(
            {"timestamp": "datetime", "value": "float"} | dict.fromkeys(labels, "string")
        ),
    }


def run_title(run_name: str, config: ScrapeConfig) -> str:
    return f"{run_name} {config.start:%Y-%m-%d %H:%M}"


def display_title(exp: dict, run_name: str) -> str:
    """A readable title from a nimlibp2p run's params, else the run name."""
    params = exp.get("params", {})
    if not exp["experiment"]["name"].startswith(LOG_EXPERIMENTS) or "image" not in params:
        return run_name
    version = params["image"].rsplit("/", 1)[-1].partition(":")[2]
    muxer = params.get("muxer", "")
    size = params.get("message_size_bytes", 0)
    size_text = f"{size / 1000:g} KB" if size >= 1000 else f"{size} B"
    nodes, cap = params.get("num_relay_nodes"), params.get("max_connections")
    parts = [
        f"{version} {MUXERS.get(muxer, muxer)}".strip(),
        f"{size_text} messages" if size else "",
        f"{nodes} nodes" if nodes else "",
        f"cap {cap}" if cap else "",
    ] + [text.format(params[key]) for key, text in SHAPING.items() if params.get(key)]
    return ", ".join(filter(None, parts))


def scrape_label(run: Path) -> Optional[str]:
    """The name the run's scraped CSVs share (`metrics/<metric>/<label>.csv`), if one."""
    labels = {path.stem for path in (run / "metrics").glob("*/*.csv")}
    return labels.pop() if len(labels) == 1 else None


def run_pods(stack: dict) -> List[str]:
    return [
        f"{name}-{i}"
        for name, count in zip(stack["stateful_sets"], stack["nodes_per_statefulset"])
        for i in range(count)
    ]


def _window(exp: dict, name: str) -> Dict[str, str]:
    window = exp["results"][name]
    return {key: _utc(datetime.fromisoformat(window[key])) for key in ("start", "end")}


def _pods(exp: dict, ordinal: str = "[0-9]+") -> str:
    stack = exp["stack"]
    sets = "|".join(stack["stateful_sets"])
    return f'namespace="{stack["namespace"]}", pod=~"({sets})-{ordinal}"'


def _raw(name: str, selector: str, labels: List[str], window: dict) -> dict:
    by = ", ".join(["pod", *labels])
    return {
        "name": name,
        "datasource": DATASOURCE,
        "timeRange": window,
        "query": {"expr": f"max by ({by}) ({name}{{{selector}}})", "step": SCRAPE_INTERVAL},
        "schema": _schema(
            {"timestamp": "datetime", "value": "float", "pod": "string"}
            | dict.fromkeys(labels, "string")
        ),
    }


def _instant(expr: str, at: float, vm_url: str) -> List[dict]:
    for attempt in range(2):
        response = requests.get(
            f"{vm_url.rstrip('/')}/query", params={"query": expr, "time": at}, timeout=TIMEOUT_S
        )
        if response.ok:
            break
        # Cold data can run past VM's query limit once, then answer.
        logger.warning(f"VM answered {response.status_code} to `{expr}`: {response.text[:200]}")
    response.raise_for_status()
    return response.json()["data"]["result"]


def node_metrics(exp: dict, vm_url: str) -> Dict[str, List[str]]:
    """The metrics the nodes' own scrape job reported, from each statefulset's first pod."""
    end = datetime.fromisoformat(exp["results"]["stable"]["end"]).replace(tzinfo=timezone.utc)
    first = _pods(exp, "0")
    found = _instant(f"last_over_time({{{first}}}[300s])", end.timestamp(), vm_url)
    series = [s["metric"] for s in found]
    jobs = {s.get("job") for s in series if s["__name__"].startswith("libp2p_")}
    labels: Dict[str, set] = {}
    for s in series:
        name = s["__name__"]
        if (
            s.get("job") in jobs
            and not name.endswith("_created")
            and name != "up"
            and not name.startswith("scrape_")
        ):
            labels.setdefault(name, set()).update(
                l for l in set(s) - TARGET_LABELS if l.isidentifier()
            )
    if not labels:
        raise PublishError(f"No node metrics on {first} in the 5 min before the stable end")
    return {name: sorted(labels[name]) for name in sorted(labels)}


def _unchanged(
    selector: str, labels: List[str], window: dict, pods: List[str], vm_url: str
) -> Optional[dict]:
    """The labels and value every pod reports for `selector` over `window`, else None."""
    start, end = (datetime.fromisoformat(window[key]).timestamp() for key in ("start", "end"))
    # A range query can take samples from a scrape before `start` and a step after `end`.
    at, span = end + 30, f"{int(end - start) + 90}s"
    over = lambda agg: f"{agg}_over_time({selector}[{span}])"
    low, high = (_instant(f"{agg}({over(agg)})", at, vm_url) for agg in ("min", "max"))
    if not low or float(low[0]["value"][1]) != float(high[0]["value"][1]):
        return None
    by = ", ".join(["pod", *labels])
    sets = [s["metric"] for s in _instant(f"count by ({by}) ({over('last')})", at, vm_url)]
    reported = {s.pop("pod", None) for s in sets}
    if reported != set(pods) or len({tuple(sorted(s.items())) for s in sets}) != 1:
        return None
    return {"value": float(low[0]["value"][1]), "labels": sets[0]}


def run_datasets(
    exp: dict, metrics: Dict[str, List[str]], vm_url: str
) -> Tuple[List[dict], Dict[str, dict]]:
    """Whole-run node and pod datasets, and the metrics UNCHANGED_RULE leaves out."""
    window, pods, names = _window(exp, "complete"), _pods(exp), run_pods(exp["stack"])
    cadvisor = f'{pods}, metrics_path="/metrics/cadvisor"'
    container = f'{cadvisor}, container="{exp["stack"]["container_name"]}"'
    series = (
        [(name, pods, labels) for name, labels in (metrics | KUBE_METRICS).items()]
        + [(name, container, []) for name in CONTAINER_METRICS]
        + [(name, cadvisor, []) for name in POD_METRICS]
    )

    def check(entry: tuple) -> Optional[dict]:
        name, selector, labels = entry
        return _unchanged(f"{name}{{{selector}}}", labels, window, names, vm_url)

    with ThreadPoolExecutor(4) as pool:
        found = list(pool.map(check, series))
    datasets, unchanged = [], {}
    for (name, selector, labels), same in zip(series, found):
        if same is None:
            datasets.append(_raw(name, selector, labels, window))
        else:
            unchanged[name] = same
    return datasets, unchanged


def log_datasets(exp: dict) -> List[dict]:
    """A nim-libp2p run's sends and deliveries, the rows of its summary/{sent,received}.csv."""
    if not exp["experiment"]["name"].startswith(LOG_EXPERIMENTS):
        return []
    query = {"namespace": exp["stack"]["namespace"], "tracer": "nimlibp2p"}
    return [
        {
            "name": pattern,
            "datasource": LOGS_DATASOURCE,
            "timeRange": _window(exp, "complete"),
            "query": query | {"pattern": pattern},
            "schema": _schema(fields),
        }
        for pattern, fields in LOG_FIELDS.items()
    ]


def run_panels(exp: dict, datasets: List[str]) -> List[dict]:
    """A nim-libp2p run's standard panels, for the datasets it stores; bootstrap nodes left out."""
    if not exp["experiment"]["name"].startswith(LOG_EXPERIMENTS):
        return []
    stack = exp["stack"]
    node_sets = [
        (name, count)
        for name, count in zip(stack["stateful_sets"], stack["nodes_per_statefulset"])
        if "bootstrap" not in name
    ]
    pods = f"^({'|'.join(name for name, _ in node_sets)})-[0-9]+$"
    panels = [
        (
            "latency-cdf",
            "Delivery latency",
            "cdf",
            "received",
            {"value": "delayMs", "filter": {"pod_name": pods}},
            {"xLabel": "Delivery latency (ms)", "yLabel": "Share of deliveries"},
        ),
        (
            "nodes-reached",
            "Nodes reached per message",
            "bar",
            "received",
            {
                "groupBy": "msgId",
                "value": "pod_name",
                "orderBy": "sentAt",
                "groupsFrom": "sent",
                "groupsOrderBy": "timestamp",
                "filter": {"pod_name": pods},
            },
            {
                "xLabel": "Message, in publish order",
                "yLabel": "Nodes",
                "yMin": 0,
                "yMax": sum(count for _, count in node_sets),
            },
        ),
    ] + [
        (
            name,
            title,
            "band",
            dataset,
            {"x": "timestamp", "y": "value"}
            | extra
            | {"filter": {"pod": pods} | extra.get("filter", {})},
            style,
        )
        for name, title, dataset, extra, style in NODE_BANDS
    ]
    return [
        {
            "name": name,
            "title": title,
            "type": kind,
            "dataset": dataset,
            "transform": transform,
            "style": style,
            "publish": True,
        }
        | ({"echarts_options": {"xAxis": {"axisLabel": {"show": False}}}} if kind == "bar" else {})
        for name, title, kind, dataset, transform, style in panels
        if dataset in datasets
    ]


def run_files(run: Path) -> dict:
    """The run's events, without experiment dumps and per-message sends, and its deployed specs."""
    events = run / "events.log"
    lines = events.read_text().splitlines() if events.exists() else []
    kept = [
        e
        for e in map(json.loads, filter(None, lines))
        if e.get("event") not in ("metadata", "publish", "send")
    ]
    specs = {
        path.name: path.read_text() for path in sorted((run / "deployment_yamls").glob("*.yaml"))
    }
    return {"events": kept, "deployment": specs}


def experiment_body(
    exp: dict,
    config: ScrapeConfig,
    run_name: str,
    label: Optional[str] = None,
    extra: List[dict] = (),
    metadata: Optional[dict] = None,
    panels: List[dict] = (),
) -> dict:
    """The scraped metrics over the stable window, as the local CSVs, then `extra` datasets."""
    stack = exp.get("stack", {})
    return {
        "title": run_title(run_name, config),
        "display_title": display_title(exp, run_name),
        "family": exp["experiment"]["name"],
        "date": f"{config.start:%Y-%m-%d}",
        "docker_image": exp.get("params", {}).get("image"),
        # The dashboard's log fetch reads statefulsets, nodes, namespace and container_name.
        "metadata": {"run": run_name, "experiment": exp["experiment"]["name"]}
        | {key: exp[key] for key in ("params", "code", "stack", "results") if key in exp}
        | ({SCRAPE_LABEL: label} if label else {})
        | {
            "statefulsets": stack.get("stateful_sets"),
            "nodes": stack.get("nodes_per_statefulset"),
            "namespace": stack.get("namespace"),
            "container_name": stack.get("container_name"),
        }
        | (metadata or {}),
        "datasets": [metric_dataset(metric, config) for metric in config.metrics_to_scrape]
        + list(extra),
        "panels": list(panels),
        "publish": False,
    }


def logged_messages(run: Path) -> Optional[int]:
    """Distinct messages in the run's summary CSVs, or None without their message ids."""
    ids = set()
    for name in LOG_FIELDS:
        path = run / SUMMARY / f"{name}.csv"
        if not path.exists():
            return None
        with open(path, newline="") as f:
            rows = csv.DictReader(f)
            if "msgId" not in (rows.fieldnames or ()):
                return None
            ids.update(row["msgId"] for row in rows)
    return len(ids)


def run_summary(exp: dict, run: Path) -> dict:
    """Delivery and latency as the run's own analysis reports them."""
    summary = {}
    cross = run / CROSS_CHECK
    if cross.exists():
        params = exp.get("params", {})
        messages = logged_messages(run)
        if messages is None:
            messages = params.get("num_messages", 0)
        expected = messages * params.get("num_relay_nodes", 0)
        summary["delivery"] = {"expected": expected} | json.loads(cross.read_text())
    latency = latency_percentiles(run)
    if latency:
        summary["latency_ms"] = latency
    return summary


def run_body(exp: dict, run: Path) -> dict:
    """Everything published for one run folder."""
    config = run_scrape_config(exp, name=run.name)
    datasets, unchanged = run_datasets(exp, node_metrics(exp, config.url), config.url)
    metadata = run_files(run) | {
        UNCHANGED: {"rule": UNCHANGED_RULE, "metrics": unchanged},
        "summary": run_summary(exp, run),
    }
    extra = datasets + log_datasets(exp)
    panels = run_panels(exp, [dataset["name"] for dataset in extra])
    return experiment_body(exp, config, run.name, scrape_label(run), extra, metadata, panels)


def expected_rows(body: dict, run: Path) -> Dict[str, int]:
    """Row counts the log datasets must match: the run's own summary CSVs."""
    counts = {}
    for dataset in body["datasets"]:
        if dataset["datasource"] != LOGS_DATASOURCE:
            continue
        path = run / SUMMARY / f"{dataset['name']}.csv"
        if not path.exists():
            logger.warning(f"`{run.name}` has no {path.name}; only checking it got rows")
            continue
        with open(path, newline="") as f:
            counts[dataset["name"]] = sum(1 for _ in csv.reader(f)) - 1
    return counts


def _find(title: str, url: str) -> Optional[dict]:
    response = requests.get(f"{url}/experiments", timeout=TIMEOUT_S)
    response.raise_for_status()
    return next((e for e in response.json() if e["title"] == title), None)


def _left(title: str, deadline: float) -> float:
    """Seconds left to wait for `title`; raises once there are none."""
    left = deadline - time.monotonic()
    if left <= 0:
        raise PublishError(
            f"`{title}` is still being processed after {SETTLE_LIMIT_S} s; "
            "check it on the dashboard or delete it"
        )
    return left


def _settled(title: str, url: str) -> Optional[dict]:
    """The experiment once the dashboard has finished processing it, or None if it removed it."""
    deadline = time.monotonic() + SETTLE_LIMIT_S
    experiment = _find(title, url)
    while experiment is not None and experiment.get("processing"):
        logger.info(f"`{title}` is still being processed; checking again in {SETTLE_POLL_S} s")
        time.sleep(min(SETTLE_POLL_S, _left(title, deadline)))
        response = requests.get(
            f"{url}/experiments/{experiment['id']}", timeout=min(TIMEOUT_S, _left(title, deadline))
        )
        if response.status_code == 404:
            return None
        response.raise_for_status()
        experiment = response.json()
    return experiment


def _windows(experiment: dict) -> Dict[str, Tuple[str, ...]]:
    """Each dataset's time range in UTC; the dashboard returns them without a zone."""
    return {
        d["name"]: tuple(_utc(datetime.fromisoformat(d["timeRange"][k])) for k in ("start", "end"))
        for d in experiment["datasets"]
    }


def _differs(body: dict, experiment: dict) -> List[str]:
    """Datasets missing on one side, or stored over another time range than `body` asks."""
    sent, stored = _windows(body), _windows(experiment)
    return sorted(n for n in sent.keys() | stored.keys() if sent.get(n) != stored.get(n))


def _bad_datasets(
    experiment_id: str, names: List[str], url: str, expected: Dict[str, int]
) -> List[str]:
    """Datasets stored empty, or with other row counts than the run's CSVs."""
    bad = []
    for name in names:
        response = requests.get(
            f"{url}/experiments/{experiment_id}/datasets/{name}/data", timeout=TIMEOUT_S
        )
        if response.status_code == 404:
            bad.append(f"{name} (not stored)")
            continue
        response.raise_for_status()
        rows = len(response.json()["data"])
        if not rows or rows != expected.get(name, rows):
            bad.append(f"{name} ({rows} rows, expected {expected.get(name, 'some')})")
    return bad


def publish(
    body: dict, token: str, url: str = DASHBOARD_URL, expected: Dict[str, int] = None
) -> str:
    """Create the experiment and check every dataset's rows, or check the one already there."""
    headers, title, expected = {"Authorization": f"Bearer {token}"}, body["title"], expected or {}
    try:
        response = requests.post(
            f"{url}/experiments", json=body, headers=headers, timeout=CREATE_TIMEOUT_S
        )
    except requests.ReadTimeout:
        logger.warning(f"`{title}` got no answer in {CREATE_TIMEOUT_S[1]} s; waiting for it")
        response = None
    if response is None or response.status_code == 409:
        existing = _settled(title, url)
        if existing is None:
            raise PublishError(f"`{title}` failed on the dashboard, which removed it")
        differs = _differs(body, existing) if response is None else []
        if differs:
            raise PublishError(f"`{title}` on the dashboard is not this publish: {differs} differ")
        names = [d["name"] for d in existing["datasets"]]
        missing = [d["name"] for d in body["datasets"] if d["name"] not in names]
        if missing:
            logger.warning(f"`{title}` is already on the dashboard without {missing}; not added")
        # Never deleted here: it may hold data VM no longer has.
        bad = _bad_datasets(existing["id"], names, url, expected)
        if bad:
            raise PublishError(f"`{title}` is already on the dashboard with {bad}")
        logger.info(f"`{title}` is already on the dashboard as {existing['id']}")
        return existing["id"]
    if not response.ok:
        raise PublishError(f"`{title}` got {response.status_code}: {response.text[:500]}")

    experiment_id = response.json()["id"]
    try:
        bad = _bad_datasets(experiment_id, [d["name"] for d in body["datasets"]], url, expected)
        if bad:
            raise PublishError(f"`{title}` got {bad}; removed it")
    except Exception:
        requests.delete(
            f"{url}/experiments/{experiment_id}", headers=headers, timeout=TIMEOUT_S
        ).raise_for_status()
        raise

    logger.info(f"`{title}` is on the dashboard as {experiment_id}")
    return experiment_id


def unpublishable(exp: dict) -> Optional[str]:
    """Why a run stays off the dashboard, or None if it can go there."""
    # The bridge leaves out `duration` when the window is inverted.
    if not exp.get("results", {}).get("stable", {}).get("duration"):
        return "it has no stable window"
    code = exp.get("code")
    if not code:
        return "no 10ksim commit was recorded"
    if not code.get("clean"):
        return f"10ksim had uncommitted changes on top of {code['commit'][:7]}"
    if not code.get("pushed"):
        return f"10ksim {code['commit'][:7]} was not pushed"
    return None


def publish_run_metrics(exp: dict, run: Path) -> Optional[str]:
    """Publish this run's metrics, logs and specs. Logs failures, never raises."""
    reason = unpublishable(exp)
    if reason:
        logger.warning(f"`{run.name}` is not on the dashboard: {reason}")
        return None
    token = os.environ.get(TOKEN_ENV)
    if not token:
        logger.warning(f"{TOKEN_ENV} is not set; `{run.name}` is not on the dashboard")
        return None
    try:
        body = run_body(exp, run)
        return publish(body, token, expected=expected_rows(body, run))
    except Exception:
        logger.exception(f"Publishing `{run.name}` to the dashboard failed")
        return None
