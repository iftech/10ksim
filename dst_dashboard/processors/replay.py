"""Message replay for one run from its stored datasets, as runs/logos-messaging/viz delivery mode."""

from collections import defaultdict
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple

SLOW_MS = 250
NODE_METRICS = {
    "mesh": "libp2p_gossipsub_peers_per_topic_mesh",
    "peers": "libp2p_peers",
    "prune": "libp2p_pubsub_received_prune_total",
}
THROTTLED = "container_cpu_cfs_throttled_periods_total"
PERIODS = "container_cpu_cfs_periods_total"
MARKS = ("start_messages", "publisher_messages_finished")

Rows = List[Dict[str, Any]]
Series = List[Tuple[float, float]]


def _ms(stamp: str) -> float:
    """Epoch ms of a stored UTC timestamp."""
    dt = datetime.fromisoformat(stamp.replace(" ", "T").replace("Z", "+00:00"))
    return (dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)).timestamp() * 1000


def _per_pod(rows: Optional[Rows], pods: Dict[str, int]) -> Dict[str, Series]:
    """Each pod's samples in time order, summed over the series it reports."""
    per = defaultdict(lambda: defaultdict(float))
    for row in rows or []:
        if row.get("pod") in pods and row.get("value") is not None:
            per[row["pod"]][_ms(row["timestamp"])] += row["value"]
    return {pod: sorted(samples.items()) for pod, samples in per.items()}


def _throttled(throttled: Dict[str, Series], periods: Dict[str, Series]) -> Dict[str, Series]:
    """Share of CFS periods throttled between consecutive scrapes, in percent."""
    out = {}
    for pod in throttled.keys() & periods.keys():
        total = dict(periods[pod])
        points = [(t, v, total[t]) for t, v in throttled[pod] if t in total]
        out[pod] = [
            (t, 100 * (v - pv) / (q - pq))
            for (_, pv, pq), (t, v, q) in zip(points, points[1:])
            if q > pq
        ]
    return out


def _increase(series: Series) -> Series:
    return [(t, max(v - pv, 0)) for (_, pv), (t, v) in zip(series, series[1:])]


def _node_order(metadata: dict, hosts: Dict[str, str]) -> List[str]:
    """The largest statefulset by ordinal, then the others (bootstrap)."""
    sets = dict(zip(metadata.get("statefulsets") or [], metadata.get("nodes") or []))
    main = max(sets, key=sets.get) if sets else ""
    names = [pod for pod in hosts if pod.rsplit("-", 1)[0] in sets]

    def key(pod: str):
        prefix, _, ordinal = pod.rpartition("-")
        return prefix != main, prefix, int(ordinal) if ordinal.isdigit() else 0

    return sorted(names, key=key)


def _messages(sent: Rows, received: Rows, idx: Dict[str, int], first: int, count: int):
    """Deliveries of sends [first, first + count) in publish order, latency from the publisher's sentAt."""
    sends = sorted((_ms(r["timestamp"]), r["msgId"], r["pod_name"]) for r in sent)
    selected = sends[first : first + count]
    if not selected:
        raise ValueError(f"No messages from #{first}: the run has {len(sends)} sends")
    k_of = {mid: k for k, (_, mid, _) in enumerate(selected)}
    sent_at, got = {}, defaultdict(dict)
    for row in received:
        k, p = k_of.get(row["msgId"]), idx.get(row["pod_name"])
        if k is None or p is None:
            continue
        t = _ms(row["timestamp"])
        sent_at[k] = _ms(row["sentAt"])
        got[k][p] = min(t, got[k].get(p, t))

    origin = int(sent_at.get(0, selected[0][0]))
    msgs, last = [], 0.0
    for k, (published, mid, pod) in enumerate(selected):
        pub, t0 = idx.get(pod, -1), sent_at.get(k, published)
        lat = [None] * len(idx)
        for p, t in got[k].items():
            if p != pub:
                lat[p] = round(t - t0, 1)
        lats = [v for v in lat if v is not None]
        start = round(t0 - origin, 1)
        last = max(last, start + max(lats, default=0))
        msgs.append(
            {
                "i": first + k,
                "h": str(mid)[:10],
                "pub": pub,
                "t0": start,
                "prop": round(published - t0, 1),
                "n": len(lats),
                "max": max(lats, default=None),
                "slow": sum(v > SLOW_MS for v in lats),
                "lat": lat,
            }
        )
    window = [msgs[0]["t0"] - 1000, max(msgs[-1]["t0"] + 4000, last + 500)]
    return origin, msgs, window, len(sends)


def build_replay(
    get_dataset: Callable[[str], Optional[Rows]], metadata: dict, first: int, count: int
) -> Dict[str, Any]:
    """The replay viewer's data for sends [first, first + count) of a nim-libp2p run."""
    sent, received = get_dataset("sent"), get_dataset("received")
    if not sent or not received:
        raise ValueError("The run has no stored sends and deliveries")
    hosts = {}
    for row in get_dataset("kube_pod_info") or []:
        hosts.setdefault(row["pod"], row.get("node"))
    names = _node_order(metadata, hosts)
    if not names:
        raise ValueError("The run has no stored kube_pod_info for its pods")
    idx = {name: i for i, name in enumerate(names)}
    origin, msgs, window, total = _messages(sent, received, idx, first, count)

    rel = lambda ms: round((ms - origin) / 1000, 1)
    started = {}
    for row in get_dataset("kube_pod_start_time") or []:
        started.setdefault(row["pod"], row["value"] * 1000)
    earliest = min(started.values(), default=origin)

    def pack(per: Dict[str, Series]) -> list:
        out = [None] * len(names)
        for pod, series in per.items():
            out[idx[pod]] = [[rel(t) for t, _ in series], [round(v, 1) for _, v in series]]
        return out

    metrics = {key: _per_pod(get_dataset(name), idx) for key, name in NODE_METRICS.items()}
    metrics["prune"] = {pod: _increase(s) for pod, s in metrics["prune"].items()}
    throttle = _throttled(
        _per_pod(get_dataset(THROTTLED), idx), _per_pod(get_dataset(PERIODS), idx)
    )
    complete = metadata.get("results", {}).get("complete", {})
    events = metadata.get("events", [])
    marks = {e["event"]: _ms(e["timestamp"]) - origin for e in events if e.get("event") in MARKS}
    main = names[0].rpartition("-")[0]
    rollout = [e for e in events if e.get("event") == "deployment" and e.get("name") == main]
    marks |= {
        f"nodes_{n}": _ms(e["timestamp"]) - origin for n, e in zip(("deploy", "ready"), rollout)
    }
    return {
        "source": "delivery",
        "hops": False,
        "origin": origin,
        "originIso": datetime.fromtimestamp(origin / 1000, timezone.utc).isoformat(),
        "slowMs": SLOW_MS,
        "first": first,
        "total": total,
        "window": window,
        "span": [_ms(complete[k]) - origin for k in ("start", "end")] if complete else window,
        "marks": marks,
        "nodes": {
            "name": names,
            "host": [hosts.get(n) or "?" for n in names],
            "start": [rel(started.get(n, earliest)) for n in names],
        },
        "msgs": msgs,
        "metrics": {key: pack(per) for key, per in metrics.items()} | {"throttle": pack(throttle)},
    }
