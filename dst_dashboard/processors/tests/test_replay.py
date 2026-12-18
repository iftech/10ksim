import pytest

from dst_dashboard.processors.replay import build_replay

METADATA = {
    "statefulsets": ["bootstrap", "pod"],
    "nodes": [1, 3],
    "events": [{"event": "start_messages", "timestamp": "2026-11-19 09:00:00"}],
}


def _datasets(**extra):
    sends = [("09:00:01", 7, "pod-1"), ("09:00:00", 5, "pod-0")]
    received = [
        # msgId, receiver, receiver time, publisher's sentAt
        (5, "pod-1", "09:00:00.020", "09:00:00.000"),
        (5, "pod-10", "09:00:00.300", "09:00:00.000"),
        (5, "pod-1", "09:00:00.090", "09:00:00.000"),
        (5, "pod-0", "09:00:00.000", "09:00:00.000"),
        (7, "pod-0", "09:00:01.010", "09:00:01.000"),
    ]
    pods = ["pod-10", "bootstrap-0", "pod-1", "pod-0", "other-0"]
    data = {
        "sent": [{"timestamp": f"2026-11-19T{t}", "msgId": m, "pod_name": p} for t, m, p in sends],
        "received": [
            {"timestamp": f"2026-11-19T{t}", "msgId": m, "pod_name": p, "sentAt": f"2026-11-19T{s}"}
            for m, p, t, s in received
        ],
        "kube_pod_info": [
            {"timestamp": "2026-11-19T08:00:00", "pod": p, "node": "h"} for p in pods
        ],
        "container_cpu_cfs_periods_total": [
            {"timestamp": f"2026-11-19T09:00:{s:02d}", "value": v, "pod": "pod-0"}
            for s, v in ((0, 100), (30, 300))
        ],
        "container_cpu_cfs_throttled_periods_total": [
            {"timestamp": f"2026-11-19T09:00:{s:02d}", "value": v, "pod": "pod-0"}
            for s, v in ((0, 10), (30, 60))
        ],
    }
    return lambda name: (data | extra).get(name)


def test_messages_in_publish_order_with_latency_from_the_publishers_timestamp():
    replay = build_replay(_datasets(), METADATA, first=0, count=2)

    assert replay["nodes"]["name"] == ["pod-0", "pod-1", "pod-10", "bootstrap-0"]
    first, second = replay["msgs"]
    assert (first["i"], first["pub"], first["t0"]) == (0, 0, 0)
    # The publisher's own line is left out, and a node's first copy counts.
    assert first["lat"] == [None, 20.0, 300.0, None]
    assert (first["n"], first["max"], first["slow"]) == (2, 300.0, 1)
    assert (second["i"], second["pub"], second["t0"], second["lat"][0]) == (1, 1, 1000.0, 10.0)
    assert replay["marks"] == {"start_messages": 0}
    # 50 of 200 periods throttled between the two scrapes.
    assert replay["metrics"]["throttle"][0] == [[30.0], [25.0]]


def test_a_window_past_the_last_send_is_refused():
    with pytest.raises(ValueError, match="the run has 2 sends"):
        build_replay(_datasets(), METADATA, first=2, count=60)
