"""Delivery process metrics and discovery counters. Never combine unlike byte layers."""

import math
import re
from collections import defaultdict
from statistics import median

NAMES = {
    "process_cpu_seconds_total": "cpu_seconds",
    "process_resident_memory_bytes": "rss_bytes",
    "process_start_time_seconds": "process_start",
    "cd_message_bytes_sent_total": "service_sent_bytes",
    "cd_message_bytes_received_total": "service_reply_bytes",
    "kad_message_bytes_sent_total": "kad_sent_bytes",
    "kad_message_bytes_received_total": "kad_received_bytes",
    "cd_registrar_ads_expired_total": "ads_expired",
    "cd_registrar_cache_ads": "cached_ads",
    "cd_register_responses_total": "registration_responses",
    "cd_lookup_requests_total": "lookups",
    "pod_rx_bytes": "pod_rx_bytes",
    "pod_tx_bytes": "pod_tx_bytes",
}


DISCV5_BYTES = "discv5_network_bytes_total"
# Keep the in-pod filter in sync with the parser. Pod bytes come from /proc/net/dev.
METRIC_PATTERN = (
    "^(" + "|".join([DISCV5_BYTES, *(key for key in NAMES if not key.startswith("pod_"))]) + ")[{ ]"
)


def snapshot(text: str) -> dict[str, float]:
    values = defaultdict(float)
    for line in text.splitlines():
        fields = line.split()
        if len(fields) < 2:
            continue
        name = fields[0].partition("{")[0]
        key = NAMES.get(name)
        if name == DISCV5_BYTES:
            match = re.search(r'direction="(in|out)"', fields[0])
            if match:
                key = f"discv5_{match[1]}_bytes"
        if key:
            try:
                value = float(fields[1])
            except ValueError:
                continue
            if math.isfinite(value) and value >= 0:
                values[key] += value
    return dict(values)


def outgoing(values, backend):
    """Require all components from the same observation."""
    keys = (
        ("discv5_out_bytes",) if backend == "discv5" else ("kad_sent_bytes", "service_sent_bytes")
    )
    if all(key in values for key in keys):
        return {"discovery_out_bytes": sum(values[key] for key in keys)}
    return {}


def summarize(rows):
    return {
        key: {"available": len(values), "median": median(values)}
        for key in sorted({key for row in rows for key in row})
        if (values := [row[key] for row in rows if key in row])
    }
