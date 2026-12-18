"""Match native lookup evidence online and when replaying archived trials."""

import json
from datetime import datetime

from .client import START_MARKERS
from .config import Backend


def log_events(logs: str):
    """Read native JSON journals or historical JSON with authentic CRI prefixes."""
    for line in logs.splitlines():
        try:
            if line.lstrip().startswith("{"):
                event = json.loads(line)
                timestamp = event["ts"]
            else:
                timestamp, _, message = line.partition(" ")
                event = json.loads(message)
            time = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
        except (ValueError, TypeError, KeyError, AttributeError):
            continue
        if isinstance(event, dict) and time.tzinfo is not None:
            yield time, event


def service_lookup_matches(event: dict, provider_id: str, service_id: str) -> bool:
    return (
        event.get("msg") == "Peer added via service discovery"
        and event.get("source") == "service lookup"
        and event.get("peerId") == provider_id
        and isinstance(event.get("protocols"), list)
        and service_id in event["protocols"]
    )


def backend_start(logs: str, backend: Backend) -> datetime | None:
    """Use a preserved native event timestamp, or CRI timestamps for historical logs."""
    for timestamp, event in log_events(logs):
        if event.get("msg") == START_MARKERS[backend]:
            return timestamp
    # Retain support for historical plain-text messages with a real CRI timestamp.
    for line in logs.splitlines():
        if line.lstrip().startswith("{"):
            continue
        timestamp, _, message = line.partition(" ")
        if START_MARKERS[backend] not in message:
            continue
        start = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
        if start.tzinfo is None:
            raise ValueError("Backend startup log has no timezone")
        return start
    return None
