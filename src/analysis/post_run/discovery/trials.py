"""Evaluate sampled sightings and native lookup evidence against the selected target."""

import math
from datetime import datetime

from src.deployments.waku.discovery.client import peer_id
from src.deployments.waku.discovery.events import backend_start, log_events, service_lookup_matches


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
            except (KeyError, ValueError, AttributeError):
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
