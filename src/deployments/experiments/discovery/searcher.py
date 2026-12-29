"""Observe a fresh searcher from its native discovery start until success or deadline."""

import asyncio
import json
import logging
from datetime import datetime, timedelta

from kubernetes.client import ApiException
from urllib3.exceptions import HTTPError

from src.analysis.metrics.discovery import snapshot
from src.deployments.core.k8s_cleanup import get_cleanup
from src.deployments.waku.builders.discovery import METRICS_PORT
from src.deployments.waku.builders.targeted import NETWORK, participant
from src.deployments.waku.discovery.client import peer_id, stable_inventory
from src.deployments.waku.discovery.network import write_json
from src.deployments.waku.discovery.target_client import utcnow

logger = logging.getLogger(__name__)


async def run_searcher(exp, client, record, previous_probe_ids):
    index, backend, pod = record["trial"], record["backend"], record["pod"]
    folder = exp.output_folder / "trials" / str(index) / backend
    folder.mkdir(parents=True, exist_ok=True)
    nodes = participant(exp.namespace, exp.config, backend, record["discovery_entries"], index)
    try:
        start = await start_searcher(exp, client, nodes, folder, record, previous_probe_ids)
        await poll_searcher(exp.config, client, pod, start, folder, record)
        await capture_resources(client, pod, start, record)
        # Sample after polling so the clock diagnostic cannot delay a peer sighting.
        record.update(await client.clock_offset(pod))
        await verify_searcher(client, record)
        record["status"] = "completed"
    except asyncio.CancelledError:
        record["error"] = "Observation cancelled"
        raise
    except Exception as error:
        record["error"] = str(error)
        exp.fail_run(f"Discovery {backend} trial {index}: {error}")
        logger.exception("Discovery %s trial %s failed", backend, index)
    finally:
        await save_logs(client, folder, record, exp.config.capture_debug_logs)
        await _delete_searcher(exp, nodes, record)
        write_json(folder / "trial.json", record)
        exp.log_event({"event": "discovery_finished", **record})
    return record


async def _delete_searcher(exp, nodes, record):
    backend, index = record["backend"], record["trial"]
    name = nodes.metadata.name
    cleanup = get_cleanup(exp.api_client, exp.namespace, [nodes.to_dict()])
    try:
        await asyncio.to_thread(cleanup)
    except Exception as error:
        record["cleanup_error"] = str(error)
        record["status"] = "invalid"
        exp.fail_run(f"Discovery {backend} trial {index} cleanup: {error}")
        logger.exception("Could not clean up %s", name)


def trial_record(config, pair, backend, preparation):
    index = pair["trial"]
    arm = pair["backends"][backend]
    entry = arm["searcher_entry_point"]
    return {
        "trial": index,
        "pod": NETWORK.name(backend, f"probe-{index}") + "-0",
        "backend": backend,
        "status": "invalid",
        "duration_seconds": config.duration_seconds,
        "target_peer": arm["target_peer"],
        "target_service_id": config.target_service_id,
        "discovery_entries": entry["entries"],
        "entry_pod": entry["pod"],
        "target_started_at": preparation.get("backend_started_at"),
        "registration_valid_until": (
            pair["provider_registration_at_search"]["valid_until"] if backend == "service" else None
        ),
        "admission_mode": config.admission_mode,
        "admission_parameters": (config.admission_parameters if backend == "service" else None),
        "relay_peer_target": config.relay_peer_target,
        "max_connections": config.max_connections,
        "provider_preparation": dict(preparation),
        "log_time_source": "native_json",
    }


async def start_searcher(exp, client, nodes, folder, record, previous_probe_ids):
    pod, backend = record["pod"], record["backend"]
    target_started_at = record["target_started_at"]
    # Start polling before readiness; waiting for a mesh would bias the result.
    client.observe_logs(pod, folder / "evidence.log")
    await exp.deploy(nodes, wait_for_ready=False)
    start = await client.wait_for_start(pod, backend, exp.config.startup_timeout)
    record["backend_started_at"] = start.isoformat()
    if target_started_at is not None:
        record["target_age_at_search_seconds"] = (
            start - datetime.fromisoformat(target_started_at)
        ).total_seconds()
    end = start + timedelta(seconds=exp.config.duration_seconds)
    record["observation_ends_at"] = end.isoformat()
    # Deployment can consume the margin left by the pre-round registration check.
    if backend == "service" and end >= datetime.fromisoformat(record["registration_valid_until"]):
        raise ValueError("Target registration does not cover the full search window")
    initial_probe = (await client.inventory([pod]))[pod]
    record["probe_initial"] = initial_probe
    if initial_probe["restarts"] or initial_probe["peer_id"] in previous_probe_ids:
        raise ValueError("Probe restarted or reused a previous trial's identity")
    previous_probe_ids.add(initial_probe["peer_id"])
    exp.log_event({"event": "discovery_started", **record})
    return start


async def capture_resources(client, pod, start, record):
    # One final read, outside the timed search, even for sub-scrape trials.
    try:
        metrics = await asyncio.wait_for(client.get(pod, "/metrics", port=METRICS_PORT), 3)
        record["process_snapshot"] = snapshot(metrics)
        record["snapshot_seconds"] = (utcnow() - start).total_seconds()
    except Exception as error:
        record["snapshot_error"] = str(error) or type(error).__name__
        logger.warning("Missing metrics snapshot for %s: %s", pod, error)


async def verify_searcher(client, record):
    pod = record["pod"]
    initial_probe = record["probe_initial"]
    probe = (await client.inventory([pod]))[pod]
    record["probe"] = probe
    if probe["restarts"] or stable_inventory({pod: probe}) != stable_inventory(
        {pod: initial_probe}
    ):
        raise ValueError("Probe changed identity, image, UID, addresses, or restarted")


async def save_logs(client, folder, record, debug):
    pod, entry_pod = record["pod"], record["entry_pod"]
    await client.stop_observing(pod)
    try:
        (folder / "probe.log").write_text(await client.logs(pod))
    except Exception:
        logger.exception("Could not capture %s logs", pod)
    if debug:
        try:
            (folder / "probe_debug.log").write_text(await client.logs(pod, debug=True))
        except Exception:
            logger.exception("Could not capture %s main-container diagnostics", pod)
        if entry_pod is not None:
            try:
                (folder / "entry_point.log").write_text(await client.logs(entry_pod))
            except Exception:
                logger.exception("Could not capture %s entry-point logs", entry_pod)


async def read_peers(client, pod, elapsed, duration):
    sample = {"request_started_seconds": elapsed()}
    try:
        remaining = max(0.001, duration - elapsed())
        peers = await asyncio.wait_for(client.get(pod, "/admin/v1/peers"), remaining)
        if not isinstance(peers, list) or any(
            not isinstance(peer, dict) or not {"multiaddr", "origin", "connected"} <= peer.keys()
            for peer in peers
        ):
            raise ValueError("Admin API must return peers with multiaddr, origin, connected")
        sample["peers"] = peers
    except ApiException as error:
        if error.status in (401, 403):
            raise
        sample["error"] = f"HTTP {error.status}: {error.reason}"
    except HTTPError as error:
        sample["error"] = f"API transport error: {error}"
    except asyncio.TimeoutError:
        sample["error"] = "REST read exceeded the remaining observation window"
    sample["elapsed_seconds"] = elapsed()
    return sample


def found_target(sample, target_id):
    for entry in sample.get("peers", []):
        try:
            if peer_id(entry["multiaddr"]) == target_id:
                return True
        except (ValueError, AttributeError):
            continue
    return False


def search_clock(start, record):
    loop = asyncio.get_running_loop()
    offset = (utcnow() - start).total_seconds()
    record["polling_started_seconds"] = offset
    if offset < 0:
        raise ValueError(
            "Backend timestamp is in the future; synchronize cluster/controller clocks"
        )
    anchor = loop.time()
    return lambda: offset + loop.time() - anchor


async def poll_searcher(config, client, pod, start, folder, record):
    elapsed = search_clock(start, record)
    successful, stop_reason = await _collect_samples(
        config, client, pod, start, folder, record, elapsed
    )
    outcome = {
        "stop_reason": stop_reason,
        "observed_duration_seconds": min(elapsed(), config.duration_seconds),
        "sampling_finished_seconds": elapsed(),
        "observation_stopped_at": utcnow().isoformat(),
    }
    record.update(outcome)
    if not successful:
        raise TimeoutError("No successful peer-store samples within the observation window")
    return outcome


async def _sample_once(config, client, pod, start, record, elapsed):
    target = record.get("target_peer") if config.stop_when_found else None
    backend = record.get("backend")
    hit = None
    if target and backend == "service":
        hit = client.cached_service_lookup_hit(
            pod, target["peer_id"], record["target_service_id"], start, config.duration_seconds
        )
    # Always take a final peer-store sample after a native lookup hit.
    sample = await read_peers(client, pod, elapsed, config.duration_seconds)
    sample["timestamp"] = utcnow().isoformat()
    in_window = sample["elapsed_seconds"] <= config.duration_seconds
    reason = None
    if hit is not None:
        reason = "service_lookup_found"
    elif target and backend == "discv5" and in_window and found_target(sample, target["peer_id"]):
        reason = "target_peer_found"
    return sample, reason


async def _collect_samples(config, client, pod, start, folder, record, elapsed):
    next_poll = elapsed()
    successful = 0
    with (folder / "samples.jsonl").open("w") as output:
        while elapsed() < config.duration_seconds:
            sample, reason = await _sample_once(config, client, pod, start, record, elapsed)
            output.write(json.dumps(sample) + "\n")
            output.flush()
            if "peers" in sample and sample["elapsed_seconds"] <= config.duration_seconds:
                successful += 1
            if reason:
                return successful, reason
            next_poll = max(next_poll + config.poll_interval_seconds, elapsed())
            delay = min(next_poll, config.duration_seconds) - elapsed()
            if delay > 0:
                await asyncio.sleep(delay)
    return successful, "deadline"
