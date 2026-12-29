import csv
import json

from src.analysis.post_run.discovery.targeted import write_pair_results
from src.analysis.post_run.discovery.trials import summarize_service_lookup, summarize_trial


def test_pair_results_keep_clock_diagnostics_and_support_older_trials(tmp_path):
    path = tmp_path / "pair_results.csv"
    trial = {
        "trial": 0,
        "pod": "probe",
        "backend": "discv5",
        "valid": True,
        "duration_seconds": 120,
    }
    timing = {
        "polling_started_seconds": 2.5,
        "clock_offset_seconds": -0.25,
        "clock_round_trip_seconds": 0.2,
    }
    write_pair_results([trial, {**trial, "trial": 1, **timing}], path)
    with path.open() as output:
        old, current = csv.DictReader(output)
    for key, value in timing.items():
        assert old[key] == ""
        assert float(current[key]) == value


def test_peer_sighting_is_not_proof_of_a_matching_service_lookup():
    start = "2026-12-14T20:00:00+00:00"
    target = {"peer_id": "provider"}
    record = {
        "backend": "service",
        "status": "completed",
        "backend_started_at": start,
        "duration_seconds": 120,
        "observed_duration_seconds": 5,
    }
    peer = {"multiaddr": "/ip4/10.0.0.1/tcp/60000/p2p/provider", "origin": "UnknownOrigin"}
    trial = summarize_trial(
        record, [{"elapsed_seconds": 1, "peers": [peer]}], {"provider"}, 1, target
    )
    assert trial["target_peer"]["seconds"] == 1

    def lookup(provider, service):
        return json.dumps(
            {
                "ts": "2026-12-14T20:00:03+00:00",
                "msg": "Peer added via service discovery",
                "source": "service lookup",
                "peerId": provider,
                "protocols": [service],
            }
        )

    logs = "\n".join(
        [
            json.dumps({"ts": start, "msg": "Kademlia discovery started"}),
            lookup("other", "/rare"),
            lookup("provider", "/ordinary"),
        ]
    )
    missing = summarize_service_lookup(trial, logs, target, "/rare")
    assert not missing["available"] and not missing["censored"]
    logs += "\n" + lookup("provider", "/rare")
    assert summarize_service_lookup(trial, logs, target, "/rare")["seconds"] == 3


def test_timeout_requires_a_successful_poll_and_excludes_late_sightings():
    record = {"backend": "discv5", "status": "completed", "duration_seconds": 120}
    late = {"elapsed_seconds": 121, "peers": [{"multiaddr": "/ip4/10.0.0.1/tcp/60000/p2p/target"}]}
    target = {"peer_id": "target"}
    assert not summarize_trial(record, [late], {"target"}, 1, target)["valid"]
    samples = [{"elapsed_seconds": 119, "peers": []}, late]
    result = summarize_trial(record, samples, {"target"}, 1, target)
    assert result["target_peer"]["censored"] and not result["target_peer"]["found"]
