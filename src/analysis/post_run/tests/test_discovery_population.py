from src.analysis.post_run.discovery.population import align_curve, reconstruct


def test_sightings_survive_origin_changes_and_eviction_but_exclude_self_and_bootstrap():
    observer = {"backend": "service", "initial": {"peer_id": "self"}}
    unknown = {"origins": ["UnknownOrigin"], "connected": False}
    tagged = {"origins": ["Kademlia"], "connected": True}

    def poll(t, **changes):
        return {
            "elapsed_seconds": t,
            "request_started_seconds": t - 0.1,
            "timestamp": "unused",
            "added": {},
            "updated": {},
            "removed": [],
            **changes,
        }

    samples = [
        poll(1, added={"self": tagged, "bootstrap": tagged, "other": unknown}),
        poll(2, updated={"other": tagged}),
        poll(3, removed=["other"]),
    ]
    curve = reconstruct(observer, samples, {"self", "other"}, duration=3)
    assert [point["discovered"] for point in curve] == [1, 1, 1]
    assert [point["known"] for point in curve] == [1, 1, 0]
    assert [point["connected"] for point in curve] == [0, 1, 0]
    assert [point["discovered_backend"] for point in curve] == [0, 1, 1]


def test_missing_failed_and_stale_observations_are_gaps_even_at_the_end():
    first = {"elapsed_seconds": 1, "error": None, "discovered": 0}
    failed = {"elapsed_seconds": 11, "error": "timeout"}
    last = {"elapsed_seconds": 21, "error": None, "discovered": 3}
    grid = [0, 10, 20, 30, 40]
    assert align_curve([first, failed, last], grid, max_age=15) == [None, first, None, last, None]
