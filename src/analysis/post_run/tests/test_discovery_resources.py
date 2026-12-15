import io
import json
from types import SimpleNamespace

from result import Ok

from src.analysis.metrics import scrape_utils
from src.analysis.metrics.discovery import snapshot
from src.analysis.post_run.discovery.population_resources import PopulationResources
from src.analysis.post_run.discovery.targeted_resources import searcher_resources


def test_protocol_layers_and_missing_counters():
    assert (
        snapshot("""
discv5_network_bytes_total{direction="in"} 10
discv5_network_bytes_total{direction="out"} 7
cd_message_bytes_sent_total{type="Register"} 2
cd_message_bytes_sent_total{type="Lookup"} 3
cd_message_bytes_sent_created{type="Lookup"} 1234
kad_message_bytes_received_total{type="Ping"} 9
process_cpu_seconds_total NaN
""")
        == {
            "discv5_in_bytes": 10,
            "discv5_out_bytes": 7,
            "service_sent_bytes": 5,
            "kad_received_bytes": 9,
        }
    )


def test_expiry_evidence_and_resource_windows():
    rows = [
        {
            "elapsed_seconds": t,
            "metrics": f"process_cpu_seconds_total {cpu}\n"
            f"cd_registrar_ads_expired_total {expired}\npod_rx_bytes {rx}\nprocess_resident_memory_bytes {rss}",
        }
        for t, cpu, expired, rx, rss in [(890, 2, 1, 200, 4096), (900, 7, 4, 100, 8192)]
    ]
    rows[1].update(rejected=1, examples=['{"multiaddr":""}'])
    log = io.StringIO()
    resources = PopulationResources(2400, 10)
    resources.add(rows, log)
    result = resources.summary()
    assert result["per_node"]["cpu_seconds_per_second"]["median"] == 0.5
    assert result["per_node"]["peak_sampled_rss_bytes"]["median"] == 8192
    assert "pod_rx_bytes" not in result["per_node"]
    assert result["affected_nodes"] == 1
    assert json.loads(log.getvalue())["counter_changes"]["ads_expired"] == 3
    assert result["timeline"][-1]["ads_expired_per_second"] == 0.3


def test_outgoing_uses_matching_intervals_and_excludes_resets():
    readings = [(10, 20), (30, 50), (5, 100), (15, 110), (None, 300)]
    rows = [
        {
            "backend": "service",
            "elapsed_seconds": i * 10,
            "metrics": f"cd_message_bytes_sent_total {cd}\n"
            + (f"kad_message_bytes_sent_total {kad}" if kad else ""),
        }
        for i, (kad, cd) in enumerate(readings)
    ]
    resources = PopulationResources(100, 10)
    resources.add(rows, io.StringIO())
    service = resources.summary()
    timeline = service["timeline"]
    key = "mean_discovery_out_bytes_per_second"
    assert timeline[1][key] == 5
    assert timeline[1]["mean_kad_sent_bytes_per_second"] == 2
    assert timeline[1]["mean_service_sent_bytes_per_second"] == 3
    assert key not in timeline[2] and key not in timeline[4]
    assert service["per_node"]["discovery_out_bytes"]["median"] == 70


def test_searcher_cost_stops_at_success_and_preserves_snapshot_when_scrapes_fail(monkeypatch):
    cfg = SimpleNamespace(metrics_url="https://metrics.test/", metrics_step_seconds=15)
    trial = dict(
        backend="service",
        pod="probe",
        backend_started_at="1970-01-01T00:00:10+00:00",
        observed_duration_seconds=15,
        duration_seconds=120,
        process_snapshot={"kad_sent_bytes": 20, "service_sent_bytes": 3},
    )

    def query(url):
        assert "start=10.0&end=25.0&step=15" in url
        if "receive_bytes" in url:
            raise TimeoutError("offline")
        points = (
            [[10, "1"], [25, "3"], [40, "99"]] if "cpu_usage" in url else [[10, "5"], [25, "1"]]
        )
        return Ok({"data": {"result": [{"values": points}]}})

    monkeypatch.setattr(scrape_utils, "get_query_data", query)
    result = searcher_resources(cfg, "local", trial)
    metrics = result["metrics"]
    assert metrics["cpu_seconds"]["delta"] == 2
    assert metrics["received_bytes"]["reason"] == "offline"
    assert "reset" in metrics["transmitted_bytes"]["reason"]
    assert result["process_snapshot"]["discovery_out_bytes"] == 23
