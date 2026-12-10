from src.analysis.mesh_analysis.readers.tracers.service_discovery_tracer import (
    ServiceDiscoveryTracer,
)


def test_extract_found_peer_discovery_time_returns_elapsed_ms():
    tracer = ServiceDiscoveryTracer()
    parsed_logs = [
        ("928",),
        ("14",),
        ("2500",),
    ]

    result = tracer._extract_found_peer_discovery_time(parsed_logs)

    assert result["elapsedMs"].tolist() == ["928", "14", "2500"]
