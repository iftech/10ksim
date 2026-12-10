"""Run the regression readiness command against representative metrics responses."""

import os
import subprocess

import pytest

from src.deployments.libp2p.builders.helpers import readiness_probe_command_metrics


@pytest.mark.parametrize(
    "metrics,curl_status,expected_status",
    [
        ("libp2p_gossipsub_healthy_peers_topics 1\n", 0, 0),
        ("libp2p_gossipsub_healthy_peers_topics 1.0\n", 0, 0),
        ("libp2p_gossipsub_healthy_peers_topics 0\n", 0, 1),
        ("libp2p_gossipsub_healthy_peers_topics 2\n", 0, 1),
        ("libp2p_gossipsub_healthy_peers_topics NaN\n", 0, 1),
        ("libp2p_gossipsub_healthy_peers_topics\n", 0, 1),
        ("unrelated_metric 1\n", 0, 1),
        ("# HELP libp2p_gossipsub_healthy_peers_topics Number of healthy topics\n", 0, 1),
        ("", 0, 1),
        ("libp2p_gossipsub_healthy_peers_topics 1\n", 22, 1),
        ("", 28, 1),
    ],
)
def test_mesh_readiness_fails_unless_metrics_confirm_one_healthy_topic(
    tmp_path, metrics, curl_status, expected_status
):
    curl = tmp_path / "curl"
    curl.write_text('#!/bin/sh\nprintf "%s" "$TEST_METRICS"\nexit "$TEST_CURL_STATUS"\n')
    curl.chmod(0o755)
    result = subprocess.run(
        readiness_probe_command_metrics(),
        env={
            **os.environ,
            "PATH": f"{tmp_path}{os.pathsep}{os.environ['PATH']}",
            "TEST_METRICS": metrics,
            "TEST_CURL_STATUS": str(curl_status),
        },
        capture_output=True,
        text=True,
        timeout=5,
    )
    assert result.returncode == expected_status, result.stdout + result.stderr
