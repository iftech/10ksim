# Python Imports
from typing import List

from kubernetes.client import V1ExecAction, V1Probe
from pydantic import PositiveInt

# Project Imports
from src.deployments.core.configs.helpers.utils import find_container_config, get_config
from src.deployments.core.configs.pod import PodSpecConfig

LIBP2P_CONTAINER_NAME = "pod-0"


def find_libp2p_container_config(config):
    pod_spec_config = get_config(config, PodSpecConfig)
    return find_container_config(pod_spec_config, LIBP2P_CONTAINER_NAME)


def readiness_probe_command_metrics(num_topics: PositiveInt = 1) -> List[str]:
    prefix = ["/bin/sh", "-c"]
    command_block = """curl_output=$(curl --fail --silent --show-error --max-time 4 http://127.0.0.1:8008/metrics) || exit 1;
printf '%s\\n' "$curl_output" | awk '
  $1 == "libp2p_gossipsub_healthy_peers_topics" {{
    print "Found gossipsub:", $0;
    found = 1;
    healthy = ($2 ~ /^[0-9]+([.][0-9]+)?([eE][+-]?[0-9]+)?$/ && $2 + 0 == {:.1f});
  }}
  END {{ exit !(found && healthy) }}
'
""".format(
        num_topics
    )
    return prefix + [command_block]


def readiness_probe_metrics():
    return V1Probe(
        _exec=V1ExecAction(command=readiness_probe_command_metrics(num_topics=1)),
        success_threshold=5,
        initial_delay_seconds=5,
        period_seconds=1,
        failure_threshold=2,
        timeout_seconds=5,
    )
