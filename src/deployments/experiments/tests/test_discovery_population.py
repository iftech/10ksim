import base64
import gzip
import json

import pytest
from kubernetes.client import ApiClient

from src.deployments.experiments.discovery_population.experiment import (
    DiscoveryPopulationExperiment,
)
from src.deployments.waku.builders.population import COLLECTOR
from src.deployments.waku.discovery.client import START_MARKERS
from src.deployments.waku.discovery.sampler import BEGIN, END, decode_result


async def test_only_residents_sample_and_each_network_uses_its_own_seed(tmp_path, mocker):
    deploy = mocker.patch.object(DiscoveryPopulationExperiment, "deploy")
    with ApiClient() as api:
        exp = DiscoveryPopulationExperiment(
            api_client=api,
            namespace="test",
            dry_run=True,
            output_folder=tmp_path,
            events_log_path=tmp_path / "events.log",
            config={"image": {"repo": "delivery", "tag": "test"}, "num_nodes": 3},
        )
        await exp._run()

    groups = {
        g.metadata.name: g
        for call in deploy.await_args_list
        for g in call.args[0]
        if g.kind == "StatefulSet"
    }
    assert len(groups) == 4
    for backend, flag, address in [("discv5", "discv5", "enr"), ("service", "kad", "address")]:
        prefix = f"discovery-population-{backend}"
        bootstrap = groups[f"{prefix}-bootstrap"]
        residents = groups[f"{prefix}-residents"]
        assert len(bootstrap.spec.template.spec.containers) == 1
        assert residents.spec.replicas == 3
        node, sampler = residents.spec.template.spec.containers
        assert sampler.name == COLLECTOR
        assert f"--{flag}-bootstrap-node=<{prefix}-bootstrap-0-{address}>" in node.args
    assert not deploy.await_args.kwargs["wait_for_ready"]


def test_reject_samples_from_a_different_resident_even_with_a_valid_header():
    start = "2026-12-14T22:48:00Z"
    result = {
        "version": 1,
        "pod": "resident-0",
        "backend": "service",
        "backend_started_at": start,
        "marker": json.dumps({"msg": START_MARKERS["service"], "ts": start}),
        "samples": [{"pod": "resident-1", "backend": "service"}],
    }
    encoded = base64.b64encode(gzip.compress(json.dumps(result).encode())).decode()
    with pytest.raises(ValueError, match="Cross-node"):
        decode_result(f"{BEGIN}\n{encoded}\n{END}", "resident-0", "service")
