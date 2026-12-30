from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from src.deployments.waku.builders.discovery import DiscoveryBuilder
from src.deployments.waku.discovery.client import node_identity
from src.deployments.waku.discovery.config import NodeConfig
from src.deployments.waku.discovery.network import deploy_bootstraps, discovery_entry

BUILDER = DiscoveryBuilder(app="test-discovery", prefix="test")


async def test_bootstraps_isolate_backends_and_seed_only_the_selected_protocol():
    config = NodeConfig(image={"repo": "delivery", "tag": "test"})
    exp = SimpleNamespace(namespace="ns", config=config, deploy=AsyncMock())
    groups = await deploy_bootstraps(exp, BUILDER)
    assert set(groups) == {"discv5", "service"}
    services = exp.deploy.await_args_list[0].args[0]
    selectors = {service.metadata.name: service.spec.selector for service in services}
    tcp = "/ip4/10.0.0.1/tcp/60000/p2p/seed"
    seed = node_identity({"listenAddresses": [tcp], "enrUri": "enr:seed"})

    for backend, group in groups.items():
        selector = selectors[group.spec.service_name]
        assert selector["discovery-backend"] == backend
        assert selector.items() <= group.spec.template.metadata.labels.items()

        entry = discovery_entry(backend, seed)
        nodes = BUILDER.nodes("ns", config, backend, "residents", 2, [entry])
        args = nodes.spec.template.spec.containers[0].args
        if backend == "discv5":
            assert "--discv5-bootstrap-node=enr:seed" in args
            assert "--enable-kad-discovery=false" in args
            assert "--discv5-discovery=true" in args
        else:
            assert f"--kad-bootstrap-node={tcp}" in args
            assert "--enable-kad-discovery=true" in args
            assert "--discv5-discovery=false" in args
        assert not any(
            arg.startswith(("--quic-support=", "--staticnode=", "--entry-node=")) for arg in args
        )


def test_mixed_peer_ids_cannot_be_used_as_a_single_bootstrap():
    with pytest.raises(ValueError, match="exactly one peer identity"):
        node_identity(
            {
                "listenAddresses": [
                    "/ip4/10.0.0.1/tcp/60000/p2p/alice",
                    "/ip4/10.0.0.1/udp/60000/quic-v1/p2p/bob",
                ]
            }
        )
