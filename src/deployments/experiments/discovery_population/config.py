from pydantic import Field, PositiveFloat, PositiveInt

from src.deployments.waku.discovery.config import NodeConfig


class ExpConfig(NodeConfig):
    num_nodes: int = Field(default=500, ge=2, description="Observed residents per backend.")
    duration_seconds: PositiveFloat = 2400
    poll_interval_seconds: PositiveFloat = 10
    request_concurrency: PositiveInt = 32
    startup_poll_interval_seconds: PositiveFloat = 5
    local_request_timeout_seconds: PositiveFloat = 3
