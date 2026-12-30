from pydantic import Field, NonNegativeFloat, PositiveFloat, PositiveInt, model_validator

from src.deployments.waku.discovery.config import NodeConfig
from src.deployments.waku.discovery.registration import ADVERT_TTL_SECONDS


class ExpConfig(NodeConfig):
    target_service_id: str = Field(
        default="/logos/delivery/discovery-target/1.0.0",
        pattern=r"^/\S+$",
        description="Discovery service advertised only by the designated target.",
    )
    num_nodes: PositiveInt = Field(
        default=500,
        description="Background nodes per backend, excluding bootstrap, target, and searcher.",
    )
    random_seed: int = Field(
        default=0,
        description="Reproducible random resident entry points, with matching ordinals in both arms.",
    )
    num_trials: PositiveInt = Field(
        default=30,
        description="Sequential fresh-searcher rounds per backend, reusing one persistent target.",
    )
    request_concurrency: PositiveInt = 16
    log_poll_interval_seconds: PositiveFloat = 2
    warmup_seconds: NonNegativeFloat = Field(
        default=1200,
        description="Warmup with the mesh and target running before the first searcher.",
    )
    bootstrap_warmup_seconds: NonNegativeFloat = Field(
        default=120,
        description="Initial mesh stabilization before bootstrap removal and target deployment.",
    )
    registration_timeout: PositiveFloat = Field(
        default=3600,
        description="Allow natural advertisement maintenance and admission for up to one hour.",
    )
    min_remote_registrars: PositiveInt = Field(
        default=1,
        description="Distinct background registrars required before search, capped at num_nodes.",
    )
    target_settle_seconds: NonNegativeFloat = 10
    duration_seconds: PositiveFloat = Field(default=120, lt=ADVERT_TTL_SECONDS)
    stop_when_found: bool = True
    capture_debug_logs: bool = False
    poll_interval_seconds: PositiveFloat = 1
    metrics_url: str = "https://metrics.lab.vac.dev/select/0/prometheus/api/v1/"
    metrics_step_seconds: PositiveInt = 15
    useful_peers: PositiveInt = 6

    @model_validator(mode="after")
    def validate_services(self):
        if self.target_service_id == self.generic_service_id:
            raise ValueError("target_service_id must differ from generic_service_id")
        return self
