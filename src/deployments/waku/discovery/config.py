from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, PositiveInt, model_validator

from src.deployments.core.configs.container import Image

Backend = Literal["discv5", "service"]
BACKENDS: tuple[Backend, ...] = ("discv5", "service")


class NodeConfig(BaseModel):
    """Shared Delivery node settings for the two discovery experiments."""

    model_config = ConfigDict(extra="ignore", allow_inf_nan=False)

    image: Image = Field(description="Delivery image with logosdeliverynode and service discovery.")
    generic_service_id: str = Field(
        default="/logos/delivery",
        pattern=r"^/\S+$",
        description="Discovery service used by bootstrap and ordinary residents.",
    )
    max_connections: PositiveInt = Field(
        default=1000, description="Global connection limit, including discovery traffic."
    )
    relay_peer_target: PositiveInt = Field(
        default=500,
        description="Expected upstream relay target; Delivery uses ceil(max_connections / 2).",
    )
    admission_mode: Literal["standard", "zero-parameters"] = Field(
        default="standard",
        description="Image's compiled admission defaults; zero-parameters sets only safety/IP coefficients to zero.",
    )
    num_bootstrap_nodes: PositiveInt = 1
    bootstrap_max_connections: PositiveInt = 1000
    startup_timeout: PositiveInt = 300
    kad_service_lookup_interval: PositiveInt = 60
    kad_random_lookup_interval: int = Field(default=0, ge=0)
    binary: str = "/usr/bin/logosdeliverynode"
    cpu_request: str = "150m"
    cpu_limit: str = "1"
    memory_request: str = "128Mi"
    memory_limit: str = "1Gi"

    @property
    def admission_parameters(self) -> dict[str, float]:
        """Expected compiled defaults of the selected image, recorded with the results."""
        if self.admission_mode == "zero-parameters":
            return {"safety_param": 0.0, "ip_sim_coefficient": 0.0}
        return {"safety_param": 1e-7, "ip_sim_coefficient": 1.0}

    @model_validator(mode="after")
    def validate_connection_budget(self):
        if self.relay_peer_target > self.max_connections:
            raise ValueError("relay_peer_target must not exceed max_connections")
        if self.relay_peer_target != (self.max_connections + 1) // 2:
            raise ValueError(
                "Upstream Delivery uses ceil(max_connections / 2) relay peers; "
                "set relay_peer_target to that value instead of changing the implementation"
            )
        return self
