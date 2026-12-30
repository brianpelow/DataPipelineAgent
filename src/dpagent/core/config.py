"""Configuration for DataPipelineAgent."""

from __future__ import annotations

import os

from pydantic import BaseModel, Field


class AgentConfig(BaseModel):
    """Runtime configuration for DataPipelineAgent."""

    industry: str = Field("fintech", description="Industry context")
    null_rate_threshold: float = Field(0.05, description="Max acceptable null rate")
    row_count_variance: float = Field(0.2, description="Max acceptable row count variance")
    schema_strict: bool = Field(True, description="Fail on any schema change")

    @classmethod
    def from_env(cls) -> AgentConfig:
        return cls(
            industry=os.environ.get("DP_INDUSTRY", "fintech"),
        )
