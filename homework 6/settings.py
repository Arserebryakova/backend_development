from typing import Self

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class ModelSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="MODEL_", allow_inf_nan=False)

    delay_min_s: float = Field(0.1, ge=0)
    delay_max_s: float = Field(6, ge=0)
    failure_rate: float = Field(0, ge=0, le=1)
    timeout_s: float = Field(3, gt=0)
    max_concurrency: int = Field(16, ge=0)
    queue_timeout_s: float = Field(0.05, ge=0)

    @model_validator(mode="after")
    def check_delay(self) -> Self:
        if self.delay_min_s > self.delay_max_s:
            raise ValueError("MODEL_DELAY_MIN_S must not exceed MODEL_DELAY_MAX_S")
        return self
