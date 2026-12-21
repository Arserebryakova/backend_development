from typing import Self

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class ModelSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="MODEL_", allow_inf_nan=False)

    delay_min_s: float = Field(0.1, ge=0)
    delay_max_s: float = Field(0.3, ge=0)
    failure_rate: float = Field(0, ge=0, le=1)
    timeout_s: float = Field(3, gt=0)
    max_concurrency: int = Field(16, ge=0)
    queue_timeout_s: float = Field(0.05, ge=0)

    @model_validator(mode="after")
    def check_delay(self) -> Self:
        if self.delay_min_s > self.delay_max_s:
            raise ValueError("MODEL_DELAY_MIN_S must not exceed MODEL_DELAY_MAX_S")
        return self


DEFAULT_DATABASE_URL = "postgresql://postgres:postgres@localhost:5435/hw"


class Settings(BaseSettings):
    model_config = SettingsConfigDict(allow_inf_nan=False)
    database_url: str = DEFAULT_DATABASE_URL
    redis_url: str = "redis://localhost:6379/0"
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_group_id: str = Field("moderation-worker", min_length=1)
    worker_metrics_port: int = Field(8001, ge=1, le=65535)
    relay_metrics_port: int = Field(8002, ge=1, le=65535)
    metrics_host: str = "0.0.0.0"
    retention_days: int = Field(14, ge=1)
    shutdown_timeout_s: float = Field(30, gt=0)
