from __future__ import annotations

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Process configuration, read from environment variables."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str = "postgresql+psycopg://queue:queue@localhost:5432/queue"
    db_pool_size: int = Field(default=10, ge=1)
    db_max_overflow: int = Field(default=20, ge=0)

    partner_api_url: str = "http://localhost:9000"
    partner_timeout_seconds: float = Field(default=10.0, gt=0)

    default_max_attempts: int = Field(default=5, ge=1, le=100)
    retry_base_seconds: float = Field(default=2.0, ge=0)
    retry_max_seconds: float = Field(default=300.0, ge=0)
    max_payload_bytes: int = Field(default=65536, ge=1)
    max_result_bytes: int = Field(default=65536, ge=1)
    max_error_chars: int = Field(default=4000, ge=1)
    priority_age_seconds: float = Field(default=300.0, gt=0)
    priority_age_cap: int = Field(default=2, ge=0, le=9)
    operator_api_key: str | None = None

    worker_id: str | None = None
    worker_concurrency: int = Field(default=4, ge=1, le=64)
    worker_lease_seconds: float = Field(default=30.0, gt=0)
    worker_heartbeat_interval_seconds: float = Field(default=5.0, gt=0)
    worker_poll_interval_seconds: float = Field(default=0.25, gt=0)
    worker_timeout_seconds: float = Field(default=300.0, gt=0)
    worker_reap_interval_seconds: float = Field(default=5.0, gt=0)
    worker_shutdown_grace_seconds: float = Field(default=25.0, ge=0)

    worker_alive_window_seconds: int = Field(default=30, ge=1)
    stats_backlog_alert_seconds: float = Field(default=60.0, ge=0)
    stats_throughput_window_minutes: int = Field(default=5, ge=1)

    log_level: str = "INFO"


@lru_cache
def get_settings() -> Settings:
    return Settings()
