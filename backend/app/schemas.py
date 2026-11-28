from __future__ import annotations

import hashlib
import json
import uuid
from datetime import UTC, datetime
from typing import Any, Self

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from app.config import get_settings
from app.models import JobStatus


class JobCreate(BaseModel):
    name: str = Field(min_length=1, max_length=200)
    payload: dict[str, Any] = Field(default_factory=dict)
    priority: int = Field(default=2, ge=0, le=9)
    run_at: datetime | None = None
    max_attempts: int | None = Field(default=None, ge=1, le=100)
    idempotency_key: str | None = Field(default=None, min_length=1, max_length=255)

    @field_validator("name")
    @classmethod
    def _strip_name(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("name must not be blank")
        return stripped

    @field_validator("idempotency_key")
    @classmethod
    def _strip_key(cls, value: str | None) -> str | None:
        if value is None:
            return None
        stripped = value.strip()
        if not stripped:
            raise ValueError("idempotency_key must not be blank")
        return stripped

    @model_validator(mode="after")
    def _normalise_and_validate(self) -> Self:
        if self.run_at is not None and self.run_at.tzinfo is None:
            object.__setattr__(self, "run_at", self.run_at.replace(tzinfo=UTC))
        encoded = json.dumps(
            self.payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        ).encode()
        if len(encoded) > get_settings().max_payload_bytes:
            raise ValueError("payload exceeds the configured size limit")
        return self

    def fingerprint(self) -> str:
        """Stable hash of the request fields that affect the created job."""
        data = self.model_dump(mode="json", exclude={"idempotency_key"})
        if self.run_at is not None:
            data["run_at"] = self.run_at.astimezone(UTC).isoformat()
        canonical = json.dumps(
            data, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        )
        return hashlib.sha256(canonical.encode()).hexdigest()


class JobRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    name: str
    payload: dict[str, Any]
    priority: int
    run_at: datetime
    status: JobStatus
    attempts: int
    max_attempts: int
    idempotency_key: str | None
    last_error: str | None
    result: dict[str, Any] | None
    created_at: datetime
    updated_at: datetime
    finished_at: datetime | None


class JobList(BaseModel):
    items: list[JobRead]
    total: int
    limit: int
    offset: int


class RetryRequest(BaseModel):
    reason: str | None = Field(default=None, max_length=1000)

    @field_validator("reason")
    @classmethod
    def _strip_reason(cls, value: str | None) -> str | None:
        if value is None:
            return None
        stripped = value.strip()
        return stripped or None


class JobAttemptRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    job_id: uuid.UUID
    attempt_number: int
    worker_id: str
    lease_token_hash: str
    started_at: datetime
    finished_at: datetime | None
    outcome: str
    error_code: str | None
    error_message: str | None
    result_summary: dict[str, Any] | None


class StatusCounts(BaseModel):
    pending: int
    running: int
    succeeded: int
    failed: int


class BacklogStats(BaseModel):
    ready: int
    delayed: int
    oldest_ready_age_seconds: float | None


class LeaseStats(BaseModel):
    running_expired: int


class WorkerRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    hostname: str
    pid: int
    concurrency: int
    started_at: datetime
    last_seen: datetime
    stopped_at: datetime | None
    alive: bool


class WorkerStats(BaseModel):
    alive: int
    total: int
    heartbeat_window_seconds: int
    items: list[WorkerRead]


class ThroughputStats(BaseModel):
    window_minutes: int
    succeeded: int
    failed: int


class StatsResponse(BaseModel):
    generated_at: datetime
    ok: bool
    alerts: list[str]
    counts: StatusCounts
    backlog: BacklogStats
    leases: LeaseStats
    workers: WorkerStats
    throughput: ThroughputStats
