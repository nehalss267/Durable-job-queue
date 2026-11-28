from __future__ import annotations

import random
import threading
import time
from dataclasses import dataclass
from datetime import datetime
from typing import Annotated, Any, Self

from fastapi import Depends, FastAPI, HTTPException, status
from pydantic import BaseModel, Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy import delete, func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from app.db import get_session
from app.models import PartnerCall

SessionDep = Annotated[Session, Depends(get_session)]


class MockSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="PARTNER_", extra="ignore")

    failure_rate: float = Field(default=0.3, ge=0, le=1)
    min_latency_ms: int = Field(default=150, ge=0)
    max_latency_ms: int = Field(default=1200, ge=0)
    allow_config: bool = True

    @model_validator(mode="after")
    def _check_latency(self) -> Self:
        if self.max_latency_ms < self.min_latency_ms:
            raise ValueError("max_latency_ms must be >= min_latency_ms")
        return self


@dataclass(frozen=True)
class RuntimeConfig:
    failure_rate: float
    min_latency_ms: int
    max_latency_ms: int


_settings = MockSettings()
_config_lock = threading.Lock()
_runtime = RuntimeConfig(
    failure_rate=_settings.failure_rate,
    min_latency_ms=_settings.min_latency_ms,
    max_latency_ms=_settings.max_latency_ms,
)


def _get_runtime() -> RuntimeConfig:
    with _config_lock:
        return _runtime


def _set_runtime(config: RuntimeConfig) -> None:
    global _runtime
    with _config_lock:
        _runtime = config


class ChargeRequest(BaseModel):
    idempotency_key: str = Field(min_length=1, max_length=255)
    account: str | None = None
    amount: float | None = None
    attempt: int | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)


class ConfigRequest(BaseModel):
    failure_rate: float = Field(ge=0, le=1)
    min_latency_ms: int = Field(ge=0)
    max_latency_ms: int = Field(ge=0)

    @model_validator(mode="after")
    def _check_latency(self) -> Self:
        if self.max_latency_ms < self.min_latency_ms:
            raise ValueError("max_latency_ms must be >= min_latency_ms")
        return self


app = FastAPI(title="Mock Partner API", version="0.1.0")


@app.post("/charge")
def charge(body: ChargeRequest, session: SessionDep) -> dict[str, Any]:
    runtime = _get_runtime()
    key = body.idempotency_key
    existing = session.scalar(select(PartnerCall).where(PartnerCall.idempotency_key == key))
    if existing is not None and existing.outcome == "accepted":
        return {
            "ok": True,
            "call_id": str(existing.id),
            "outcome": "accepted",
            "replayed": True,
        }

    failed = random.random() < runtime.failure_rate
    outcome = "rejected" if failed else "accepted"
    request = body.model_dump(mode="json")

    if runtime.max_latency_ms > 0:
        latency_ms = random.uniform(runtime.min_latency_ms, runtime.max_latency_ms)
        time.sleep(latency_ms / 1000)

    stmt = (
        pg_insert(PartnerCall)
        .values(
            idempotency_key=key,
            request=request,
            outcome=outcome,
            attempts=1,
        )
        .on_conflict_do_update(
            index_elements=[PartnerCall.idempotency_key],
            set_={
                "request": request,
                "outcome": outcome,
                "received_at": func.now(),
                "attempts": PartnerCall.attempts + 1,
            },
            where=PartnerCall.outcome == "rejected",
        )
        .returning(PartnerCall.id)
    )
    call_id = session.execute(stmt).scalar_one_or_none()
    if call_id is None:
        stored = session.scalar(select(PartnerCall).where(PartnerCall.idempotency_key == key))
        session.commit()
        if stored is None:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail={"error": "partner_receipt_unavailable"},
            )
        return {
            "ok": True,
            "call_id": str(stored.id),
            "outcome": "accepted",
            "replayed": True,
        }
    session.commit()

    if failed:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail={"error": "simulated_partner_failure", "call_id": str(call_id)},
        )
    return {"ok": True, "call_id": str(call_id), "outcome": outcome, "replayed": False}


def _received_rows(session: Session, key: str | None) -> list[dict[str, Any]]:
    stmt = (
        select(
            PartnerCall.idempotency_key,
            func.sum(PartnerCall.attempts),
            func.count().filter(PartnerCall.outcome == "accepted"),
            func.count().filter(PartnerCall.outcome == "rejected"),
            func.min(PartnerCall.received_at),
            func.max(PartnerCall.received_at),
        )
        .group_by(PartnerCall.idempotency_key)
        .order_by(PartnerCall.idempotency_key)
    )
    if key is not None:
        stmt = stmt.where(PartnerCall.idempotency_key == key)
    rows = session.execute(stmt).all()
    received: list[dict[str, Any]] = []
    for row in rows:
        received.append(
            {
                "idempotency_key": str(row[0]),
                "calls": int(row[1]),
                "attempts": int(row[1]),
                "accepted": int(row[2]),
                "rejected": int(row[3]),
                "first_seen": row[4].isoformat() if isinstance(row[4], datetime) else None,
                "last_seen": row[5].isoformat() if isinstance(row[5], datetime) else None,
            }
        )
    return received


@app.get("/_received")
def received(session: SessionDep) -> dict[str, Any]:
    rows = _received_rows(session, None)
    return {
        "unique_keys": len(rows),
        "total_calls": sum(row["calls"] for row in rows),
        "keys": rows,
    }


@app.get("/_received/{key}")
def received_for_key(key: str, session: SessionDep) -> dict[str, Any]:
    rows = _received_rows(session, key)
    if not rows:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="no calls recorded for this key",
        )
    return rows[0]


@app.get("/_health")
def mock_health() -> dict[str, Any]:
    runtime = _get_runtime()
    return {
        "status": "ok",
        "failure_rate": runtime.failure_rate,
        "min_latency_ms": runtime.min_latency_ms,
        "max_latency_ms": runtime.max_latency_ms,
    }


@app.post("/_config")
def configure(body: ConfigRequest) -> dict[str, Any]:
    if not _settings.allow_config:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="runtime configuration is disabled",
        )
    _set_runtime(
        RuntimeConfig(
            failure_rate=body.failure_rate,
            min_latency_ms=body.min_latency_ms,
            max_latency_ms=body.max_latency_ms,
        )
    )
    return {"ok": True, "config": body.model_dump()}


@app.post("/_reset")
def reset(session: SessionDep) -> dict[str, int]:
    """Clear the call log. Tests use this; not part of the partner contract."""
    if not _settings.allow_config:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="runtime configuration is disabled",
        )
    deleted = int(session.execute(select(func.count()).select_from(PartnerCall)).scalar_one())
    session.execute(delete(PartnerCall))
    session.commit()
    _set_runtime(
        RuntimeConfig(
            failure_rate=_settings.failure_rate,
            min_latency_ms=_settings.min_latency_ms,
            max_latency_ms=_settings.max_latency_ms,
        )
    )
    return {"deleted": int(deleted)}
