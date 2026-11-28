from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any

import httpx

from app.config import Settings
from app.models import Job


class PermanentJobError(Exception):
    """The job can never succeed as written; do not retry automatically."""


class TransientJobError(Exception):
    """A retryable failure (upstream unavailable, timeout, 5xx, ...)."""

    def __init__(self, message: str, *, retry_after_seconds: float | None = None) -> None:
        super().__init__(message)
        self.retry_after_seconds = retry_after_seconds


def parse_retry_after(value: str | None, *, now: datetime | None = None) -> float | None:
    """Parse a Retry-After header as seconds, or ``None`` when unusable."""
    if not value:
        return None
    raw = value.strip()
    try:
        seconds = float(raw)
    except ValueError:
        try:
            when = parsedate_to_datetime(raw)
        except (TypeError, ValueError):
            return None
        if when.tzinfo is None:
            when = when.replace(tzinfo=UTC)
        seconds = (when - (now or datetime.now(UTC))).total_seconds()
    return max(0.0, seconds)


@dataclass(frozen=True)
class HandlerContext:
    settings: Settings
    http: httpx.Client


Handler = Callable[[Job, HandlerContext], dict[str, Any]]

HANDLERS: dict[str, Handler] = {}


def register(name: str) -> Callable[[Handler], Handler]:
    def decorator(func: Handler) -> Handler:
        if name in HANDLERS:
            raise ValueError(f"job type {name!r} is already registered")
        HANDLERS[name] = func
        return func

    return decorator


def get_handler(name: str) -> Handler | None:
    return HANDLERS.get(name)
