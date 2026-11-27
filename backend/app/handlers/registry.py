from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import httpx

from app.config import Settings
from app.models import Job


class PermanentJobError(Exception):
    """The job can never succeed as written; do not retry automatically."""


class TransientJobError(Exception):
    """A retryable failure (upstream unavailable, timeout, 5xx, ...)."""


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
