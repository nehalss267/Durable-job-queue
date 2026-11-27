from __future__ import annotations

from typing import Any

from app.handlers.registry import HandlerContext, PermanentJobError, register
from app.models import Job


@register("noop")
def noop(job: Job, ctx: HandlerContext) -> dict[str, Any]:
    """Return an empty result."""
    return {"ok": True, "name": job.name}


@register("always_fail")
def always_fail(job: Job, ctx: HandlerContext) -> dict[str, Any]:
    """Raise a permanent error with payload.message as the reason."""
    message = job.payload.get("message", "simulated permanent failure")
    if not isinstance(message, str):
        raise PermanentJobError("payload.message must be a string")
    raise PermanentJobError(message)
