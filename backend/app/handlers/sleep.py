from __future__ import annotations

import time
from typing import Any

from app.handlers.registry import HandlerContext, PermanentJobError, register
from app.models import Job


@register("sleep")
def sleep(job: Job, ctx: HandlerContext) -> dict[str, Any]:
    """Sleep for payload.seconds."""
    seconds = job.payload.get("seconds", 1)
    if isinstance(seconds, bool) or not isinstance(seconds, int | float):
        raise PermanentJobError("payload.seconds must be a number")
    if seconds < 0 or seconds > 120:
        raise PermanentJobError("payload.seconds must be between 0 and 120")
    time.sleep(float(seconds))
    return {"slept_seconds": float(seconds)}
