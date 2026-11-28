from __future__ import annotations

from typing import Any

import httpx

from app.handlers.registry import (
    HandlerContext,
    PermanentJobError,
    TransientJobError,
    parse_retry_after,
    register,
)
from app.models import Job


@register("partner_call")
def partner_call(job: Job, ctx: HandlerContext) -> dict[str, Any]:
    """Call the flaky partner API.

    The job id is sent as the ``Idempotency-Key`` header and in the delivery
    body. The queue itself is at-least-once, so the partner dedupes on that key.
    """
    account = job.payload.get("account")
    if not isinstance(account, str) or not account:
        raise PermanentJobError("payload.account must be a non-empty string")

    job_id = str(job.id)
    body: dict[str, Any] = {"job_id": job_id, "payload": dict(job.payload)}

    url = f"{ctx.settings.partner_api_url.rstrip('/')}/v1/deliver"
    try:
        response = ctx.http.post(
            url,
            json=body,
            headers={"Idempotency-Key": job_id},
        )
    except httpx.HTTPError as exc:
        raise TransientJobError(f"partner API request failed: {exc}") from exc

    if response.status_code == 429 or response.status_code >= 500:
        retry_after = parse_retry_after(response.headers.get("Retry-After"))
        raise TransientJobError(
            f"partner API returned {response.status_code}: {response.text[:500]}",
            retry_after_seconds=retry_after,
        )
    if response.status_code >= 400:
        raise PermanentJobError(
            f"partner API rejected the request with {response.status_code}: {response.text[:500]}"
        )
    if not 200 <= response.status_code < 300:
        raise TransientJobError(f"unexpected partner API status {response.status_code}")

    try:
        response_body = response.json()
    except ValueError:
        response_body = {"raw": response.text[:1000]}
    return {
        "partner_status": response.status_code,
        "partner_response": response_body,
    }
