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

    The job id is sent as the partner idempotency key. The queue itself is
    at-least-once, so the partner (or an adapter) must dedupe on that key if
    duplicate side effects are unacceptable.
    """
    account = job.payload.get("account")
    if not isinstance(account, str) or not account:
        raise PermanentJobError("payload.account must be a non-empty string")
    amount = job.payload.get("amount", 1)
    if isinstance(amount, bool) or not isinstance(amount, int | float):
        raise PermanentJobError("payload.amount must be a number")

    body: dict[str, Any] = {
        "idempotency_key": str(job.id),
        "account": account,
        "amount": float(amount),
        "attempt": job.attempts,
    }
    metadata = job.payload.get("metadata")
    if isinstance(metadata, dict):
        body["metadata"] = metadata

    url = f"{ctx.settings.partner_api_url.rstrip('/')}/charge"
    try:
        response = ctx.http.post(url, json=body)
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
