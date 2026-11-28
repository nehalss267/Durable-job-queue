# API Reference
## PostgreSQL-Backed Job Queue

- **Base URL:** `http://localhost:8000`
- **Content type:** `application/json`
- **Time format:** RFC 3339 / ISO-8601; naive values are treated as UTC.

## 0. Compatibility note

Earlier design drafts used `queued`, `dead`, `job_type`, `attempt_count`,
`lease_owner` and `lease_token`. The running API uses `pending`, `failed`,
`name`, `attempts`, `locked_by` and `lock_token`. The fixed routes are
`POST /jobs`, `GET /jobs/{id}` and `GET /stats`.

## 1. Conventions

`POST /jobs` accepts an idempotency key either as `Idempotency-Key` or as
`body.idempotency_key`; if both are present they must match. Keys are stored on
the job row together with `request_hash`, a SHA-256 hash of the canonical
submission body.

- Same key + same hash: return the original job and set
  `Idempotent-Replayed: true`.
- Same key + different hash: `409`.
- Different keys: create separate jobs.
- No key: no deduplication.

Job statuses are `pending`, `running`, `succeeded` and `failed`. `failed` is the
dead-letter state; it remains inspectable and can be requeued with
`POST /jobs/{id}/retry`.

## 2. `POST /jobs`

```json
{
  "name": "partner_call",
  "payload": {"account": "acct-1", "amount": 10},
  "priority": 2,
  "run_at": "2030-01-01T00:00:00Z",
  "max_attempts": 5,
  "idempotency_key": "checkout-42"
}
```

- `name` is required, 1-200 characters after trimming.
- `payload` defaults to `{}` and is size-limited by `MAX_PAYLOAD_BYTES`.
- `priority` defaults to `2` and must be 0-9.
- `run_at` defaults to the current server time.
- `max_attempts` defaults to `DEFAULT_MAX_ATTEMPTS` and must be 1-100.

Success returns `201` with a `JobRead` object. An idempotent replay returns `200`
with the same object and an `Idempotent-Replayed: true` header.

`JobRead` fields:

```json
{
  "id": "01931d7e-7b51-7e20-a3b2-8f54a9d2a101",
  "name": "partner_call",
  "payload": {"account": "acct-1", "amount": 10},
  "priority": 2,
  "run_at": "2030-01-01T00:00:00Z",
  "status": "pending",
  "attempts": 0,
  "max_attempts": 5,
  "idempotency_key": "checkout-42",
  "last_error": null,
  "result": null,
  "created_at": "2026-11-28T07:45:00Z",
  "updated_at": "2026-11-28T07:45:00Z",
  "finished_at": null
}
```

Errors use FastAPI's `{"detail": ...}` shape. Relevant status codes are `409`
for idempotency conflicts and `422` for validation errors, including a payload
that exceeds its size limit.

## 3. `GET /jobs/{id}`

Returns `200` with `JobRead`, or `404` when the job does not exist. A malformed
UUID returns `422`.

## 4. `GET /jobs`

Query parameters: `status` (`pending`, `running`, `succeeded`, `failed`), `limit`
(1-200, default 50), `offset` (default 0).

```json
{
  "items": [],
  "total": 0,
  "limit": 50,
  "offset": 0
}
```

## 5. `GET /stats`

All counters come from one `REPEATABLE READ` snapshot.

```json
{
  "generated_at": "2026-11-28T07:50:00Z",
  "ok": false,
  "alerts": ["2 pending job(s) but no live workers"],
  "counts": {"pending": 2, "running": 0, "succeeded": 0, "failed": 0},
  "backlog": {"ready": 2, "delayed": 0, "oldest_ready_age_seconds": 3.1},
  "leases": {"running_expired": 0},
  "workers": {
    "alive": 0,
    "total": 0,
    "heartbeat_window_seconds": 30,
    "items": []
  },
  "throughput": {"window_minutes": 5, "succeeded": 0, "failed": 0}
}
```

`ok` is false when `alerts` is non-empty. `/healthz` returns
`{"status": "ok"}` when the database is reachable, otherwise `503`.

## 6. `GET /job-types`

Returns registered handler names, for example
`{"job_types": ["always_fail", "noop", "partner_call", "sleep"]}`.

## 7. Operator endpoints

These routes are protected by `X-API-Key` when `OPERATOR_API_KEY` is configured.
Without that setting they are open for local development.

### `GET /jobs/{id}/attempts`

Returns the durable attempt history for a job, ordered by `attempt_number`:

```json
[
  {
    "id": "uuid",
    "job_id": "uuid",
    "attempt_number": 1,
    "worker_id": "host:pid:token",
    "lease_token_hash": "sha256-hex",
    "started_at": "2026-11-28T07:45:01Z",
    "finished_at": "2026-11-28T07:45:02Z",
    "outcome": "retryable_failure",
    "error_code": "transient",
    "error_message": "partner API returned 503",
    "result_summary": null
  }
]
```

Outcomes are `running`, `succeeded`, `retryable_failure`, `permanent_failure`
and `lease_expired`. Raw lease tokens are never returned.

### `POST /jobs/{id}/retry`

Accepts an optional JSON body `{"reason": "credentials rotated"}` and an optional
`X-Operator` header (default `anonymous`). Only `failed` jobs can be retried;
otherwise `409`. Missing jobs return `404`.

On success it returns `202` with `JobRead`. `attempts` are cumulative and are
**not** reset. `manual_retries` is incremented, stale `last_error`, `result` and
`finished_at` are cleared, and an `operator_actions` row is written in the same
transaction.

### `POST /maintenance/reap`

Runs the expired-lease recovery pass immediately and returns counts:
`{"requeued": 0, "dead_lettered": 0}`.

## 8. Built-in handlers

| Name | Payload | Behavior |
| --- | --- | --- |
| `noop` | anything | Succeeds immediately. |
| `sleep` | `{"seconds": 0-120}` | Sleeps; useful for kill and drain tests. |
| `always_fail` | `{"message": "..."}` | Permanent failure for dead-letter demos. |
| `partner_call` | `{"account": "...", "amount": 10}` | Calls the standalone mock partner `/v1/deliver` with `job.id` as the `Idempotency-Key` header. |

Handlers may raise `PermanentJobError` to skip retries or `TransientJobError`
to retry. A transient error may carry `retry_after_seconds`, parsed from the
partner's `Retry-After` header.
