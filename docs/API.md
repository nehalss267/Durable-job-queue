# API Reference
## PostgreSQL-Backed Job Queue

- **Base URL:** `http://localhost:8000`
- **Version:** v1 (initial contract; routes are unversioned to match the fixed assessment contract)
- **Content type:** `application/json`
- **Time format:** RFC 3339 / ISO-8601 with timezone; responses use UTC `Z`

## 1. API conventions

### Required idempotency header

`POST /jobs` requires:

```http
Idempotency-Key: <client-generated-opaque-key>
```

The key is scoped by `client_id`. In the initial single-client configuration, the server uses `default`. Keys are stored durably with a hash of the canonical request body.

- Same key + same canonical body: return the original job representation and ID.
- Same key + different canonical body: `409 idempotency_key_reused`.
- Missing key: `400 idempotency_key_required`.
- Keys must be non-empty and no longer than 200 characters.

The client must reuse the same key when retrying a request whose response may have been lost. A new key means a new logical submission.

### Job states

- `queued`: accepted and eligible when `run_at` is due.
- `running`: claimed under a valid worker lease.
- `succeeded`: completed; terminal.
- `dead`: permanent failure or retry budget exhausted; retained for operator action.

The API may additionally expose a derived `scheduled: true` field when `run_at` is in the future. `/stats` separates future scheduled work from due queued work.

### Priority and ordering

Priority is an integer. Higher values are preferred. Within equal priority, older `created_at` wins. Priority is not a preemption mechanism: a running job is not interrupted when a higher-priority job arrives. The implementation should document any fairness/aging policy if later introduced.

## 2. `POST /jobs`

Submit a new job.

### Request

```http
POST /jobs HTTP/1.1
Content-Type: application/json
Idempotency-Key: email:invoice:INV-4821
```

```json
{
  "job_type": "partner.request",
  "payload": {
    "operation": "sync_customer",
    "customer_id": "C-4821",
    "data": {
      "email": "customer@example.com"
    }
  },
  "priority": 5,
  "run_at": "2026-11-12T09:30:00Z"
}
```

`priority` and `run_at` are optional. If omitted, priority is `0` and `run_at` is the current server time.

### Success: `202 Accepted`

```json
{
  "id": "01931d7e-7b51-7e20-a3b2-8f54a9d2a101",
  "job_type": "partner.request",
  "status": "queued",
  "priority": 5,
  "run_at": "2026-11-12T09:30:00Z",
  "created_at": "2026-11-11T07:45:00Z",
  "idempotent_replay": false
}
```

On a duplicate submission with the same key and same body, return the same job ID and `idempotent_replay: true`. The response status may be `200 OK` for replay; this is the chosen behavior and must be consistent in tests.

### Errors

| Status | Code | Meaning |
|---|---|---|
| 400 | `idempotency_key_required` | Header absent/empty |
| 409 | `idempotency_key_reused` | Same key, different request body |
| 422 | `invalid_job_request` | Invalid fields, unsupported job type, invalid payload |
| 503 | `database_unavailable` | Durable acceptance could not be confirmed |

The API must not return `202` until the transaction containing both the job row and idempotency record commits.

## 3. `GET /jobs/{id}`

Retrieve job status and safe result/error information.

### Success: `200 OK`

```json
{
  "id": "01931d7e-7b51-7e20-a3b2-8f54a9d2a101",
  "job_type": "partner.request",
  "status": "succeeded",
  "priority": 5,
  "run_at": "2026-11-12T09:30:00Z",
  "created_at": "2026-11-11T07:45:00Z",
  "updated_at": "2026-11-12T09:30:04Z",
  "attempt_count": 2,
  "max_attempts": 5,
  "scheduled": false,
  "started_at": "2026-11-12T09:30:01Z",
  "finished_at": "2026-11-12T09:30:04Z",
  "result": {
    "partner_request_id": "partner-req-9981",
    "http_status": 200
  },
  "last_error": null
}
```

For queued/running/dead jobs, `result` is `null` unless the handler contract explicitly supports partial results. `last_error` is a safe summary, not a raw traceback.

### Not found: `404`

```json
{
  "error": {
    "code": "job_not_found",
    "message": "No job exists with the supplied ID."
  }
}
```

## 4. `GET /stats`

Return an operational snapshot. Values are computed at request time and are not a globally atomic snapshot across all counters unless the implementation uses a single SQL statement/snapshot.

### Success: `200 OK`

```json
{
  "as_of": "2026-11-11T07:50:00Z",
  "jobs": {
    "queued_due": 12,
    "scheduled_future": 4,
    "running": 3,
    "succeeded": 1250,
    "dead": 7
  },
  "execution": {
    "attempts_total": 1390,
    "retries_total": 133,
    "successes_total": 1250,
    "dead_total": 7
  },
  "leases": {
    "active": 3,
    "expired": 1
  },
  "queue": {
    "oldest_due_job_age_seconds": 42,
    "next_scheduled_at": "2026-11-11T08:00:00Z"
  },
  "health": {
    "database": "ok",
    "worker_heartbeat_status": "degraded"
  }
}
```

A `200` response means the API could produce the snapshot, not that workers are healthy. A database failure returns `503`.

## 5. Operator endpoints (proposed additions)

The assessment fixes three routes but permits additional design. The following endpoints are recommended and should be protected by operator authentication in any shared deployment.

### `GET /admin/jobs?status=dead&limit=50&cursor=...`
List dead jobs, newest failure first. Support bounded pagination. Do not return unbounded payloads by default.

### `POST /admin/jobs/{id}/retry`
Manually requeue a dead job. Requires an operator identity and an audit event.

Request:
```json
{
  "reason": "Partner credentials rotated; retrying after remediation."
}
```

Response: `202 Accepted` with job ID and new status `queued`.

Rules:
- Only `dead` jobs are manually retryable in v1.
- Preserve historical attempts and failure details.
- Increment a manual retry counter and append an operator audit event.
- Re-check state in the transaction to avoid racing two operators.

### `GET /admin/jobs/{id}/attempts`
Return attempt history with start/end times, outcome, safe error summary, worker ID, and partner receipt/reference when available.

## 6. Error envelope

All non-validation errors use:

```json
{
  "error": {
    "code": "stable_machine_readable_code",
    "message": "Human-readable summary.",
    "request_id": "req_..."
  }
}
```

Do not expose SQL, stack traces, lease tokens, credentials, or internal hostnames.

## 7. OpenAPI contract notes

- Use Pydantic request/response models; never serialize SQLAlchemy models directly.
- Reject naive datetimes; normalize aware datetimes to UTC.
- Validate `priority` bounds to prevent integer abuse.
- Enforce payload/result size limits.
- Use UUID/ULID consistently for job IDs.
- Keep `POST /jobs`, `GET /jobs/{id}`, and `GET /stats` stable because external assessment tests call them.
- Document idempotency behavior in OpenAPI header parameters.
