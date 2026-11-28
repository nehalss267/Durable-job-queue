# Design Document
## PostgreSQL-Backed Reliable Job Queue

## 0. Vocabulary compatibility note

Earlier drafts used *queued*, *dead*, `job_type`, `attempt_count`, `lease_owner`
and `lease_token`. The implemented API and database use `pending`, `failed`,
`name`, `attempts`, `locked_by` and `lock_token` respectively. This document and
`API.md` use the implemented names throughout.

## 1. Design summary

The API durably inserts each accepted job and a canonical request hash in one
PostgreSQL transaction. Workers poll PostgreSQL for due jobs. A worker claims a
job using a short transaction that locks eligible rows with
`FOR UPDATE SKIP LOCKED`, assigns a random lease token and expiry, increments
the attempt count, writes a `job_attempts` row, and commits. The handler then
runs outside the transaction.

Workers heartbeat long-running jobs. Success/failure updates are fenced by the
lease token. If a worker dies, its lease expires; a recovery loop makes the job
eligible for another attempt or moves it to `failed` when the retry budget is
exhausted. Retry timing, attempts, results and operator actions are all persisted
in PostgreSQL.

## 2. Architecture

```text
Client
  |
  | POST /jobs + Idempotency-Key (or body.idempotency_key)
  v
FastAPI API
  |
  | transaction: INSERT job with request_hash
  v
PostgreSQL 15  <-----------------------------+
  ^                                           |
  | claim due job / heartbeat / ack / reclaim |
  |                                           |
Worker A      Worker B      Worker C          |
  |             |             |               |
  +-------------+-------------+---------------+
                 |
                 | registered handler
                 v
         Partner API adapter
                 |
                 v
         Mock partner API

Client ---- GET /jobs/{id}, GET /stats ----> FastAPI
Operator -- retry / attempts / reap --------> FastAPI
```

PostgreSQL is the only infrastructure dependency. API and worker processes are
stateless with respect to job ownership; their local memory is never the source
of truth.

## 3. Core data model

### `jobs`
- `id` UUID primary key
- `name` text
- `payload` JSONB
- `priority` smallint, 0-9, default 2
- `run_at` timestamptz
- `status` text constrained to `pending`, `running`, `succeeded`, `failed`
- `attempts`, `max_attempts`, `manual_retries`
- `idempotency_key` nullable unique text
- `request_hash` nullable SHA-256 of the canonical submission body
- `locked_by`, `lock_token`, `locked_at`, `lease_expires_at`
- `last_error`, `result` JSONB
- `created_at`, `updated_at`, `finished_at`

### `job_attempts`
- `id` UUID primary key
- `job_id` UUID foreign key with `ON DELETE CASCADE`
- `attempt_number`, unique with `job_id`
- `worker_id`, `lease_token_hash` (raw token is never persisted or exposed)
- `started_at`, `finished_at`
- `outcome`: `running`, `succeeded`, `retryable_failure`, `permanent_failure`,
  `lease_expired`
- `error_code`, `error_message`, `result_summary` JSONB

### `operator_actions`
Append-only audit trail. Manual retry writes one row in the same transaction as
the job update: `job_id`, `action`, `reason`, `operator`, `created_at`.

## 4. Indexes

Implemented indexes:
- Partial `ix_jobs_claim` on `(priority DESC, run_at, id)` where
  `status = 'pending'`.
- Partial `ix_jobs_running_lease` on `lease_expires_at` where
  `status = 'running'`.
- `ix_jobs_status_updated` and `ix_jobs_status_finished` for listing and stats.
- `ix_job_attempts_job` on `(job_id, attempt_number)`.
- Unique `uq_jobs_idempotency_key` and `uq_partner_calls_idempotency_key`.

`EXPLAIN (ANALYZE, BUFFERS)` was run against 5,000 representative pending jobs
with the aged-ordering expression. The planner chose a sequential scan and an
explicit sort (about 38 ms, 466 kB sort memory). No expression index was added:
the expression contains `now()`, which is not immutable, so it cannot be indexed
directly. If backlog sorting becomes a bottleneck, add a precomputed aging
column rather than an expression index.

## 5. Atomic claim algorithm

Within a short transaction:
1. Select one ready row with `status = 'pending' AND run_at <= now()`.
2. Order by an aged effective priority, then `run_at`, then `id`. The age boost
   is `least(floor(age_seconds / priority_age_seconds), priority_age_cap)`.
3. Lock the row using `FOR UPDATE SKIP LOCKED`.
4. Update it to `running`, set `locked_by`, a fresh `lock_token`, lease expiry,
   increment `attempts`, and insert the matching `job_attempts` row.
5. Commit, then execute the handler outside the transaction.

Candidate selection and update never happen in separate transactions.

## 6. Lease, heartbeat and fencing

- Each claim receives a cryptographically random lease token; only its hash is
  stored in attempt history.
- Lease duration, heartbeat interval and timeout are configuration values.
- Completion/failure updates require the current job ID, status and lease token.
- If an update affects zero rows, the worker has lost ownership and must not
  overwrite the current attempt.
- Lease expiry is not proof of process death. Fencing prevents stale database
  acknowledgements but cannot retract an HTTP request already sent.

## 7. Crash windows and recovery

| Crash point | Durable state | Recovery behavior | Possible external duplicate |
|---|---|---|---|
| Before claim commit | `pending` | Another worker claims | No handler call |
| After claim commit, before handler | `running` with lease | Reclaim after expiry | Usually none |
| During partner request | `running` with lease | Reclaim after expiry | Partner may have received request |
| After partner success, before DB success commit | `running` with lease | Re-execute after expiry | Yes, unless partner idempotency deduplicates |
| After DB success commit | `succeeded` | No re-execution | No queue-driven duplicate |

A reaped attempt is recorded as `lease_expired` in `job_attempts`.

## 8. Retry policy

- `max_attempts = 5` by default, counting the first execution.
- Exponential delay: `min(base * 2^(attempts - 1), max_seconds)`.
- Additive deterministic jitter: add 0-100% of that delay, then cap again at
  `max_seconds`. The floor is the backoff itself, never a fraction of it.
- `Retry-After` on a transient partner response overrides backoff, capped by
  `retry_max_seconds`.
- Retry network errors, HTTP 429 and HTTP 5xx. `TransientJobError` is retried;
  `PermanentJobError` and unknown job types dead-letter immediately.
- `run_at` is computed in SQL from database time, not the worker clock.
- Exhausted and permanent jobs stay in `failed` with `last_error` retained.

## 9. Idempotency design

`POST /jobs` accepts `Idempotency-Key` or `body.idempotency_key` (they must agree
when both are present). The body is canonicalised with stable key ordering and
UTC-normalised `run_at`, then hashed into `jobs.request_hash`.

- Same key and same hash: return the original job with
  `Idempotent-Replayed: true`.
- Same key and different hash: return `409`.
- Different keys: create different jobs.
- No key: no deduplication.

The partner adapter sends `job.id` as the `Idempotency-Key` header on
`POST /v1/deliver`. The standalone mock partner deduplicates side effects by that
header: an accepted effect is replayed without a second effect, while a rejected
call may be retried under the same key. Exactly-once side effects still depend on
the receiving system honouring the key.

## 10. Stats and operational visibility

`GET /stats` runs its aggregate reads inside one `REPEATABLE READ` transaction so
the counters describe a single snapshot. It reports status counts, ready and
delayed backlog, expired leases, live workers and recent throughput. Alerts are
derived from those values; a `200` response means the snapshot was produced, not
that all workers are healthy.

## 11. Alternatives considered and rejected

### In-memory queue
Rejected: jobs disappear when the API/worker process restarts; no cross-process coordination.

### PostgreSQL advisory locks only
Rejected as the primary ownership model: locks are connection/session-scoped and disappear on connection loss. They do not by themselves provide durable job state, attempt history, retry schedule, or a clear inspectable lease record.

### `SELECT` then `UPDATE` without row locking
Rejected: concurrent workers can select the same row before either updates it.

### Holding a DB transaction during handler execution
Rejected: long transactions retain locks/connections, increase contention and vacuum pressure, and still cannot atomically include an external HTTP side effect.

### Celery, RQ, Kafka, Redis, RabbitMQ
Rejected because the brief explicitly restricts infrastructure to PostgreSQL.

### Exactly-once execution
Rejected as an unachievable general guarantee across PostgreSQL and an independent partner API without a distributed transaction or partner idempotency. The chosen honest guarantee is durable acceptance plus at-least-once execution attempts.

## 12. Resolved questions for client

1. Does the partner honour an idempotency header? The mock now does.
2. Should priority be strict? No: bounded aging is used, configurable by
   `priority_age_seconds` and `priority_age_cap`.
3. What operator authentication model is expected? An optional `X-API-Key`
   checked on operator routes when `OPERATOR_API_KEY` is configured.
4. How large may payloads and results be? Bounded by `MAX_PAYLOAD_BYTES` and
   `MAX_RESULT_BYTES`.
5. Manual retry reuses the same job ID and preserves cumulative `attempts`.

## 13. Initial configuration proposal

| Setting | Initial value | Rationale |
|---|---:|---|
| Poll interval | 250 ms | Responsive without tight spin |
| Lease duration | 30 s | Exceeds normal heartbeat jitter |
| Heartbeat interval | 5 s | Six heartbeats per lease interval |
| Max attempts | 5 | Bounded retry budget |
| Backoff base / cap | 2 s / 300 s | Quick first retry, bounded storms |
| Priority age window / cap | 300 s / 2 | Bounded promotion of old work |
| Payload / result limit | 64 KiB each | Avoid oversized rows and WAL |
| Error message limit | 4000 chars | Keep `last_error` inspectable |

All values are starting assumptions, not performance claims. Tune from mock
measurements and soak results.
