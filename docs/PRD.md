# Product Requirements Document (PRD)
## PostgreSQL-Backed Reliable Job Queue

- **Target stack:** Python 3.11, FastAPI, SQLAlchemy 2, Alembic, PostgreSQL 15
- **Test stack:** pytest, ruff, mypy
- **Deployment target:** Docker Compose

## 1. Executive summary

Build a small, self-hostable background job service that accepts named jobs, persists them durably in PostgreSQL, and lets multiple independent worker processes execute them safely. The service must tolerate worker crashes, retry transient failures, preserve permanently failing work for operator action, prevent duplicate job creation when clients retry HTTP submissions, and expose operational health.

The service is deliberately PostgreSQL-only. PostgreSQL is the source of truth for job state, scheduling, concurrency coordination, retry timing, leases, and operational counters. No external broker or task framework is part of the design.

The first production-style job type will call a mentor-provided mock partner API that is slow and randomly fails.

## 2. Problem statement

Teams need background work to run outside request/response lifecycles. A process-local task list loses work on restart; a naive database poller can let two workers execute the same row; a worker can die after an external side effect but before acknowledging success; and unbounded retries can overload a failing dependency.

The product must make those failure modes explicit, recoverable, observable, and testable.

## 3. Goals

1. Accept a named job with JSON payload, optional priority, and optional scheduled execution time.
2. Return a stable job identifier and allow clients to inspect state and result.
3. Coordinate many workers without holding database transactions open while job code runs.
4. Recover work when a worker disappears, including when it dies mid-execution.
5. Retry transient failures with bounded exponential backoff and jitter.
6. Move exhausted jobs to a durable dead-letter state that operators can inspect and manually retry.
7. Make client submission retries safe through a persistent idempotency key.
8. Expose system health and queue metrics through `GET /stats`.
9. Demonstrate the delivery guarantee with deterministic tests, worker-kill chaos tests, and a multi-worker soak test that compares database outcomes with partner receipts.
10. Run from a clean checkout using `docker compose up`.

## 4. Non-goals

- Exactly-once execution of arbitrary Python code or arbitrary external side effects.
- A general workflow/DAG engine, task dependencies, fan-out/fan-in, or cron-expression scheduler.
- Multi-region active-active operation.
- Tenant billing, quotas, or a full authentication/authorization system.
- A graphical operator dashboard; `/stats` and documented operator endpoints are the initial interface.
- Replacing PostgreSQL with a broker or adding Celery, RQ, Kafka, Redis, RabbitMQ, or another queue.
- Guaranteeing progress while PostgreSQL is unavailable or storage is lost.

## 5. Users and personas

### API client / job author
A service that needs to defer work. It submits a job, saves the returned ID, polls or receives status through a later integration, and supplies idempotent handler behavior.

### Worker operator
A developer or operator who starts/stops worker processes, configures concurrency and lease settings, and monitors throughput, failures, and stale work.

### Incident operator
A person investigating jobs that exhausted retries. They inspect payload and error metadata, decide whether the underlying issue is fixed, and retry or leave the job dead-lettered.

## 6. Product scope and functional requirements

### FR-01: Submit jobs
- `POST /jobs` accepts `job_type`, JSON `payload`, optional integer `priority`, optional UTC `run_at`, and a required `Idempotency-Key` header.
- The API validates the registered job type and payload schema before accepting work.
- A successful first submission persists the job before returning `202 Accepted`.
- A repeated request with the same idempotency key and same canonical request body returns the original job ID and does not create another row.
- Reuse of the same key with a different request body returns `409 Conflict`.
- Idempotency records must survive API and worker restarts. Keys are scoped by a documented client identity. In the initial single-client deployment, scope is `default`; authentication can later supply a stable client ID.

### FR-02: Inspect jobs
- `GET /jobs/{id}` returns status, job type, priority, scheduled time, creation/update times, attempt count, and terminal result or safe error summary.
- A job's result is available only after successful completion.
- Internal lease tokens, stack traces, secrets, and full database records are never exposed by the public status response.

### FR-03: Claim and execute
- Multiple workers may poll concurrently.
- Claiming is atomic and uses row-level locking with `SKIP LOCKED` (or an equivalent single-statement claim transaction).
- A worker claims only due jobs whose state is eligible for execution.
- Claiming creates a fresh lease token and lease expiry and increments the attempt count.
- The worker commits the claim transaction before executing user code.
- A worker must heartbeat while executing long jobs.
- Completion/failure updates are conditional on the current lease token so a stale worker cannot overwrite a newer attempt.

### FR-04: Recover abandoned work
- A periodic recovery loop identifies `running` jobs whose lease expired.
- Expired work is made eligible for retry, or moved to dead-letter if the attempt budget is exhausted.
- Recovery is safe to run from multiple workers because updates are conditional and transactional.
- A worker that wakes after losing its lease must not be able to acknowledge the job.

### FR-05: Retry
- Each job has a maximum attempt count, configurable globally and overridable only through an explicit, validated policy if that feature is enabled.
- Retryable failures use exponential backoff with jitter and a maximum delay.
- Non-retryable validation or permanent business errors can be dead-lettered immediately.
- The error summary, attempt number, and timestamps are retained for operator investigation.
- Retry scheduling is stored in PostgreSQL, not in process memory.

### FR-06: Dead-letter and manual retry
- Exhausted jobs transition to `dead`.
- Dead jobs remain queryable and retain their payload, attempt history, and last error.
- An operator can inspect a dead job and explicitly retry it through a protected operator endpoint.
- Manual retry creates a new execution cycle on the same job ID, resets the attempt counter according to documented policy, records the operator action, and preserves prior attempt history.
- Manual retry must not silently erase the original failure evidence.

### FR-07: Partner API job
- Implement one registered job type, `partner.request`.
- The handler calls the mentor-provided mock partner API using explicit connect/read timeouts.
- It classifies transient HTTP/network failures separately from permanent 4xx/business failures.
- It sends a stable idempotency identifier to the partner if the mock contract supports one.
- It stores the partner response summary as the job result.
- It does not log credentials or sensitive payload fields.

### FR-08: Operational statistics
`GET /stats` provides a point-in-time snapshot including:
- counts by state (`scheduled`, `queued`, `running`, `succeeded`, `dead`);
- due queue depth and scheduled backlog;
- oldest due queued job age;
- currently running jobs and expired leases awaiting recovery;
- total attempts, retries, successes, dead-letter count;
- recent success/failure rates over a documented rolling window;
- worker heartbeat/last-seen information if worker registration is implemented.

Stats are operational snapshots, not a transactional guarantee. They must not require scanning and returning every job row.

## 7. State model

| State | Meaning | Eligible transition |
|---|---|---|
| `scheduled` | Accepted but `run_at` is in the future | `queued` when due |
| `queued` | Ready to be claimed | `running` |
| `running` | Owned by a worker with a valid lease | `succeeded`, `queued`, `dead` |
| `succeeded` | Handler completed and result persisted | Terminal |
| `dead` | Retry budget exhausted or permanent failure | `queued` through manual retry |

`scheduled` may be represented as a derived condition rather than a persisted state, but the implementation must choose one representation and use it consistently. Recommended implementation: persist `queued` for all accepted jobs and use `run_at <= now()` in the claim predicate; expose `scheduled` in API/stats when `run_at > now()`. This avoids a separate scheduler transition process.

## 8. Delivery and correctness contract

### Durable acceptance
Once `POST /jobs` returns `202`, the job row and idempotency mapping have committed in PostgreSQL. Under the stated database durability assumptions, API process failure does not lose the accepted job.

### Execution delivery
The service provides **at-least-once execution attempts**, not exactly-once execution. A job may execute more than once when a worker performs an external side effect and dies before persisting success, or when a lease expires while the original worker is still running.

### Job-author requirements
- Handlers must be safe to execute more than once.
- Use a stable operation key derived from the job ID (or a domain-specific business key) for external idempotency.
- For database effects, use a unique constraint/upsert or a transaction that makes repeated application harmless.
- Do not treat an in-memory flag as proof that a side effect has happened.
- Set realistic timeouts and cooperate with cancellation/lease-loss checks where possible.

### What “no job is ever lost” means
No accepted job is silently discarded by application-level process failure. It remains represented in durable PostgreSQL state until it reaches `succeeded` or `dead`, and dead jobs remain available for inspection and manual retry. This statement assumes PostgreSQL remains durable and recoverable, the database volume is not deleted, and operators do not manually delete rows. It does not promise successful completion when a partner is permanently unavailable.

## 9. Non-functional requirements

| Category | Requirement |
|---|---|
| Reliability | Worker crash recovery through leases and durable state |
| Concurrency | Multiple workers may claim jobs without double-claiming a live lease |
| Correctness | Conditional updates fenced by lease token |
| Performance | Claim only a bounded batch; avoid full-table scans in hot paths |
| Security | Validate job types/payloads; redact secrets; operator actions protected |
| Maintainability | Typed Python, SQLAlchemy 2, Alembic migrations, clear handler interface |
| Quality | pytest coverage; ruff and mypy clean without inline suppressions |
| Portability | `docker compose up` starts the documented local stack |
| Observability | Structured logs and `/stats` |
| Time handling | Persist UTC timestamps; accept timezone-aware ISO-8601 inputs only |

## 10. Acceptance criteria

1. A valid submission returns `202` and a stable ID.
2. Repeating the same key and payload creates exactly one job.
3. Reusing a key with a different payload returns `409`.
4. A future `run_at` job is not claimed before its due time.
5. Two or more workers do not concurrently own the same valid lease.
6. Killing a worker during a job causes lease recovery and a subsequent attempt.
7. A stale worker cannot mark a job successful after a new lease has been issued.
8. A transient handler failure retries according to persisted backoff.
9. A permanently failing/exhausted job becomes `dead` and remains inspectable.
10. An operator can manually retry a dead job.
11. The partner job produces a recorded result on success.
12. Chaos and soak tests compare submitted jobs, terminal DB states, execution attempts, and partner receipt IDs.
13. `/stats` reports internally consistent state counts.
14. Fresh setup, migrations, API, worker, tests, lint, and type checks work from documented commands.

## 11. Assumptions and questions for client review

### Assumptions used for the first implementation
- One PostgreSQL database is the only infrastructure dependency.
- The first version is a single logical client deployment; idempotency is scoped to a default client identity until authentication is specified.
- Payload and result are JSON-compatible and subject to documented size limits.
- Default priority is `0`; higher integer values run before lower values among due jobs.
- FIFO ordering by creation time breaks ties within the same priority.
- The default attempt limit, lease duration, heartbeat interval, and backoff bounds are configuration values documented in `DESIGN.md`.
- The mock partner API's idempotency behavior is unknown until its contract is provided.

### Questions to ask the client
1. What is the expected maximum payload/result size?
2. Are clients authenticated, and how should idempotency keys be scoped?
3. What are the required throughput, latency, and queue retention targets?
4. Does priority require strict ordering, or is starvation prevention required?
5. What is the partner mock's exact idempotency contract and receipt lookup mechanism?
6. Which errors should be considered permanent versus retryable?
7. How long should succeeded and dead jobs be retained?
8. Should manual retry reuse the same job ID or create a linked new job? This PRD chooses same ID with preserved attempt history.
9. Are job cancellation and per-job timeout required?
10. What operator authentication/audit requirements apply?

## 12. Success metrics

- Accepted-to-terminal completion ratio, segmented by succeeded/dead.
- Number of accepted jobs absent from the database (target: zero under test assumptions).
- Duplicate job rows per idempotency key (target: zero).
- Stale-lease recovery count and recovery latency.
- Partner receipt count versus logical job count, interpreted under the at-least-once contract.
- Retry distribution and dead-letter rate.
- Queue wait time and execution duration percentiles.
- Worker heartbeat freshness and expired lease count.
