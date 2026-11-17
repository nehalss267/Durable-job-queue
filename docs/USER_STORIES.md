# User Stories and Acceptance Criteria
## PostgreSQL-Backed Reliable Job Queue

Stories are grouped by epic. Priority labels: **P0** = required for the assessment's core guarantee; **P1** = required for a usable operator experience; **P2** = hardening or future extension.

## Epic A — Job submission and client contract

### US-001 — Submit a named job (P0)
**As an API client**, I want to submit a named job with a JSON payload so that work can run outside my request lifecycle.

Acceptance criteria:
- Given a registered job type and valid payload, when I submit `POST /jobs`, then the service persists the job and returns `202` with a stable ID.
- The job is visible through `GET /jobs/{id}` immediately after acceptance.
- Unknown job types and invalid payloads return a structured `422`.
- The API does not acknowledge acceptance before the database transaction commits.
- An unavailable database results in a non-success response; the API must not pretend the job was accepted.

### US-002 — Set job priority (P1)
**As an API client**, I want to specify an optional priority so that urgent due jobs are preferred.

Acceptance criteria:
- Omitted priority defaults to `0`.
- Higher integer priority is claimed before lower priority among due jobs.
- FIFO by `created_at` breaks ties.
- Priority does not preempt running work.
- Tests create mixed-priority jobs and verify claim order.

### US-003 — Schedule a job for later (P0)
**As an API client**, I want to specify a future `run_at` so that work is not executed early.

Acceptance criteria:
- The API accepts timezone-aware timestamps and normalizes them to UTC.
- Naive timestamps are rejected.
- A future job is visible as scheduled but is not claimable before its due time.
- Once due, the job becomes eligible without an external scheduler.
- Clock-sensitive tests use a controllable clock or bounded time windows rather than arbitrary sleeps.

### US-004 — Safely retry a submission (P0)
**As an API client**, I want to reuse an idempotency key when a request times out so that I do not create duplicate logical jobs.

Acceptance criteria:
- `Idempotency-Key` is required.
- Same client + same key + same canonical body returns the original job ID.
- Same client + same key + different canonical body returns `409`.
- Concurrent requests with the same key create exactly one job.
- Idempotency survives API restart.
- Job and idempotency mapping are committed atomically.

### US-005 — Inspect job status and result (P0)
**As an API client**, I want to retrieve a job by ID so that I can determine whether it is queued, running, succeeded or dead.

Acceptance criteria:
- `GET /jobs/{id}` returns state, type, priority, schedule, attempt count and timestamps.
- Successful jobs include the persisted result.
- Non-successful jobs do not expose a misleading result.
- Missing IDs return `404`.
- Internal lease token, secrets and traceback are never returned.

## Epic B — Worker execution and concurrency

### US-006 — Claim work safely (P0)
**As a worker process**, I want to atomically claim one due job so that multiple workers do not own the same live lease.

Acceptance criteria:
- Claim uses a short transaction and row-level locking with `SKIP LOCKED` or an equivalent proven atomic mechanism.
- Claim commits before handler execution begins.
- Each claim gets a unique lease token and expiry.
- Attempt count increments exactly once per claim.
- Concurrent worker tests show no two workers hold the same valid lease.

### US-007 — Execute a registered handler (P0)
**As a worker process**, I want to dispatch by `job_type` to a registered handler so that different background tasks share the same execution lifecycle.

Acceptance criteria:
- Unknown persisted job types fail safely and become inspectable.
- Handler input is validated/typed.
- Handler result is JSON serializable and persisted before success is acknowledged.
- Handler execution does not occur inside a long-lived DB transaction.
- Exceptions are classified into retryable or permanent outcomes.

### US-008 — Renew a lease during long work (P0)
**As a worker**, I want to heartbeat my lease so that a healthy long-running task is not reclaimed prematurely.

Acceptance criteria:
- Heartbeat extends lease only when job ID, worker ID and lease token match.
- A worker that cannot renew knows it may have lost ownership and must stop/avoid acknowledgement.
- Heartbeat interval is safely below lease duration.
- Heartbeat failure is logged and observable.
- Tests verify stale lease tokens cannot renew a new owner's lease.

### US-009 — Recover a worker crash (P0)
**As an operator**, I want abandoned jobs to become eligible again after lease expiry so that worker crashes do not permanently strand work.

Acceptance criteria:
- Expired `running` leases are discovered by a recovery loop.
- Recovery is safe under multiple concurrent recovery processes.
- Recovered jobs are queued for another attempt or dead-lettered when attempts are exhausted.
- A stale worker cannot overwrite the new attempt's state.
- Tests kill a worker after claim and verify eventual recovery.

### US-010 — Stop workers gracefully (P1)
**As an operator**, I want a worker to stop claiming new jobs on shutdown so that deployments do not unnecessarily interrupt active work.

Acceptance criteria:
- Shutdown stops new claims.
- Active handlers receive a bounded grace period.
- Work not completed before shutdown is left to lease recovery.
- Shutdown does not mark unfinished work successful.
- A forced kill remains recoverable.

## Epic C — Retry and dead-letter handling

### US-011 — Retry transient failures (P0)
**As a job author**, I want transient errors to retry automatically so that temporary partner outages do not require manual intervention.

Acceptance criteria:
- Retryable errors schedule a future `available_at`/`run_at`.
- Backoff grows exponentially, includes jitter and is capped.
- Retry timing is persisted in PostgreSQL.
- Retry attempts are bounded.
- Tests verify the configured schedule with deterministic jitter/clock injection.

### US-012 — Stop retrying permanent failures (P0)
**As an operator**, I want permanent failures to stop retrying so that invalid jobs do not consume worker capacity indefinitely.

Acceptance criteria:
- Permanent handler errors can dead-letter immediately.
- Exhausted retry budget transitions to `dead`.
- Last safe error summary and attempt history remain available.
- Dead jobs are excluded from normal claim queries.
- Tests verify no further automatic claims occur after dead-lettering.

### US-013 — Inspect dead jobs (P1)
**As an incident operator**, I want to list and inspect dead jobs so that I can diagnose recurring failures.

Acceptance criteria:
- Operator listing is paginated and filterable by state/type/time.
- Attempt history includes timestamps, worker ID, outcome and safe error summary.
- Payload exposure is bounded and access-controlled.
- Stack traces and secrets are not exposed to ordinary clients.
- Investigation does not mutate job state.

### US-014 — Manually retry a dead job (P1)
**As an incident operator**, I want to requeue a dead job after remediation so that recoverable work can complete without resubmission.

Acceptance criteria:
- Only eligible dead jobs can be manually retried.
- The action requires an operator reason and identity.
- State change and audit event commit atomically.
- Previous attempt history is retained.
- Repeated/concurrent manual retry requests cannot create duplicate active execution ownership.
- The job ID remains stable in v1.

## Epic D — Partner API integration

### US-015 — Execute a partner request (P0)
**As a product team**, I want a `partner.request` job type that calls the mock partner API so that the system demonstrates real external I/O.

Acceptance criteria:
- Handler uses the mock's documented method, path and payload.
- Connect and read timeouts are explicit.
- Retryable network/5xx/rate-limit failures are classified correctly.
- Permanent validation/business 4xx failures are not blindly retried.
- Successful partner response summary is persisted as the job result.
- Logs redact credentials and configured sensitive fields.

### US-016 — Prevent duplicate partner effects where supported (P0)
**As a job author**, I want a stable partner idempotency key so that repeated execution attempts do not create repeated partner-side effects when the partner supports idempotency.

Acceptance criteria:
- The same logical job sends the same partner idempotency key on every attempt.
- The key is derived deterministically from the stable job ID or domain operation ID.
- Chaos tests kill a worker after partner success but before DB acknowledgement.
- With partner idempotency enabled, repeated HTTP attempts map to one logical partner receipt/effect.
- Without partner idempotency, tests document and demonstrate the duplicate-effect window rather than claiming exactly-once behavior.

## Epic E — Observability and operations

### US-017 — View system health (P0)
**As an operator**, I want `GET /stats` to show queue and execution health so that I can identify backlog or worker failure quickly.

Acceptance criteria:
- Counts by state are returned.
- Due backlog and future scheduled work are separate.
- Oldest due job age is returned.
- Active and expired lease counts are returned.
- Database availability is represented.
- Query work is bounded and supported by indexes.
- Stats tests compare reported values with known fixture rows.

### US-018 — Diagnose a stuck queue (P1)
**As an operator**, I want stale leases, oldest queued age and worker heartbeat freshness so that I can distinguish slow jobs from dead workers.

Acceptance criteria:
- Expired leases are counted.
- Oldest due queued age is calculated using UTC.
- Worker heartbeat status has a documented freshness threshold.
- Metrics are point-in-time snapshots and explicitly not a transactional guarantee.

### US-019 — Run the service locally (P0)
**As a developer/reviewer**, I want one documented Compose command to start the service so that I can reproduce the assessment environment.

Acceptance criteria:
- `docker compose up` starts PostgreSQL, API and at least one worker.
- Migrations run through a deterministic documented step or entrypoint.
- Health checks wait for database readiness.
- Environment variables and defaults are documented.
- No undeclared infrastructure service is required.

### US-020 — Verify guarantees with chaos and soak tests (P0)
**As a reviewer**, I want repeatable failure-injection tests so that the delivery claims are supported by evidence.

Acceptance criteria:
- Tests cover worker death after claim, during partner call, and after partner success before DB acknowledgement.
- Soak test submits thousands of jobs and runs several workers with randomized kills.
- Test records accepted logical IDs, DB terminal states, attempts and partner receipts.
- No accepted job disappears from durable DB state under the test assumptions.
- Duplicate partner receipts are judged against the partner's actual idempotency contract.
- Test output includes counts and a clear pass/fail reconciliation.

## Cross-cutting definition of done

A story is done only when:
1. Implementation follows the reviewed state machine and transaction boundaries.
2. Tests cover success, validation failure, transient failure and relevant crash boundary.
3. No test depends on arbitrary long sleeps when a clock/fake dependency can be injected.
4. ruff and mypy pass without inline suppressions.
5. API and operator behavior are documented.
6. Logs do not expose secrets or lease tokens.
7. The behavior is explainable and can be modified during the live walkthrough.
