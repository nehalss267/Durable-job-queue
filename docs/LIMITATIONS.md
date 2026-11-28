# Limitations and Failure Modes

This service improves durability and recovery, but it cannot remove every failure mode. The guarantees are conditional and intentionally narrower than “exactly once.”

## 1. PostgreSQL is a critical dependency
If PostgreSQL is unavailable, new submissions cannot be durably accepted and workers cannot safely claim/acknowledge jobs. The API must return a failure rather than claim acceptance. Recovery depends on PostgreSQL becoming available again.

## 2. Database durability is an assumption
“No accepted job is lost” assumes committed transactions survive according to PostgreSQL's configured durability, the persistent volume is retained, backups are valid, and operators do not delete job rows. A destroyed volume without a recoverable backup can lose accepted work.

## 3. At-least-once execution can duplicate external effects
A worker may complete an external side effect and crash before recording success. After lease expiry, another worker can execute the job again. The mock partner now replays an accepted receipt for the same key, so accepted effects are deduplicated there, but rejected attempts may be retried under the same key. Exactly-once side effects still require the receiving system to honour the key across its own failure windows.

## 4. Lease expiry is not proof of process death
A paused process, long GC pause, network partition or overloaded host can miss heartbeats while still running. The service may reassign the job while the old worker continues. Fencing prevents stale database acknowledgements but cannot retract an HTTP request already sent.

## 5. Long-running handlers need cooperation
Handlers must set realistic timeouts, heartbeat, and stop or avoid side effects when they detect lease loss. A handler that ignores cancellation can continue consuming resources after losing its lease.

## 6. Partner API behavior is outside the queue's control
The partner can be slow, unavailable, rate-limited, change response semantics, accept a request but drop its response, or fail to honor idempotency keys. Retry classification must be adapted to its actual contract.

## 7. Priority aging is bounded, not fair scheduling
Low-priority jobs gain up to `PRIORITY_AGE_CAP` effective priority points as they age. A continuous stream of high-priority work can still win ties, and the aging expression cannot use an expression index because it includes `now()`. `EXPLAIN (ANALYZE, BUFFERS)` showed a sort over pending rows; a precomputed aging column may be needed at much larger backlog sizes.

## 8. Polling creates database load
Workers periodically query PostgreSQL. Large worker fleets, short poll intervals, unbounded scans, or missing indexes can increase database load. Batch size, poll interval, indexes and connection pool limits require soak testing.

## 9. Stats are snapshots
`GET /stats` reads from one `REPEATABLE READ` transaction, so its counters agree with each other. It is still a point-in-time operational view, not billing or correctness data, and a new request may see a newer snapshot.

## 10. Retention and storage growth
Job payloads, results, `job_attempts` and `operator_actions` grow without retention/archival. Deleting rows too early can break client status lookups, attempt evidence and idempotency replay behavior. Retention policy and idempotency-key expiry must be designed together.

## 11. Payload and result constraints
JSONB does not make arbitrarily large payloads safe. Submissions are capped by `MAX_PAYLOAD_BYTES`, handler results by `MAX_RESULT_BYTES`, and stored errors by `MAX_ERROR_CHARS`. These limits protect row size, WAL and backups; store references rather than binary data for large artifacts.

## 12. No built-in multi-region high availability
The initial design uses one PostgreSQL primary. It does not implement multi-region consensus or automatic failover. A failover may introduce availability gaps and must preserve the database's durability guarantees.

## 13. Operator endpoints are sensitive
Dead-job payloads and manual retry operations can expose customer data or trigger repeated business actions. Operator routes accept `X-API-Key` when `OPERATOR_API_KEY` is set, and manual retries write an `operator_actions` audit row. Authorization, payload redaction and retention of audit data are still deployment responsibilities.

## 14. Clock and time assumptions
Claim, lease and retry scheduling use PostgreSQL time; retry delays are computed as SQL intervals from `func.now()`. Manual retry requeue uses API-process time, which is not an ownership decision. Store and compare timestamps in UTC.

## 15. The system cannot guarantee business success
A job can be durably accepted and eventually dead-lettered. “No job lost” means retained and inspectable, not that every external operation will succeed.
