"""All state transitions of a job live here.

The queue is Postgres itself. Claiming is one atomic statement using
``FOR UPDATE SKIP LOCKED``, so workers never need a broker and never claim the
same row at the same time.
"""

from __future__ import annotations

import hashlib
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import case, func, null, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from app.models import Job, JobStatus, Worker


@dataclass(frozen=True)
class ReapResult:
    requeued: int
    dead_lettered: int


@dataclass(frozen=True)
class FailResult:
    outcome: str
    attempts: int
    max_attempts: int


def claim_one(session: Session, worker_id: str, lease_seconds: float) -> Job | None:
    """Atomically claim the highest-priority ready job, or return ``None``.

    Priority is higher-is-first. Ties are broken by ``run_at`` then ``id`` so
    ordering is deterministic and starvation is bounded by priorities.
    """
    token = uuid.uuid4()
    candidate = (
        select(Job.id)
        .where(Job.status == JobStatus.pending.value, Job.run_at <= func.now())
        .order_by(Job.priority.desc(), Job.run_at.asc(), Job.id.asc())
        .limit(1)
        .with_for_update(skip_locked=True)
        .cte("candidate")
    )
    stmt = (
        update(Job)
        .where(Job.id == candidate.c.id)
        .values(
            status=JobStatus.running.value,
            attempts=Job.attempts + 1,
            locked_by=worker_id,
            lock_token=token,
            locked_at=func.now(),
            lease_expires_at=func.now()
            + func.make_interval(0, 0, 0, 0, 0, 0, float(lease_seconds)),
            updated_at=func.now(),
        )
        .returning(Job)
    )
    job = session.execute(stmt).scalar_one_or_none()
    session.commit()
    return job


def complete_job(
    session: Session,
    job_id: uuid.UUID,
    lock_token: uuid.UUID,
    result: dict[str, Any],
) -> bool:
    """Mark a job succeeded. Returns False if the lease was already lost."""
    stmt = (
        update(Job)
        .where(
            Job.id == job_id,
            Job.lock_token == lock_token,
            Job.status == JobStatus.running.value,
        )
        .values(
            status=JobStatus.succeeded.value,
            result=result,
            last_error=None,
            finished_at=func.now(),
            updated_at=func.now(),
            locked_by=null(),
            lock_token=null(),
            locked_at=null(),
            lease_expires_at=null(),
        )
        .returning(Job.id)
    )
    updated = session.execute(stmt).scalar_one_or_none()
    session.commit()
    return updated is not None


def retry_delay_seconds(attempt: int, base_seconds: float, max_seconds: float, token: str) -> float:
    """Exponential backoff, capped, with deterministic 50-100% jitter.

    Deterministic jitter keeps tests reproducible while still spreading retries
    of jobs that failed in the same batch.
    """
    if base_seconds <= 0:
        return 0.0
    raw: float = min(max_seconds, base_seconds * (2.0 ** max(0, attempt - 1)))
    digest = hashlib.blake2b(f"{token}:{attempt}".encode(), digest_size=4).digest()
    fraction: float = float(int.from_bytes(digest, "big")) / 2**32
    jitter: float = 0.5 + 0.5 * fraction
    return raw * jitter


def fail_job(
    session: Session,
    *,
    job_id: uuid.UUID,
    attempts: int,
    max_attempts: int,
    lock_token: uuid.UUID,
    error: str,
    permanent: bool,
    base_seconds: float,
    max_seconds: float,
) -> FailResult:
    """Record a failed attempt and either schedule a retry or dead-letter.

    ``permanent`` failures (bad payload, unknown job type) skip retries. Any
    job that exhausts ``max_attempts`` stays in the table with status
    ``failed``: it is the dead-letter queue, inspectable and manually retryable.
    """
    exhausted = permanent or attempts >= max_attempts
    now = datetime.now(UTC)
    status = JobStatus.failed.value if exhausted else JobStatus.pending.value
    finished_at: datetime | None = now
    run_at = now
    if not exhausted:
        delay = retry_delay_seconds(attempts, base_seconds, max_seconds, str(job_id))
        run_at = now + timedelta(seconds=delay)
        finished_at = None

    stmt = (
        update(Job)
        .where(
            Job.id == job_id,
            Job.lock_token == lock_token,
            Job.status == JobStatus.running.value,
        )
        .values(
            status=status,
            run_at=run_at,
            last_error=error[:4000],
            finished_at=finished_at,
            updated_at=func.now(),
            locked_by=null(),
            lock_token=null(),
            locked_at=null(),
            lease_expires_at=null(),
        )
        .returning(Job.id)
    )
    updated = session.execute(stmt).scalar_one_or_none()
    session.commit()
    if updated is None:
        return FailResult(outcome="lost", attempts=attempts, max_attempts=max_attempts)
    return FailResult(
        outcome=status,
        attempts=attempts,
        max_attempts=max_attempts,
    )


def heartbeat_job(
    session: Session, job_id: uuid.UUID, lock_token: uuid.UUID, lease_seconds: float
) -> bool:
    """Extend a running job's lease while its handler is alive."""
    stmt = (
        update(Job)
        .where(
            Job.id == job_id,
            Job.lock_token == lock_token,
            Job.status == JobStatus.running.value,
        )
        .values(
            lease_expires_at=func.now()
            + func.make_interval(0, 0, 0, 0, 0, 0, float(lease_seconds)),
            updated_at=func.now(),
        )
        .returning(Job.id)
    )
    updated = session.execute(stmt).scalar_one_or_none()
    session.commit()
    return updated is not None


def reap_expired_leases(session: Session) -> ReapResult:
    """Recover jobs whose worker stopped heartbeating.

    Exhausted jobs become ``failed``; the rest go back to ``pending``.
    """
    expired = (
        select(Job.id)
        .where(
            Job.status == JobStatus.running.value,
            Job.lease_expires_at.is_not(None),
            Job.lease_expires_at < func.now(),
        )
        .with_for_update(skip_locked=True)
        .cte("expired")
    )
    exhausted = Job.attempts >= Job.max_attempts
    stmt = (
        update(Job)
        .where(
            Job.id.in_(select(expired.c.id)),
            Job.status == JobStatus.running.value,
        )
        .values(
            status=case(
                (exhausted, JobStatus.failed.value),
                else_=JobStatus.pending.value,
            ),
            run_at=case((exhausted, Job.run_at), else_=func.now()),
            finished_at=case((exhausted, func.now()), else_=null()),
            last_error=case(
                (
                    exhausted,
                    func.coalesce(
                        Job.last_error,
                        "attempts exhausted after worker lease expired",
                    ),
                ),
                else_=func.coalesce(
                    Job.last_error,
                    "worker lease expired; job re-queued",
                ),
            ),
            locked_by=null(),
            lock_token=null(),
            locked_at=null(),
            lease_expires_at=null(),
            updated_at=func.now(),
        )
        .returning(Job.status)
    )
    rows = session.execute(stmt).all()
    session.commit()
    requeued = sum(1 for row in rows if row[0] == JobStatus.pending.value)
    dead_lettered = sum(1 for row in rows if row[0] == JobStatus.failed.value)
    return ReapResult(requeued=requeued, dead_lettered=dead_lettered)


def register_worker(
    session: Session,
    *,
    worker_id: str,
    hostname: str,
    pid: int,
    concurrency: int,
) -> None:
    stmt = (
        pg_insert(Worker)
        .values(
            id=worker_id,
            hostname=hostname,
            pid=pid,
            concurrency=concurrency,
            started_at=func.now(),
            last_seen=func.now(),
            stopped_at=null(),
        )
        .on_conflict_do_update(
            index_elements=[Worker.id],
            set_={
                "hostname": hostname,
                "pid": pid,
                "concurrency": concurrency,
                "started_at": func.now(),
                "last_seen": func.now(),
                "stopped_at": null(),
            },
        )
    )
    session.execute(stmt)
    session.commit()


def heartbeat_worker(session: Session, worker_id: str) -> bool:
    stmt = (
        update(Worker)
        .where(Worker.id == worker_id)
        .values(last_seen=func.now())
        .returning(Worker.id)
    )
    updated = session.execute(stmt).scalar_one_or_none()
    session.commit()
    return updated is not None


def mark_worker_stopped(session: Session, worker_id: str) -> None:
    stmt = (
        update(Worker)
        .where(Worker.id == worker_id)
        .values(stopped_at=func.now(), last_seen=func.now())
    )
    session.execute(stmt)
    session.commit()
