"""All state transitions of a job live here.

The queue is Postgres itself. Claiming is one atomic statement using
``FOR UPDATE SKIP LOCKED``, so workers never need a broker and never claim the
same row at the same time.
"""

from __future__ import annotations

import hashlib
import uuid
from dataclasses import dataclass
from typing import Any

from sqlalchemy import case, func, null, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from app.config import get_settings
from app.models import Job, JobAttempt, JobStatus, Worker


@dataclass(frozen=True)
class ReapResult:
    requeued: int
    dead_lettered: int


@dataclass(frozen=True)
class FailResult:
    outcome: str
    attempts: int
    max_attempts: int


def _token_hash(token: uuid.UUID) -> str:
    return hashlib.sha256(str(token).encode()).hexdigest()


def claim_one(session: Session, worker_id: str, lease_seconds: float) -> Job | None:
    """Atomically claim the highest-priority ready job, or return ``None``.

    Priority is higher-is-first with bounded aging: a job gains one effective
    priority point per configured age window, up to a configured cap. Ties are
    broken by ``run_at`` then ``id`` so ordering is deterministic.
    """
    settings = get_settings()
    token = uuid.uuid4()
    age_seconds = func.extract("epoch", func.now() - Job.created_at)
    age_boost = func.least(
        func.floor(age_seconds / settings.priority_age_seconds),
        settings.priority_age_cap,
    )
    effective_priority = Job.priority + age_boost
    candidate = (
        select(Job.id)
        .where(Job.status == JobStatus.pending.value, Job.run_at <= func.now())
        .order_by(effective_priority.desc(), Job.run_at.asc(), Job.id.asc())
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
    if job is not None:
        session.add(
            JobAttempt(
                job_id=job.id,
                attempt_number=job.attempts,
                worker_id=worker_id,
                lease_token_hash=_token_hash(token),
                started_at=func.now(),
                outcome="running",
            )
        )
    session.commit()
    return job


def complete_job(
    session: Session,
    job_id: uuid.UUID,
    lock_token: uuid.UUID,
    result: dict[str, Any],
) -> bool:
    """Mark a job succeeded. Returns False if the lease was already lost."""
    attempt_number = session.scalar(
        select(Job.attempts).where(
            Job.id == job_id,
            Job.lock_token == lock_token,
            Job.status == JobStatus.running.value,
        )
    )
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
    if updated is not None and attempt_number is not None:
        session.execute(
            update(JobAttempt)
            .where(
                JobAttempt.job_id == job_id,
                JobAttempt.attempt_number == attempt_number,
            )
            .values(
                outcome="succeeded",
                finished_at=func.now(),
                result_summary=result,
                error_code=null(),
                error_message=null(),
            )
        )
    session.commit()
    return updated is not None


def retry_delay_seconds(attempt: int, base_seconds: float, max_seconds: float, token: str) -> float:
    """Exponential backoff capped before additive, deterministic jitter.

    The exponential delay is capped at ``max_seconds`` first. Jitter then adds
    0-100% of that delay, capped again so the final value never exceeds
    ``max_seconds``. The floor is therefore the backoff itself, never a
    fraction of it.
    """
    if base_seconds <= 0:
        return 0.0
    raw: float = min(max_seconds, base_seconds * (2.0 ** max(0, attempt - 1)))
    digest = hashlib.blake2b(f"{token}:{attempt}".encode(), digest_size=4).digest()
    fraction: float = float(int.from_bytes(digest, "big")) / 2**32
    return min(max_seconds, raw * (1.0 + fraction))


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
    retry_after_seconds: float | None = None,
) -> FailResult:
    """Record a failed attempt and either schedule a retry or dead-letter.

    ``permanent`` failures skip retries. A valid ``Retry-After`` delay overrides
    exponential backoff for transient failures. Any job that exhausts
    ``max_attempts`` stays in the table with status ``failed``: it is the
    dead-letter queue, inspectable and manually retryable.
    """
    settings = get_settings()
    exhausted = permanent or attempts >= max_attempts
    status = JobStatus.failed.value if exhausted else JobStatus.pending.value
    values: dict[str, Any] = {
        "status": status,
        "last_error": error[: settings.max_error_chars],
        "updated_at": func.now(),
        "locked_by": null(),
        "lock_token": null(),
        "locked_at": null(),
        "lease_expires_at": null(),
    }
    if exhausted:
        values["run_at"] = Job.run_at
        values["finished_at"] = func.now()
    else:
        if retry_after_seconds is not None:
            delay = min(max_seconds, max(0.0, retry_after_seconds))
        else:
            delay = retry_delay_seconds(attempts, base_seconds, max_seconds, str(job_id))
        values["run_at"] = func.now() + func.make_interval(0, 0, 0, 0, 0, 0, delay)
        values["finished_at"] = null()

    stmt = (
        update(Job)
        .where(
            Job.id == job_id,
            Job.lock_token == lock_token,
            Job.status == JobStatus.running.value,
        )
        .values(**values)
        .returning(Job.id)
    )
    updated = session.execute(stmt).scalar_one_or_none()
    if updated is not None:
        session.execute(
            update(JobAttempt)
            .where(
                JobAttempt.job_id == job_id,
                JobAttempt.attempt_number == attempts,
            )
            .values(
                outcome="permanent_failure" if permanent else "retryable_failure",
                finished_at=func.now(),
                error_code="permanent" if permanent else "transient",
                error_message=error[: settings.max_error_chars],
            )
        )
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
        .returning(Job.status, Job.attempts, Job.id)
    )
    rows = session.execute(stmt).all()
    for status, attempt_number, job_id in rows:
        message = (
            "attempts exhausted after worker lease expired"
            if status == JobStatus.failed.value
            else "worker lease expired; job re-queued"
        )
        session.execute(
            update(JobAttempt)
            .where(
                JobAttempt.job_id == job_id,
                JobAttempt.attempt_number == attempt_number,
            )
            .values(
                outcome="lease_expired",
                finished_at=func.now(),
                error_code="lease_expired",
                error_message=message,
            )
        )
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
