from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from sqlalchemy import func, select, update
from sqlalchemy.orm import Session

from app.config import Settings
from app.db import get_session_factory
from app.models import Job, JobStatus
from app.queue import (
    claim_one,
    complete_job,
    fail_job,
    heartbeat_job,
    reap_expired_leases,
    retry_delay_seconds,
)

BASE = 0.10
CAP = 0.40


def make_job(
    session: Session,
    *,
    name: str = "noop",
    priority: int = 2,
    run_at: datetime | None = None,
    max_attempts: int = 5,
    payload: dict[str, Any] | None = None,
) -> Job:
    job = Job(
        name=name,
        payload=payload or {},
        priority=priority,
        run_at=run_at or datetime.now(UTC) - timedelta(seconds=1),
        status=JobStatus.pending.value,
        attempts=0,
        max_attempts=max_attempts,
    )
    session.add(job)
    session.commit()
    session.refresh(job)
    return job


def expire_lease(session: Session, job_id: uuid.UUID) -> None:
    session.execute(
        update(Job)
        .where(Job.id == job_id)
        .values(lease_expires_at=datetime.now(UTC) - timedelta(seconds=5))
    )
    session.commit()


def test_claims_follow_priority_then_run_at() -> None:
    with get_session_factory()() as session:
        low = make_job(session, priority=1)
        high = make_job(session, priority=9)
        middle = make_job(session, priority=5)

    claimed: list[uuid.UUID] = []
    with get_session_factory()() as session:
        for _ in range(3):
            job = claim_one(session, "worker-a", 30)
            assert job is not None
            claimed.append(job.id)
            assert job.attempts == 1
            assert job.status == JobStatus.running.value
        assert claim_one(session, "worker-a", 30) is None

    assert claimed == [high.id, middle.id, low.id]


def test_future_jobs_are_not_claimable() -> None:
    future = datetime.now(UTC) + timedelta(hours=1)
    with get_session_factory()() as session:
        job = make_job(session, run_at=future)
    with get_session_factory()() as session:
        assert claim_one(session, "worker-a", 30) is None
        session.execute(
            update(Job)
            .where(Job.id == job.id)
            .values(run_at=datetime.now(UTC) - timedelta(seconds=1))
        )
        session.commit()
    with get_session_factory()() as session:
        claimed = claim_one(session, "worker-a", 30)
        assert claimed is not None
        assert claimed.id == job.id


def test_skip_locked_never_hands_out_the_same_row() -> None:
    same_run_at = datetime.now(UTC) - timedelta(hours=1)
    with get_session_factory()() as session:
        first = make_job(session, run_at=same_run_at, priority=5)
        second = make_job(session, run_at=same_run_at, priority=5)

    with get_session_factory()() as locked_session, get_session_factory()() as claimant:
        locked_id = locked_session.execute(
            select(Job.id)
            .where(Job.status == JobStatus.pending.value)
            .order_by(Job.priority.desc(), Job.run_at.asc(), Job.id.asc())
            .limit(1)
            .with_for_update()
        ).scalar_one()
        claimed = claim_one(claimant, "worker-b", 30)
        assert claimed is not None
        assert claimed.id != locked_id
        assert claimed.id in {first.id, second.id}
        locked_session.rollback()

    with get_session_factory()() as session:
        locked = session.get(Job, locked_id)
        assert locked is not None
        assert locked.status == JobStatus.pending.value


def test_complete_requires_the_current_lock_token() -> None:
    with get_session_factory()() as session:
        job = make_job(session)
    with get_session_factory()() as session:
        claimed = claim_one(session, "worker-a", 30)
        assert claimed is not None
        token = claimed.lock_token
        assert token is not None
        assert complete_job(session, claimed.id, uuid.uuid4(), {"ok": True}) is False
        assert complete_job(session, claimed.id, token, {"ok": True}) is True
    with get_session_factory()() as session:
        stored = session.get(Job, job.id)
        assert stored is not None
        assert stored.status == JobStatus.succeeded.value
        assert stored.result == {"ok": True}
        assert stored.finished_at is not None
        assert stored.lock_token is None
        assert stored.lease_expires_at is None


def test_heartbeat_extends_the_lease() -> None:
    with get_session_factory()() as session:
        make_job(session)
    with get_session_factory()() as session:
        claimed = claim_one(session, "worker-a", 1)
        assert claimed is not None
        token = claimed.lock_token
        assert token is not None
        assert heartbeat_job(session, claimed.id, token, 120) is True
    with get_session_factory()() as session:
        stored = session.get(Job, claimed.id)
        assert stored is not None
        assert stored.lease_expires_at is not None
        assert stored.lease_expires_at > datetime.now(UTC) + timedelta(seconds=60)
        assert heartbeat_job(session, claimed.id, uuid.uuid4(), 120) is False


def test_expired_lease_requeues_and_keeps_attempts() -> None:
    with get_session_factory()() as session:
        job = make_job(session)
    with get_session_factory()() as session:
        claimed = claim_one(session, "worker-a", 30)
        assert claimed is not None
        expire_lease(session, claimed.id)
        result = reap_expired_leases(session)
        assert result.requeued == 1
        assert result.dead_lettered == 0
    with get_session_factory()() as session:
        stored = session.get(Job, job.id)
        assert stored is not None
        assert stored.status == JobStatus.pending.value
        assert stored.attempts == 1
        assert stored.lock_token is None
        assert stored.lease_expires_at is None
        assert stored.last_error is not None
        again = claim_one(session, "worker-b", 30)
        assert again is not None
        assert again.attempts == 2


def test_expired_lease_dead_letters_exhausted_job() -> None:
    with get_session_factory()() as session:
        make_job(session, max_attempts=1)
    with get_session_factory()() as session:
        claimed = claim_one(session, "worker-a", 30)
        assert claimed is not None
        expire_lease(session, claimed.id)
        result = reap_expired_leases(session)
        assert result.requeued == 0
        assert result.dead_lettered == 1
    with get_session_factory()() as session:
        stored = session.get(Job, claimed.id)
        assert stored is not None
        assert stored.status == JobStatus.failed.value
        assert stored.finished_at is not None
        assert "attempts exhausted" in (stored.last_error or "")


def test_failure_retries_then_dead_letters_without_deleting() -> None:
    with get_session_factory()() as session:
        job = make_job(session, max_attempts=2)
    with get_session_factory()() as session:
        first = claim_one(session, "worker-a", 30)
        assert first is not None
        token = first.lock_token
        assert token is not None
        result = fail_job(
            session,
            job_id=first.id,
            attempts=first.attempts,
            max_attempts=first.max_attempts,
            lock_token=token,
            error="boom",
            permanent=False,
            base_seconds=BASE,
            max_seconds=CAP,
        )
        assert result.outcome == "pending"
        session.execute(
            update(Job)
            .where(Job.id == first.id)
            .values(run_at=datetime.now(UTC) - timedelta(seconds=1))
        )
        session.commit()

    with get_session_factory()() as session:
        stored = session.get(Job, job.id)
        assert stored is not None
        assert stored.last_error == "boom"
        assert stored.attempts == 1
        second = claim_one(session, "worker-a", 30)
        assert second is not None
        token2 = second.lock_token
        assert token2 is not None
        result = fail_job(
            session,
            job_id=second.id,
            attempts=second.attempts,
            max_attempts=second.max_attempts,
            lock_token=token2,
            error="boom again",
            permanent=False,
            base_seconds=BASE,
            max_seconds=CAP,
        )
        assert result.outcome == "failed"

    with get_session_factory()() as session:
        stored = session.get(Job, job.id)
        assert stored is not None
        assert stored.status == JobStatus.failed.value
        assert stored.last_error == "boom again"
        assert stored.attempts == 2
        assert stored.finished_at is not None


def test_permanent_failure_dead_letters_immediately() -> None:
    with get_session_factory()() as session:
        job = make_job(session, max_attempts=10)
    with get_session_factory()() as session:
        claimed = claim_one(session, "worker-a", 30)
        assert claimed is not None
        token = claimed.lock_token
        assert token is not None
        result = fail_job(
            session,
            job_id=claimed.id,
            attempts=claimed.attempts,
            max_attempts=claimed.max_attempts,
            lock_token=token,
            error="bad payload",
            permanent=True,
            base_seconds=BASE,
            max_seconds=CAP,
        )
        assert result.outcome == "failed"
    with get_session_factory()() as session:
        stored = session.get(Job, job.id)
        assert stored is not None
        assert stored.status == JobStatus.failed.value
        assert stored.attempts == 1


def test_stale_worker_cannot_complete_after_reclaim() -> None:
    with get_session_factory()() as session:
        make_job(session)
    with get_session_factory()() as session:
        first = claim_one(session, "worker-a", 30)
        assert first is not None
        old_token = first.lock_token
        assert old_token is not None
        expire_lease(session, first.id)
        reap_expired_leases(session)
    with get_session_factory()() as session:
        second = claim_one(session, "worker-b", 30)
        assert second is not None
        new_token = second.lock_token
        assert new_token is not None
        assert complete_job(session, second.id, old_token, {"stale": True}) is False
        assert complete_job(session, second.id, new_token, {"fresh": True}) is True
    with get_session_factory()() as session:
        stored = session.get(Job, second.id)
        assert stored is not None
        assert stored.result == {"fresh": True}


def test_retry_delay_is_deterministic_additive_and_capped() -> None:
    first = retry_delay_seconds(2, BASE, CAP, "token")
    second = retry_delay_seconds(2, BASE, CAP, "token")
    other = retry_delay_seconds(2, BASE, CAP, "different")
    assert first == second
    assert first != other
    assert BASE * 2 <= first < BASE * 4
    assert retry_delay_seconds(100, BASE, CAP, "token") == CAP
    assert retry_delay_seconds(1, 0, CAP, "token") == 0.0


def test_retry_after_uses_database_clock() -> None:
    with get_session_factory()() as session:
        job = make_job(session)
    with get_session_factory()() as session:
        claimed = claim_one(session, "worker-a", 30)
        assert claimed is not None
        token = claimed.lock_token
        assert token is not None
        result = fail_job(
            session,
            job_id=claimed.id,
            attempts=claimed.attempts,
            max_attempts=claimed.max_attempts,
            lock_token=token,
            error="rate limited",
            permanent=False,
            base_seconds=BASE,
            max_seconds=CAP,
            retry_after_seconds=0.25,
        )
        assert result.outcome == "pending"
    with get_session_factory()() as session:
        stored = session.get(Job, job.id)
        assert stored is not None
        remaining = session.execute(
            select(func.extract("epoch", stored.run_at - func.now()))
        ).scalar_one()
        assert 0.1 < float(remaining) <= 0.3


def test_priority_aging_promotes_old_low_priority_work(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "app.queue.get_settings",
        lambda: Settings(priority_age_seconds=1.0, priority_age_cap=9),
    )
    with get_session_factory()() as session:
        old_low = make_job(session, priority=1)
        session.execute(
            update(Job)
            .where(Job.id == old_low.id)
            .values(created_at=datetime.now(UTC) - timedelta(seconds=30))
        )
        new_high = make_job(session, priority=9)
    with get_session_factory()() as session:
        claimed = claim_one(session, "worker-a", 30)
        assert claimed is not None
        assert claimed.id == old_low.id
        assert claimed.priority == 1
    assert new_high is not None
