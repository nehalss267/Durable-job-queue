from __future__ import annotations

import time
import uuid
from datetime import UTC, datetime, timedelta
from typing import Annotated

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Response, status
from sqlalchemy import func, select, text
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.orm import Session

from app.config import get_settings
from app.db import get_session
from app.handlers import HANDLERS
from app.models import Job, JobAttempt, JobStatus, OperatorAction, Worker
from app.queue import reap_expired_leases, retry_delay_seconds
from app.schemas import (
    BacklogStats,
    JobAttemptRead,
    JobCreate,
    JobList,
    JobRead,
    LeaseStats,
    RetryRequest,
    StatsResponse,
    StatusCounts,
    ThroughputStats,
    WorkerRead,
    WorkerStats,
)

router = APIRouter()

SessionDep = Annotated[Session, Depends(get_session)]


def require_operator_key(
    x_api_key: Annotated[str | None, Header(alias="X-API-Key")] = None,
) -> None:
    """Protect operator routes when an API key is configured."""
    expected = get_settings().operator_api_key
    if expected and x_api_key != expected:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED, detail="operator key required"
        )


def _fetch_by_idempotency_key(session: Session, key: str) -> Job | None:
    stmt = select(Job).where(Job.idempotency_key == key)
    return session.execute(stmt).scalar_one_or_none()


@router.post("/jobs", response_model=JobRead, status_code=status.HTTP_201_CREATED)
def create_job(
    body: JobCreate,
    response: Response,
    session: SessionDep,
    idempotency_header: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
) -> JobRead:
    """Submit a named job.

    An ``Idempotency-Key`` (header or body field) makes submission retries
    safe: a repeat returns the original job instead of creating a second one.
    """
    settings = get_settings()
    header_key = idempotency_header.strip() if idempotency_header else None
    if header_key and body.idempotency_key and header_key != body.idempotency_key:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Idempotency-Key header and body.idempotency_key disagree",
        )
    key = body.idempotency_key or header_key or None
    fingerprint = body.fingerprint()

    if key is None:
        job = Job(
            name=body.name,
            payload=body.payload,
            priority=body.priority,
            run_at=body.run_at or datetime.now(UTC),
            status=JobStatus.pending.value,
            attempts=0,
            max_attempts=body.max_attempts or settings.default_max_attempts,
            idempotency_key=None,
            request_hash=fingerprint,
        )
        session.add(job)
        session.commit()
        session.refresh(job)
        return JobRead.model_validate(job)

    for attempt in range(3):
        existing = _fetch_by_idempotency_key(session, key)
        if existing is not None:
            if existing.request_hash is not None and existing.request_hash != fingerprint:
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail="idempotency key was used with a different request body",
                )
            response.status_code = status.HTTP_200_OK
            response.headers["Idempotent-Replayed"] = "true"
            return JobRead.model_validate(existing)

        job = Job(
            name=body.name,
            payload=body.payload,
            priority=body.priority,
            run_at=body.run_at or datetime.now(UTC),
            status=JobStatus.pending.value,
            attempts=0,
            max_attempts=body.max_attempts or settings.default_max_attempts,
            idempotency_key=key,
            request_hash=fingerprint,
        )
        session.add(job)
        try:
            session.commit()
        except IntegrityError:
            session.rollback()
            if attempt == 2:
                existing = _fetch_by_idempotency_key(session, key)
                if existing is not None:
                    if existing.request_hash is not None and existing.request_hash != fingerprint:
                        raise HTTPException(
                            status_code=status.HTTP_409_CONFLICT,
                            detail="idempotency key was used with a different request body",
                        ) from None
                    response.status_code = status.HTTP_200_OK
                    response.headers["Idempotent-Replayed"] = "true"
                    return JobRead.model_validate(existing)
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail="idempotency key is already in use",
                ) from None
            time.sleep(0.02)
            continue
        session.refresh(job)
        return JobRead.model_validate(job)

    raise HTTPException(
        status_code=status.HTTP_409_CONFLICT,
        detail="idempotency key is already in use",
    )


@router.get("/jobs", response_model=JobList)
def list_jobs(
    session: SessionDep,
    job_status: Annotated[JobStatus | None, Query(alias="status")] = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> JobList:
    filters = []
    if job_status is not None:
        filters.append(Job.status == job_status.value)
    count_stmt = select(func.count()).select_from(Job).where(*filters)
    total = int(session.execute(count_stmt).scalar_one())
    stmt = (
        select(Job)
        .where(*filters)
        .order_by(Job.created_at.desc(), Job.id.desc())
        .limit(limit)
        .offset(offset)
    )
    jobs = session.execute(stmt).scalars().all()
    return JobList(
        items=[JobRead.model_validate(job) for job in jobs],
        total=total,
        limit=limit,
        offset=offset,
    )


@router.get("/jobs/{job_id}", response_model=JobRead)
def get_job(job_id: uuid.UUID, session: SessionDep) -> JobRead:
    job = session.get(Job, job_id)
    if job is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="job not found")
    return JobRead.model_validate(job)


@router.get(
    "/jobs/{job_id}/attempts",
    response_model=list[JobAttemptRead],
    dependencies=[Depends(require_operator_key)],
)
def list_job_attempts(job_id: uuid.UUID, session: SessionDep) -> list[JobAttemptRead]:
    """Return the durable per-attempt history for one job."""
    if session.get(Job, job_id) is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="job not found")
    rows = (
        session.execute(
            select(JobAttempt)
            .where(JobAttempt.job_id == job_id)
            .order_by(JobAttempt.attempt_number)
        )
        .scalars()
        .all()
    )
    return [JobAttemptRead.model_validate(row) for row in rows]


@router.post(
    "/jobs/{job_id}/retry",
    response_model=JobRead,
    status_code=status.HTTP_202_ACCEPTED,
    dependencies=[Depends(require_operator_key)],
)
def retry_failed_job(
    job_id: uuid.UUID,
    session: SessionDep,
    body: RetryRequest | None = None,
    operator: Annotated[str | None, Header(alias="X-Operator")] = None,
) -> JobRead:
    """Manually re-queue a dead-lettered job and record an audit action."""
    stmt = select(Job).where(Job.id == job_id).with_for_update()
    job = session.execute(stmt).scalar_one_or_none()
    if job is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="job not found")
    if job.status != JobStatus.failed.value:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"only failed jobs can be retried (current status: {job.status})",
        )
    operator_name = (operator or "").strip() or "anonymous"
    reason = body.reason if body is not None else None
    job.status = JobStatus.pending.value
    job.manual_retries += 1
    job.run_at = datetime.now(UTC)
    job.last_error = None
    job.result = None
    job.locked_by = None
    job.lock_token = None
    job.locked_at = None
    job.lease_expires_at = None
    job.finished_at = None
    job.updated_at = datetime.now(UTC)
    session.add(
        OperatorAction(
            job_id=job_id,
            action="manual_retry",
            reason=reason,
            operator=operator_name,
        )
    )
    session.commit()
    session.refresh(job)
    return JobRead.model_validate(job)


@router.get("/job-types")
def list_job_types() -> dict[str, list[str]]:
    return {"job_types": sorted(HANDLERS)}


@router.get("/stats", response_model=StatsResponse)
def get_stats(session: SessionDep) -> StatsResponse:
    """Operator dashboard data from one repeatable-read snapshot."""
    session.connection(execution_options={"isolation_level": "REPEATABLE READ"})
    settings = get_settings()
    now = datetime.now(UTC)

    count_rows = session.execute(select(Job.status, func.count()).group_by(Job.status)).all()
    counts = {"pending": 0, "running": 0, "succeeded": 0, "failed": 0}
    for row in count_rows:
        key = str(row[0])
        if key in counts:
            counts[key] = int(row[1])

    ready = int(
        session.execute(
            select(func.count()).where(
                Job.status == JobStatus.pending.value,
                Job.run_at <= func.now(),
            )
        ).scalar_one()
    )
    delayed = int(
        session.execute(
            select(func.count()).where(
                Job.status == JobStatus.pending.value,
                Job.run_at > func.now(),
            )
        ).scalar_one()
    )
    oldest_ready = session.execute(
        select(func.min(Job.run_at)).where(
            Job.status == JobStatus.pending.value,
            Job.run_at <= func.now(),
        )
    ).scalar_one_or_none()
    oldest_age = (
        (now - oldest_ready).total_seconds() if isinstance(oldest_ready, datetime) else None
    )

    expired_leases = int(
        session.execute(
            select(func.count()).where(
                Job.status == JobStatus.running.value,
                Job.lease_expires_at.is_not(None),
                Job.lease_expires_at < func.now(),
            )
        ).scalar_one()
    )

    alive_cutoff = now - timedelta(seconds=settings.worker_alive_window_seconds)
    workers_alive = int(
        session.execute(
            select(func.count()).where(
                Worker.stopped_at.is_(None),
                Worker.last_seen >= alive_cutoff,
            )
        ).scalar_one()
    )
    workers_total = int(session.execute(select(func.count()).select_from(Worker)).scalar_one())
    worker_rows = (
        session.execute(select(Worker).order_by(Worker.last_seen.desc()).limit(20)).scalars().all()
    )
    worker_items = [
        WorkerRead(
            id=worker.id,
            hostname=worker.hostname,
            pid=worker.pid,
            concurrency=worker.concurrency,
            started_at=worker.started_at,
            last_seen=worker.last_seen,
            stopped_at=worker.stopped_at,
            alive=worker.stopped_at is None and worker.last_seen >= alive_cutoff,
        )
        for worker in worker_rows
    ]

    since = func.now() - func.make_interval(
        0, 0, 0, 0, 0, settings.stats_throughput_window_minutes, 0
    )
    succeeded_recent = int(
        session.execute(
            select(func.count()).where(
                Job.status == JobStatus.succeeded.value,
                Job.finished_at.is_not(None),
                Job.finished_at >= since,
            )
        ).scalar_one()
    )
    failed_recent = int(
        session.execute(
            select(func.count()).where(
                Job.status == JobStatus.failed.value,
                Job.finished_at.is_not(None),
                Job.finished_at >= since,
            )
        ).scalar_one()
    )

    alerts: list[str] = []
    if expired_leases > 0:
        alerts.append(f"{expired_leases} running job(s) have an expired lease")
    if counts["pending"] > 0 and workers_alive == 0:
        alerts.append(f"{counts['pending']} pending job(s) but no live workers")
    if oldest_age is not None and oldest_age > settings.stats_backlog_alert_seconds:
        alerts.append(f"oldest ready job has waited {oldest_age:.0f}s")

    return StatsResponse(
        generated_at=now,
        ok=not alerts,
        alerts=alerts,
        counts=StatusCounts(**counts),
        backlog=BacklogStats(
            ready=ready,
            delayed=delayed,
            oldest_ready_age_seconds=oldest_age,
        ),
        leases=LeaseStats(running_expired=expired_leases),
        workers=WorkerStats(
            alive=workers_alive,
            total=workers_total,
            heartbeat_window_seconds=settings.worker_alive_window_seconds,
            items=worker_items,
        ),
        throughput=ThroughputStats(
            window_minutes=settings.stats_throughput_window_minutes,
            succeeded=succeeded_recent,
            failed=failed_recent,
        ),
    )


@router.get("/healthz")
def healthz(session: SessionDep) -> dict[str, str]:
    try:
        session.execute(text("SELECT 1"))
    except SQLAlchemyError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="database unavailable",
        ) from exc
    return {"status": "ok"}


@router.post(
    "/maintenance/reap",
    status_code=status.HTTP_200_OK,
    dependencies=[Depends(require_operator_key)],
)
def force_reap(session: SessionDep) -> dict[str, int]:
    """Run the lease reaper now (workers do this automatically)."""
    result = reap_expired_leases(session)
    return {"requeued": result.requeued, "dead_lettered": result.dead_lettered}


def describe_retry(attempt: int, job_id: uuid.UUID) -> float:
    """Exposed for tests/tools; not part of the HTTP contract."""
    settings = get_settings()
    return retry_delay_seconds(
        attempt, settings.retry_base_seconds, settings.retry_max_seconds, str(job_id)
    )
