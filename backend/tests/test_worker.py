from __future__ import annotations

import sys
import time
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from typing import TYPE_CHECKING

import pytest

from app.handlers.registry import TransientJobError, parse_retry_after
from tests.support import (
    WorkerProcess,
    configure_partner,
    fetch_job,
    received_all,
    received_for,
    wait_for,
)

if TYPE_CHECKING:
    from fastapi.testclient import TestClient


def submit(
    client: TestClient,
    name: str,
    *,
    payload: dict[str, object] | None = None,
    max_attempts: int = 5,
) -> str:
    response = client.post(
        "/jobs",
        json={
            "name": name,
            "payload": payload or {},
            "max_attempts": max_attempts,
        },
    )
    assert response.status_code == 201, response.text
    job_id = response.json()["id"]
    assert isinstance(job_id, str)
    return job_id


def status_of(job_id: str) -> str | None:
    import uuid

    job = fetch_job(uuid.UUID(job_id))
    return job.status if job is not None else None


def attempts_of(job_id: str) -> int:
    import uuid

    job = fetch_job(uuid.UUID(job_id))
    return job.attempts if job is not None else 0


def wait_terminal(job_ids: list[str], *, timeout: float = 45.0) -> list[str]:
    def check() -> list[str] | None:
        statuses = [status_of(job_id) for job_id in job_ids]
        if all(status in ("succeeded", "failed") for status in statuses):
            return [status for status in statuses if status is not None]
        return None

    return wait_for(check, timeout=timeout, description="jobs to become terminal")


def test_worker_processes_jobs_and_partner_calls(client: TestClient, partner: str) -> None:
    noop_ids = [submit(client, "noop") for _ in range(5)]
    partner_ids = [
        submit(client, "partner_call", payload={"account": f"acct-{index}", "amount": 10})
        for index in range(3)
    ]
    worker = WorkerProcess(partner_url=partner, concurrency=2)
    try:
        worker.wait_ready()
        statuses = wait_terminal(noop_ids + partner_ids)
        assert statuses == ["succeeded"] * 8, worker.tail_log()
    finally:
        worker.kill()

    received = received_all(partner)
    assert received["unique_keys"] == 3, received
    for job_id in partner_ids:
        record = received_for(partner, job_id)
        assert record is not None
        assert record["calls"] >= 1
        assert record["accepted"] >= 1

    stats = client.get("/stats").json()
    assert stats["counts"]["succeeded"] == 8
    assert stats["counts"]["failed"] == 0
    assert stats["throughput"]["succeeded"] == 8


def test_transient_failures_retry_until_success(client: TestClient, partner: str) -> None:
    configure_partner(partner, failure_rate=1.0)
    job_id = submit(
        client,
        "partner_call",
        payload={"account": "acct-retry"},
        max_attempts=50,
    )
    worker = WorkerProcess(partner_url=partner, concurrency=1)
    try:
        worker.wait_ready()
        wait_for(
            lambda: (attempts_of(job_id) >= 2) or None,
            timeout=30,
            description="job to fail at least twice",
        )
        configure_partner(partner, failure_rate=0.0)
        statuses = wait_terminal([job_id], timeout=45)
        assert statuses == ["succeeded"], worker.tail_log()
    finally:
        worker.kill()

    record = received_for(partner, job_id)
    assert record is not None
    assert attempts_of(job_id) >= 2
    assert record["effects"] == 1


def test_dead_letter_is_kept_and_can_be_retried(client: TestClient, partner: str) -> None:
    configure_partner(partner, failure_rate=1.0)
    job_id = submit(
        client,
        "partner_call",
        payload={"account": "acct-dead"},
        max_attempts=2,
    )
    worker = WorkerProcess(partner_url=partner, concurrency=1)
    try:
        worker.wait_ready()
        statuses = wait_terminal([job_id], timeout=45)
        assert statuses == ["failed"], worker.tail_log()
    finally:
        worker.kill()

    failed = client.get(f"/jobs/{job_id}").json()
    assert failed["status"] == "failed"
    assert failed["attempts"] == 2
    assert "partner API returned 500" in (failed["last_error"] or "")
    assert failed["finished_at"] is not None

    configure_partner(partner, failure_rate=0.0)
    retry = client.post(f"/jobs/{job_id}/retry")
    assert retry.status_code == 202, retry.text
    assert retry.json()["status"] == "pending"
    assert retry.json()["attempts"] == 2

    worker2 = WorkerProcess(partner_url=partner, concurrency=1)
    try:
        worker2.wait_ready()
        statuses = wait_terminal([job_id], timeout=45)
        assert statuses == ["succeeded"], worker2.tail_log()
    finally:
        worker2.kill()

    record = received_for(partner, job_id)
    assert record is not None
    assert attempts_of(job_id) >= 3
    assert record["effects"] == 1


def test_killing_a_worker_mid_job_loses_nothing(client: TestClient, partner: str) -> None:
    configure_partner(partner, failure_rate=0.0, min_latency_ms=300, max_latency_ms=300)
    job_ids = [
        submit(
            client,
            "partner_call",
            payload={"account": f"chaos-{index}"},
            max_attempts=20,
        )
        for index in range(12)
    ]
    first = WorkerProcess(partner_url=partner, concurrency=2)
    workers = [first]
    try:
        first.wait_ready()
        wait_for(
            lambda: any(status_of(job_id) == "running" for job_id in job_ids) or None,
            timeout=30,
            description="a job to start running",
        )
        first.kill()

        for _ in range(3):
            replacement = WorkerProcess(partner_url=partner, concurrency=2)
            replacement.wait_ready()
            workers.append(replacement)

        statuses = wait_terminal(job_ids, timeout=120)
        assert statuses == ["succeeded"] * len(job_ids), first.tail_log()
    finally:
        for worker in workers:
            worker.kill()

    for job_id in job_ids:
        record = received_for(partner, job_id)
        assert record is not None, f"partner never received {job_id}"
        assert record["calls"] >= 1


@pytest.mark.skipif(sys.platform == "win32", reason="graceful SIGTERM is not available on Windows")
def test_graceful_shutdown_drains_in_flight_jobs(client: TestClient, partner: str) -> None:
    job_id = submit(client, "sleep", payload={"seconds": 0.5})
    worker = WorkerProcess(partner_url=partner, concurrency=1)
    workers = [worker]
    try:
        worker.wait_ready()
        wait_for(
            lambda: status_of(job_id) == "running" or None,
            timeout=20,
            description="job to start",
        )
        started = time.monotonic()
        exit_code = worker.stop_gracefully(timeout=20)
        elapsed = time.monotonic() - started
        assert exit_code == 0, worker.tail_log()
        assert elapsed < 10
    finally:
        for item in workers:
            item.kill()

    assert status_of(job_id) == "succeeded"


def test_parse_retry_after_seconds_and_http_date() -> None:
    assert parse_retry_after("7") == 7.0
    assert parse_retry_after("-3") == 0.0
    assert parse_retry_after("not-a-date") is None
    now = datetime.now(UTC)
    header = format_datetime(now + timedelta(seconds=12))
    parsed = parse_retry_after(header, now=now)
    assert parsed is not None
    assert 11.0 <= parsed <= 12.0


def test_transient_error_carries_retry_after() -> None:
    error = TransientJobError("slow down", retry_after_seconds=4.0)
    assert str(error) == "slow down"
    assert error.retry_after_seconds == 4.0
