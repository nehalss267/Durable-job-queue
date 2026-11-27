from __future__ import annotations

import os
import random
import time
from typing import TYPE_CHECKING

import pytest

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

pytestmark = [
    pytest.mark.slow,
    pytest.mark.skipif(
        os.environ.get("RUN_SLOW_TESTS") != "1",
        reason="set RUN_SLOW_TESTS=1 to run chaos tests",
    ),
]


def submit_partner_jobs(
    client: TestClient,
    count: int,
    *,
    max_attempts: int,
    prefix: str,
) -> list[str]:
    job_ids: list[str] = []
    for index in range(count):
        response = client.post(
            "/jobs",
            json={
                "name": "partner_call",
                "payload": {"account": f"{prefix}-{index}", "amount": 1},
                "max_attempts": max_attempts,
            },
        )
        assert response.status_code == 201, response.text
        job_ids.append(response.json()["id"])
    return job_ids


def all_statuses(job_ids: list[str]) -> list[str]:
    statuses: list[str] = []
    for job_id in job_ids:
        import uuid

        job = fetch_job(uuid.UUID(job_id))
        statuses.append(job.status if job is not None else "missing")
    return statuses


def wait_all_succeeded(job_ids: list[str], *, timeout: float) -> None:
    def check() -> bool | None:
        statuses = all_statuses(job_ids)
        if all(status == "succeeded" for status in statuses):
            return True
        if any(status in ("failed", "missing") for status in statuses):
            raise AssertionError(f"jobs left the expected path: {statuses[:10]}")
        return None

    wait_for(check, timeout=timeout, interval=0.2, description="all jobs succeeded")


def assert_partner_received_every_job(partner: str, job_ids: list[str]) -> dict[str, int]:
    received = received_all(partner)
    unique_keys = int(received["unique_keys"])
    total_calls = int(received["total_calls"])
    assert unique_keys >= len(job_ids), received
    assert total_calls >= len(job_ids), received
    for job_id in job_ids:
        record = received_for(partner, job_id)
        assert record is not None, f"partner never received job {job_id}"
        assert int(record["accepted"]) >= 1, record
    duplicates = total_calls - len(job_ids)
    assert duplicates >= 0
    return {"unique_keys": unique_keys, "total_calls": total_calls, "duplicates": duplicates}


def test_chaos_random_kills_never_lose_jobs(client: TestClient, partner: str) -> None:
    job_count = int(os.environ.get("CHAOS_JOBS", "60"))
    kill_seconds = float(os.environ.get("CHAOS_KILL_SECONDS", "6"))
    configure_partner(
        partner,
        failure_rate=0.35,
        min_latency_ms=20,
        max_latency_ms=120,
    )
    job_ids = submit_partner_jobs(
        client,
        job_count,
        max_attempts=80,
        prefix="chaos",
    )

    workers: list[WorkerProcess] = []
    try:
        for _ in range(3):
            worker = WorkerProcess(partner_url=partner, concurrency=2)
            worker.wait_ready()
            workers.append(worker)

        deadline = time.monotonic() + kill_seconds
        while time.monotonic() < deadline:
            time.sleep(random.uniform(0.15, 0.35))
            victim = random.choice(workers)
            victim.kill()
            workers.remove(victim)
            replacement = WorkerProcess(partner_url=partner, concurrency=2)
            replacement.wait_ready()
            workers.append(replacement)

        wait_all_succeeded(job_ids, timeout=240)
    finally:
        for worker in workers:
            worker.kill()

    counts = assert_partner_received_every_job(partner, job_ids)
    print(
        f"chaos: jobs={job_count} unique_keys={counts['unique_keys']} "
        f"partner_calls={counts['total_calls']} duplicate_calls={counts['duplicates']}"
    )

    stats = client.get("/stats").json()
    assert stats["counts"]["succeeded"] == job_count
    assert stats["counts"]["failed"] == 0
    assert stats["counts"]["running"] == 0
    assert stats["counts"]["pending"] == 0
    assert stats["leases"]["running_expired"] == 0
