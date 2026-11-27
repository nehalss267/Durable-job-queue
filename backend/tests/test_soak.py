from __future__ import annotations

import os
import random
import time
from typing import TYPE_CHECKING

import pytest

from tests.support import WorkerProcess, configure_partner
from tests.test_chaos import (
    all_statuses,
    assert_partner_received_every_job,
    submit_partner_jobs,
    wait_all_succeeded,
)

if TYPE_CHECKING:
    from fastapi.testclient import TestClient

pytestmark = [
    pytest.mark.slow,
    pytest.mark.skipif(
        os.environ.get("RUN_SLOW_TESTS") != "1",
        reason="set RUN_SLOW_TESTS=1 to run soak tests",
    ),
]


def test_soak_many_jobs_with_random_kills(client: TestClient, partner: str) -> None:
    job_count = int(os.environ.get("SOAK_JOBS", "1000"))
    worker_count = int(os.environ.get("SOAK_WORKERS", "4"))
    kill_seconds = float(os.environ.get("SOAK_KILL_SECONDS", "10"))
    configure_partner(
        partner,
        failure_rate=0.20,
        min_latency_ms=5,
        max_latency_ms=30,
    )
    job_ids = submit_partner_jobs(
        client,
        job_count,
        max_attempts=100,
        prefix="soak",
    )

    started = time.monotonic()
    workers: list[WorkerProcess] = []
    try:
        for _ in range(worker_count):
            worker = WorkerProcess(partner_url=partner, concurrency=4)
            worker.wait_ready()
            workers.append(worker)

        deadline = time.monotonic() + kill_seconds
        while time.monotonic() < deadline:
            time.sleep(random.uniform(0.10, 0.30))
            victim = random.choice(workers)
            victim.kill()
            workers.remove(victim)
            replacement = WorkerProcess(partner_url=partner, concurrency=4)
            replacement.wait_ready()
            workers.append(replacement)

        wait_all_succeeded(job_ids, timeout=300)
    finally:
        for worker in workers:
            worker.kill()

    elapsed = time.monotonic() - started
    counts = assert_partner_received_every_job(partner, job_ids)
    statuses = all_statuses(job_ids)
    assert statuses == ["succeeded"] * job_count

    stats = client.get("/stats").json()
    assert stats["counts"]["succeeded"] == job_count
    assert stats["counts"]["failed"] == 0
    print(
        f"soak: jobs={job_count} workers={worker_count} elapsed={elapsed:.1f}s "
        f"throughput={job_count / elapsed:.1f} jobs/s "
        f"partner_calls={counts['total_calls']} duplicate_calls={counts['duplicates']}"
    )
