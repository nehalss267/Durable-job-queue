from __future__ import annotations

import os
import socket
import subprocess
import sys
import tempfile
import time
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING, Any, TypeVar

import httpx

if TYPE_CHECKING:
    from sqlalchemy.orm import Session

    from app.models import Job

T = TypeVar("T")


def repo_root() -> Path:
    return Path(__file__).resolve().parents[1]


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def wait_for(
    predicate: Callable[[], T | None],
    *,
    timeout: float,
    interval: float = 0.05,
    description: str = "condition",
) -> T:
    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            value = predicate()
        except Exception as exc:
            last_error = exc
            value = None
        if value is not None:
            return value
        time.sleep(interval)
    details = f" (last error: {last_error!r})" if last_error is not None else ""
    raise AssertionError(f"timed out after {timeout}s waiting for {description}{details}")


def session() -> Session:
    from app.db import get_session_factory

    return get_session_factory()()


def fetch_job(job_id: uuid.UUID) -> Job | None:
    from app.models import Job

    with session() as db:
        return db.get(Job, job_id)


def job_status(job_id: uuid.UUID) -> str | None:
    job = fetch_job(job_id)
    return job.status if job is not None else None


def worker_registered(worker_id: str) -> bool:
    from sqlalchemy import text

    with session() as db:
        row = db.execute(
            text("SELECT stopped_at FROM workers WHERE id = :id"), {"id": worker_id}
        ).first()
    return row is not None and row[0] is None


def configure_partner(
    url: str,
    *,
    failure_rate: float,
    min_latency_ms: int = 0,
    max_latency_ms: int = 0,
) -> None:
    from mock_partner_api import app as partner_module

    partner_module.P_RATE_LIMIT = 0.0
    partner_module.P_ERROR_BEFORE = failure_rate
    partner_module.P_ERROR_AFTER = 0.0
    partner_module.P_HANG_AFTER = 0.0
    partner_module.P_SLOW = 1.0 if max(min_latency_ms, max_latency_ms) >= 300 else 0.0


def reset_partner(url: str) -> None:
    configure_partner(url, failure_rate=0.0)
    httpx.post(f"{url}/admin/reset", timeout=5).raise_for_status()


def received_for(url: str, key: str) -> dict[str, Any] | None:
    response = httpx.get(f"{url}/audit/jobs/{key}", timeout=5)
    if response.status_code == 404:
        return None
    response.raise_for_status()
    payload = response.json()
    assert isinstance(payload, dict)
    effects = int(payload["effects"])
    return {
        "job_id": str(payload["job_id"]),
        "idempotency_key": key,
        "effects": effects,
        "calls": effects,
        "accepted": effects,
    }


def received_all(url: str) -> dict[str, Any]:
    response = httpx.get(f"{url}/audit", timeout=10)
    response.raise_for_status()
    payload = response.json()
    assert isinstance(payload, dict)
    return {
        "requests": int(payload["requests"]),
        "outcomes": payload["outcomes"],
        "unique_keys": int(payload["distinct_jobs"]),
        "total_calls": int(payload["total_effects"]),
        "deduplicated_by_key": int(payload["deduplicated_by_key"]),
    }


class WorkerProcess:
    """Worker subprocess that the test can kill."""

    def __init__(
        self,
        *,
        partner_url: str,
        concurrency: int = 2,
        env: dict[str, str] | None = None,
    ) -> None:
        self.worker_id = f"test-{uuid.uuid4().hex[:10]}"
        self.log_path = Path(tempfile.gettempdir()) / f"{self.worker_id}.log"
        self._log_handle = self.log_path.open("wb")
        child_env = {**os.environ}
        child_env.update(
            {
                "WORKER_ID": self.worker_id,
                "WORKER_CONCURRENCY": str(concurrency),
                "PARTNER_API_URL": partner_url,
            }
        )
        if env:
            child_env.update(env)
        self.process = subprocess.Popen(
            [sys.executable, "-m", "app.worker"],
            cwd=repo_root(),
            env=child_env,
            stdout=self._log_handle,
            stderr=subprocess.STDOUT,
        )

    def wait_ready(self, timeout: float = 20.0) -> None:
        wait_for(
            lambda: worker_registered(self.worker_id) or None,
            timeout=timeout,
            description=f"worker {self.worker_id} registration",
        )

    def kill(self) -> None:
        if self.process.poll() is None:
            self.process.kill()
        try:
            self.process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.process.kill()
        self._close_log()

    def stop_gracefully(self, timeout: float = 20.0) -> int:
        if self.process.poll() is None:
            self.process.terminate()
        code = self.process.wait(timeout=timeout)
        self._close_log()
        return int(code)

    def _close_log(self) -> None:
        if not self._log_handle.closed:
            self._log_handle.close()

    def tail_log(self, max_chars: int = 6000) -> str:
        try:
            content = self.log_path.read_text(errors="replace")
        except OSError:
            return ""
        return content[-max_chars:]

    def __enter__(self) -> WorkerProcess:
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self.kill()
