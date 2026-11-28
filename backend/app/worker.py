from __future__ import annotations

import json
import logging
import os
import signal
import socket
import threading
import time
import uuid
from concurrent.futures import Future, ThreadPoolExecutor, wait
from dataclasses import dataclass
from types import FrameType
from typing import Any

import httpx
from sqlalchemy.exc import SQLAlchemyError

from app.config import Settings, get_settings
from app.db import get_session_factory
from app.handlers import HandlerContext, PermanentJobError, TransientJobError, get_handler
from app.logging import configure_logging
from app.models import Job
from app.queue import (
    claim_one,
    complete_job,
    fail_job,
    heartbeat_job,
    heartbeat_worker,
    mark_worker_stopped,
    reap_expired_leases,
    register_worker,
)


@dataclass
class InFlight:
    job_id: uuid.UUID
    job_name: str
    attempts: int
    max_attempts: int
    lock_token: uuid.UUID
    started_at: float
    timed_out: bool = False


class WorkerRuntime:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.worker_id = settings.worker_id or (
            f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"
        )
        self.stop_event = threading.Event()
        self.inflight: dict[uuid.UUID, InFlight] = {}
        self.inflight_lock = threading.Lock()
        self.futures: dict[Future[None], InFlight] = {}
        self.executor = ThreadPoolExecutor(
            max_workers=settings.worker_concurrency,
            thread_name_prefix=f"worker-{self.worker_id}",
        )
        self.log = logging.LoggerAdapter(
            logging.getLogger("app.worker"), {"worker_id": self.worker_id}
        )

    def run(self) -> None:
        configure_logging(self.settings.log_level)
        self._register()
        heartbeat = threading.Thread(
            target=self._heartbeat_loop,
            name=f"heartbeat-{self.worker_id}",
            daemon=True,
        )
        heartbeat.start()
        self._install_signal_handlers()
        self.log.info(
            "worker started",
            extra={"concurrency": self.settings.worker_concurrency},
        )
        last_reap = 0.0
        try:
            while not self.stop_event.is_set():
                self._drain_futures()
                now = time.monotonic()
                if now - last_reap >= self.settings.worker_reap_interval_seconds:
                    self._reap()
                    last_reap = now
                self._fill_slots()
                self.stop_event.wait(self.settings.worker_poll_interval_seconds)
        finally:
            self._shutdown(heartbeat)

    def _register(self) -> None:
        with get_session_factory()() as session:
            register_worker(
                session,
                worker_id=self.worker_id,
                hostname=socket.gethostname(),
                pid=os.getpid(),
                concurrency=self.settings.worker_concurrency,
            )

    def _install_signal_handlers(self) -> None:
        def handle(signum: int, frame: FrameType | None) -> None:
            if self.stop_event.is_set():
                self.log.warning("second signal received, exiting immediately")
                os._exit(1)
            self.log.info("shutdown requested, draining in-flight jobs", extra={"signal": signum})
            self.stop_event.set()

        signal.signal(signal.SIGINT, handle)
        signal.signal(signal.SIGTERM, handle)

    def _reap(self) -> None:
        try:
            with get_session_factory()() as session:
                result = reap_expired_leases(session)
            if result.requeued or result.dead_lettered:
                self.log.warning(
                    "recovered expired leases",
                    extra={
                        "requeued": result.requeued,
                        "dead_lettered": result.dead_lettered,
                    },
                )
        except SQLAlchemyError:
            self.log.exception("lease reaper failed")

    def _fill_slots(self) -> None:
        while not self.stop_event.is_set() and len(self.futures) < self.settings.worker_concurrency:
            try:
                with get_session_factory()() as session:
                    job = claim_one(
                        session,
                        self.worker_id,
                        self.settings.worker_lease_seconds,
                    )
            except SQLAlchemyError:
                self.log.exception("claim failed")
                return
            if job is None:
                return
            if job.lock_token is None:
                self.log.error("claimed job without lock token", extra={"job_id": str(job.id)})
                return
            discovered = self._job_to_inflight(job, job.lock_token)
            with self.inflight_lock:
                self.inflight[job.id] = discovered
            future = self.executor.submit(self._execute, job, discovered)
            self.futures[future] = discovered
            self.log.info(
                "job claimed",
                extra={
                    "job_id": str(job.id),
                    "job_name": job.name,
                    "attempt": job.attempts,
                    "priority": job.priority,
                },
            )

    @staticmethod
    def _job_to_inflight(job: Job, lock_token: uuid.UUID) -> InFlight:
        return InFlight(
            job_id=job.id,
            job_name=job.name,
            attempts=job.attempts,
            max_attempts=job.max_attempts,
            lock_token=lock_token,
            started_at=time.monotonic(),
        )

    def _drain_futures(self) -> None:
        for future in [f for f in self.futures if f.done()]:
            self.futures.pop(future, None)
            try:
                future.result()
            except Exception:
                self.log.exception("job thread crashed")

    def _execute(self, job: Job, inflight: InFlight) -> None:
        handler = get_handler(job.name)
        try:
            if handler is None:
                raise PermanentJobError(f"unknown job type {job.name!r}")
            with httpx.Client(
                timeout=self.settings.partner_timeout_seconds,
                follow_redirects=False,
            ) as http:
                result = handler(
                    job,
                    HandlerContext(settings=self.settings, http=http),
                )
            encoded = json.dumps(
                result, sort_keys=True, separators=(",", ":"), ensure_ascii=False
            ).encode()
            if len(encoded) > self.settings.max_result_bytes:
                raise PermanentJobError("handler result exceeds the configured size limit")
            self._complete(inflight, result)
        except PermanentJobError as exc:
            self._fail(inflight, f"permanent: {exc}", permanent=True)
        except TransientJobError as exc:
            self._fail(
                inflight,
                f"transient: {exc}",
                permanent=False,
                retry_after_seconds=exc.retry_after_seconds,
            )
        except Exception as exc:
            self.log.exception(
                "job failed",
                extra={
                    "job_id": str(inflight.job_id),
                    "job_name": inflight.job_name,
                    "attempt": inflight.attempts,
                },
            )
            self._fail(inflight, f"{type(exc).__name__}: {exc}", permanent=False)
        finally:
            with self.inflight_lock:
                self.inflight.pop(inflight.job_id, None)

    def _complete(self, inflight: InFlight, result: dict[str, Any]) -> None:
        try:
            with get_session_factory()() as session:
                ok = complete_job(session, inflight.job_id, inflight.lock_token, result)
        except SQLAlchemyError:
            self.log.exception(
                "could not record success; lease will expire and job will retry",
                extra={"job_id": str(inflight.job_id)},
            )
            return
        if ok:
            self.log.info(
                "job succeeded",
                extra={
                    "job_id": str(inflight.job_id),
                    "job_name": inflight.job_name,
                    "attempt": inflight.attempts,
                    "outcome": "succeeded",
                },
            )
        else:
            self.log.warning(
                "completed after lease was lost; result ignored (at-least-once)",
                extra={"job_id": str(inflight.job_id), "job_name": inflight.job_name},
            )

    def _fail(
        self,
        inflight: InFlight,
        error: str,
        *,
        permanent: bool,
        retry_after_seconds: float | None = None,
    ) -> None:
        try:
            with get_session_factory()() as session:
                result = fail_job(
                    session,
                    job_id=inflight.job_id,
                    attempts=inflight.attempts,
                    max_attempts=inflight.max_attempts,
                    lock_token=inflight.lock_token,
                    error=error,
                    permanent=permanent,
                    base_seconds=self.settings.retry_base_seconds,
                    max_seconds=self.settings.retry_max_seconds,
                    retry_after_seconds=retry_after_seconds,
                )
        except SQLAlchemyError:
            self.log.exception(
                "could not record failure; lease will expire and job will retry",
                extra={"job_id": str(inflight.job_id)},
            )
            return
        level = logging.WARNING if result.outcome == "pending" else logging.ERROR
        self.log.log(
            level,
            "job attempt failed",
            extra={
                "job_id": str(inflight.job_id),
                "job_name": inflight.job_name,
                "attempt": inflight.attempts,
                "outcome": result.outcome,
                "error": error[:500],
            },
        )

    def _heartbeat_loop(self) -> None:
        interval = self.settings.worker_heartbeat_interval_seconds
        while not self.stop_event.wait(interval):
            self._heartbeat_once()

    def _heartbeat_once(self) -> None:
        now = time.monotonic()
        with self.inflight_lock:
            snapshot = list(self.inflight.values())
        try:
            with get_session_factory()() as session:
                for inflight in snapshot:
                    runtime = now - inflight.started_at
                    if runtime > self.settings.worker_timeout_seconds:
                        if not inflight.timed_out:
                            inflight.timed_out = True
                            self.log.error(
                                "job exceeded attempt timeout; releasing lease",
                                extra={
                                    "job_id": str(inflight.job_id),
                                    "job_name": inflight.job_name,
                                    "runtime_seconds": runtime,
                                },
                            )
                            fail_job(
                                session,
                                job_id=inflight.job_id,
                                attempts=inflight.attempts,
                                max_attempts=inflight.max_attempts,
                                lock_token=inflight.lock_token,
                                error=(
                                    f"handler exceeded {self.settings.worker_timeout_seconds}s "
                                    "attempt timeout"
                                ),
                                permanent=False,
                                base_seconds=self.settings.retry_base_seconds,
                                max_seconds=self.settings.retry_max_seconds,
                            )
                        continue
                    heartbeat_job(
                        session,
                        inflight.job_id,
                        inflight.lock_token,
                        self.settings.worker_lease_seconds,
                    )
                heartbeat_worker(session, self.worker_id)
        except SQLAlchemyError:
            self.log.exception("worker heartbeat failed")

    def _shutdown(self, heartbeat: threading.Thread) -> None:
        self.stop_event.set()
        futures = list(self.futures)
        if futures:
            self.log.info("waiting for in-flight jobs", extra={"count": len(futures)})
        done, pending = wait(futures, timeout=self.settings.worker_shutdown_grace_seconds)
        for future in done:
            try:
                future.result()
            except Exception:
                self.log.exception("job thread crashed during shutdown")
        self.executor.shutdown(wait=False)
        if pending:
            self.log.error(
                "jobs still running after grace period; exiting hard so leases expire",
                extra={"count": len(pending)},
            )
            os._exit(1)
        heartbeat.join(timeout=2)
        try:
            with get_session_factory()() as session:
                mark_worker_stopped(session, self.worker_id)
        except SQLAlchemyError:
            self.log.exception("could not mark worker stopped")
        self.log.info("worker stopped")


def main() -> None:
    WorkerRuntime(get_settings()).run()


if __name__ == "__main__":
    main()
