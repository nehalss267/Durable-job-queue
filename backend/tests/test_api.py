from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select, update

from app.config import Settings
from app.db import get_session_factory
from app.models import Job, JobStatus, OperatorAction
from app.queue import claim_one, complete_job, fail_job


def test_submit_and_fetch_job(client: TestClient) -> None:
    response = client.post(
        "/jobs",
        json={"name": "noop", "payload": {"hello": "world"}},
    )
    assert response.status_code == 201, response.text
    body = response.json()
    assert body["status"] == "pending"
    assert body["attempts"] == 0
    assert body["max_attempts"] == 5
    assert body["priority"] == 2
    assert body["payload"] == {"hello": "world"}
    assert body["result"] is None
    assert body["last_error"] is None
    assert uuid.UUID(body["id"])

    fetched = client.get(f"/jobs/{body['id']}")
    assert fetched.status_code == 200
    assert fetched.json()["id"] == body["id"]


def test_fetch_unknown_job_and_bad_uuid(client: TestClient) -> None:
    missing = client.get(f"/jobs/{uuid.uuid4()}")
    assert missing.status_code == 404
    bad = client.get("/jobs/not-a-uuid")
    assert bad.status_code == 422


def test_options_are_persisted(client: TestClient) -> None:
    run_at = (datetime.now(UTC) + timedelta(hours=1)).isoformat()
    response = client.post(
        "/jobs",
        json={
            "name": "sleep",
            "payload": {"seconds": 1},
            "priority": 9,
            "run_at": run_at,
            "max_attempts": 2,
        },
    )
    assert response.status_code == 201, response.text
    body = response.json()
    assert body["priority"] == 9
    assert body["max_attempts"] == 2
    assert body["status"] == "pending"


def test_validation_rejects_bad_options(client: TestClient) -> None:
    assert client.post("/jobs", json={"name": "noop", "priority": 10}).status_code == 422
    assert client.post("/jobs", json={"name": "noop", "priority": -1}).status_code == 422
    assert client.post("/jobs", json={"name": "noop", "max_attempts": 0}).status_code == 422
    assert client.post("/jobs", json={"name": "  "}).status_code == 422
    assert client.post("/jobs", json={}).status_code == 422


def test_naive_run_at_is_treated_as_utc(client: TestClient) -> None:
    response = client.post(
        "/jobs",
        json={"name": "noop", "run_at": "2030-01-01T00:00:00"},
    )
    assert response.status_code == 201, response.text
    run_at = datetime.fromisoformat(response.json()["run_at"])
    assert run_at == datetime(2030, 1, 1, tzinfo=UTC)


def test_list_and_filter_jobs(client: TestClient) -> None:
    for index in range(3):
        response = client.post("/jobs", json={"name": "noop", "payload": {"i": index}})
        assert response.status_code == 201
    listing = client.get("/jobs")
    assert listing.status_code == 200
    assert listing.json()["total"] == 3
    assert len(listing.json()["items"]) == 3

    filtered = client.get("/jobs", params={"status": "failed"})
    assert filtered.status_code == 200
    assert filtered.json()["total"] == 0

    paged = client.get("/jobs", params={"limit": 2, "offset": 2})
    assert paged.status_code == 200
    assert len(paged.json()["items"]) == 1


def test_stats_snapshot(client: TestClient) -> None:
    assert client.post("/jobs", json={"name": "noop"}).status_code == 201
    future = (datetime.now(UTC) + timedelta(minutes=10)).isoformat()
    assert client.post("/jobs", json={"name": "noop", "run_at": future}).status_code == 201

    response = client.get("/stats")
    assert response.status_code == 200, response.text
    stats = response.json()
    assert stats["counts"]["pending"] == 2
    assert stats["counts"]["succeeded"] == 0
    assert stats["backlog"]["ready"] == 1
    assert stats["backlog"]["delayed"] == 1
    assert stats["leases"]["running_expired"] == 0
    assert stats["workers"]["alive"] == 0
    assert isinstance(stats["alerts"], list)
    assert stats["ok"] is False
    assert "pending" in " ".join(stats["alerts"])


def test_retry_requires_failed_job(client: TestClient) -> None:
    job_id = client.post("/jobs", json={"name": "noop"}).json()["id"]
    response = client.post(f"/jobs/{job_id}/retry")
    assert response.status_code == 409
    missing = client.post(f"/jobs/{uuid.uuid4()}/retry")
    assert missing.status_code == 404


def test_idempotency_header_agreement(client: TestClient) -> None:
    response = client.post(
        "/jobs",
        json={"name": "noop", "idempotency_key": "body-key"},
        headers={"Idempotency-Key": "header-key"},
    )
    assert response.status_code == 422


def test_job_types_and_health(client: TestClient) -> None:
    types = client.get("/job-types")
    assert types.status_code == 200
    assert "partner_call" in types.json()["job_types"]
    assert "noop" in types.json()["job_types"]
    health = client.get("/healthz")
    assert health.status_code == 200
    assert health.json() == {"status": "ok"}


def test_attempt_history_is_exposed(client: TestClient) -> None:
    job_id = client.post("/jobs", json={"name": "noop"}).json()["id"]
    parsed_id = uuid.UUID(job_id)
    with get_session_factory()() as session:
        claimed = claim_one(session, "test-worker", 30)
        assert claimed is not None
        token = claimed.lock_token
        assert token is not None
        fail_job(
            session,
            job_id=parsed_id,
            attempts=claimed.attempts,
            max_attempts=claimed.max_attempts,
            lock_token=token,
            error="boom",
            permanent=False,
            base_seconds=0,
            max_seconds=0,
        )
        session.execute(
            update(Job)
            .where(Job.id == parsed_id)
            .values(run_at=datetime.now(UTC) - timedelta(seconds=1))
        )
        session.commit()
    with get_session_factory()() as session:
        claimed = claim_one(session, "test-worker", 30)
        assert claimed is not None
        token = claimed.lock_token
        assert token is not None
        assert complete_job(session, parsed_id, token, {"ok": True}) is True

    response = client.get(f"/jobs/{job_id}/attempts")
    assert response.status_code == 200, response.text
    attempts = response.json()
    assert [row["attempt_number"] for row in attempts] == [1, 2]
    assert [row["outcome"] for row in attempts] == ["retryable_failure", "succeeded"]
    assert attempts[0]["worker_id"] == "test-worker"
    assert "lock_token" not in attempts[0]


def test_manual_retry_keeps_attempts_and_writes_audit(client: TestClient) -> None:
    job_id = client.post("/jobs", json={"name": "noop"}).json()["id"]
    parsed_id = uuid.UUID(job_id)
    with get_session_factory()() as session:
        claimed = claim_one(session, "test-worker", 30)
        assert claimed is not None
        token = claimed.lock_token
        assert token is not None
        failed = fail_job(
            session,
            job_id=parsed_id,
            attempts=claimed.attempts,
            max_attempts=1,
            lock_token=token,
            error="dead",
            permanent=True,
            base_seconds=0,
            max_seconds=0,
        )
        assert failed.outcome == "failed"

    response = client.post(
        f"/jobs/{job_id}/retry",
        json={"reason": "credentials rotated"},
        headers={"X-Operator": "alice"},
    )
    assert response.status_code == 202, response.text
    with get_session_factory()() as session:
        job = session.get(Job, parsed_id)
        assert job is not None
        assert job.status == JobStatus.pending.value
        assert job.attempts == 1
        assert job.manual_retries == 1
        assert job.last_error is None
        assert job.result is None
        action = session.scalar(select(OperatorAction).where(OperatorAction.job_id == parsed_id))
        assert action is not None
        assert action.reason == "credentials rotated"
        assert action.operator == "alice"


def test_operator_routes_require_configured_key(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("app.api.get_settings", lambda: Settings(operator_api_key="secret"))
    job_id = client.post("/jobs", json={"name": "noop"}).json()["id"]
    assert client.get(f"/jobs/{job_id}/attempts").status_code == 401
    assert client.post(f"/jobs/{job_id}/retry").status_code == 401
    assert client.post("/maintenance/reap", headers={"X-API-Key": "secret"}).status_code == 200


def test_payload_size_is_limited(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("app.schemas.get_settings", lambda: Settings(max_payload_bytes=10))
    response = client.post("/jobs", json={"name": "noop", "payload": {"x": "a" * 50}})
    assert response.status_code == 422
