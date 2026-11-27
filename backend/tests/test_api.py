from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta

from fastapi.testclient import TestClient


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
