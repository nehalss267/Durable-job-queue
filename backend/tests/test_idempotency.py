from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor

from fastapi.testclient import TestClient
from sqlalchemy import func, select

from app.db import get_session_factory
from app.main import app
from app.models import Job


def job_count() -> int:
    with get_session_factory()() as session:
        return int(session.execute(select(func.count()).select_from(Job)).scalar_one())


def test_header_key_returns_the_same_job(client: TestClient) -> None:
    headers = {"Idempotency-Key": "checkout-123"}
    first = client.post("/jobs", json={"name": "noop", "payload": {"n": 1}}, headers=headers)
    second = client.post("/jobs", json={"name": "noop", "payload": {"n": 1}}, headers=headers)
    assert first.status_code == 201
    assert second.status_code == 200
    assert second.headers["Idempotent-Replayed"] == "true"
    assert first.json()["id"] == second.json()["id"]
    assert job_count() == 1


def test_body_key_returns_the_same_job(client: TestClient) -> None:
    payload = {"name": "noop", "idempotency_key": "body-123"}
    first = client.post("/jobs", json=payload)
    second = client.post("/jobs", json=payload)
    assert first.status_code == 201
    assert second.status_code == 200
    assert first.json()["id"] == second.json()["id"]
    assert job_count() == 1


def test_different_keys_create_different_jobs(client: TestClient) -> None:
    first = client.post("/jobs", json={"name": "noop", "idempotency_key": "a"})
    second = client.post("/jobs", json={"name": "noop", "idempotency_key": "b"})
    assert first.status_code == 201
    assert second.status_code == 201
    assert first.json()["id"] != second.json()["id"]
    assert job_count() == 2


def test_no_key_means_no_deduplication(client: TestClient) -> None:
    first = client.post("/jobs", json={"name": "noop"})
    second = client.post("/jobs", json={"name": "noop"})
    assert first.status_code == 201
    assert second.status_code == 201
    assert first.json()["id"] != second.json()["id"]


def test_reusing_a_key_with_a_different_body_is_rejected(client: TestClient) -> None:
    headers = {"Idempotency-Key": "same-key"}
    first = client.post("/jobs", json={"name": "noop", "payload": {"v": 1}}, headers=headers)
    second = client.post("/jobs", json={"name": "noop", "payload": {"v": 2}}, headers=headers)
    assert first.status_code == 201
    assert second.status_code == 409
    replay = client.post("/jobs", json={"name": "noop", "payload": {"v": 1}}, headers=headers)
    assert replay.status_code == 200
    assert replay.json()["id"] == first.json()["id"]
    assert job_count() == 1


def test_concurrent_submissions_with_same_key_create_one_job() -> None:
    def submit(index: int) -> tuple[int, str]:
        with TestClient(app) as client:
            response = client.post(
                "/jobs",
                json={"name": "noop", "payload": {"shared": True}},
                headers={"Idempotency-Key": "race-key"},
            )
            return response.status_code, response.json()["id"]

    with ThreadPoolExecutor(max_workers=6) as executor:
        results = list(executor.map(submit, range(6)))

    ids = {job_id for _, job_id in results}
    assert len(ids) == 1
    assert all(status_code in (200, 201) for status_code, _ in results)
    assert job_count() == 1
