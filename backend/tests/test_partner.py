from __future__ import annotations

import httpx

from tests.support import configure_partner, received_for


def _deliver(url: str, job_id: str) -> httpx.Response:
    return httpx.post(
        f"{url}/v1/deliver",
        json={"job_id": job_id, "payload": {"account": "acct-1", "amount": 1}},
        headers={"Idempotency-Key": job_id},
        timeout=10,
    )


def test_accepted_charge_is_replayed_without_a_second_effect(partner: str) -> None:
    configure_partner(partner, failure_rate=0.0)
    first = _deliver(partner, "accepted-key")
    second = _deliver(partner, "accepted-key")

    assert first.status_code == 200
    assert second.status_code == 200
    assert first.json()["effect_id"] == second.json()["effect_id"]
    assert first.json()["deduplicated"] is False
    assert second.json()["deduplicated"] is True

    record = received_for(partner, "accepted-key")
    assert record is not None
    assert record["effects"] == 1


def test_rejected_charge_can_be_retried_under_the_same_key(partner: str) -> None:
    configure_partner(partner, failure_rate=1.0)
    rejected = _deliver(partner, "retry-key")
    assert rejected.status_code == 500

    configure_partner(partner, failure_rate=0.0)
    accepted = _deliver(partner, "retry-key")
    assert accepted.status_code == 200
    assert accepted.json()["deduplicated"] is False

    record = received_for(partner, "retry-key")
    assert record is not None
    assert record["effects"] == 1
