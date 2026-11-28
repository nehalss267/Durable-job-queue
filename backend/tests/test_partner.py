from __future__ import annotations

import httpx

from tests.support import configure_partner, received_for


def _charge(url: str, key: str) -> httpx.Response:
    return httpx.post(
        f"{url}/charge",
        json={"idempotency_key": key, "account": "acct-1", "amount": 1},
        timeout=5,
    )


def test_accepted_charge_is_replayed_without_a_second_attempt(partner: str) -> None:
    configure_partner(partner, failure_rate=0.0)
    first = _charge(partner, "accepted-key")
    second = _charge(partner, "accepted-key")
    assert first.status_code == 200
    assert second.status_code == 200
    assert first.json()["call_id"] == second.json()["call_id"]
    assert second.json()["replayed"] is True

    record = received_for(partner, "accepted-key")
    assert record is not None
    assert record["attempts"] == 1
    assert record["accepted"] == 1


def test_rejected_charge_can_be_retried_under_the_same_key(partner: str) -> None:
    configure_partner(partner, failure_rate=1.0)
    rejected = _charge(partner, "retry-key")
    assert rejected.status_code == 503

    configure_partner(partner, failure_rate=0.0)
    accepted = _charge(partner, "retry-key")
    assert accepted.status_code == 200
    assert accepted.json()["replayed"] is False

    record = received_for(partner, "retry-key")
    assert record is not None
    assert record["attempts"] == 2
    assert record["accepted"] == 1
    assert record["rejected"] == 0
