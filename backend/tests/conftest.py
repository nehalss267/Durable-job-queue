from __future__ import annotations

import os
import tempfile
import threading
import time
from collections.abc import Iterator
from pathlib import Path
from typing import TYPE_CHECKING

import httpx
import pytest
import uvicorn

from tests.support import configure_partner, free_port, repo_root, reset_partner

if TYPE_CHECKING:
    from fastapi.testclient import TestClient

DEFAULT_DATABASE_URL = "postgresql+psycopg://queue:queue@localhost:5432/queue_test"


def pytest_configure(config: pytest.Config) -> None:
    database_url = os.environ.get("TEST_DATABASE_URL") or DEFAULT_DATABASE_URL
    os.environ["DATABASE_URL"] = database_url
    os.environ["MOCK_EFFECTS_FILE"] = str(
        Path(tempfile.mkdtemp(prefix="mock-partner-")) / "effects.jsonl"
    )
    defaults = {
        "MOCK_P_RATE_LIMIT": "0",
        "MOCK_P_ERROR_BEFORE": "0",
        "MOCK_P_ERROR_AFTER": "0",
        "MOCK_P_HANG_AFTER": "0",
        "MOCK_P_SLOW": "0",
        "RETRY_BASE_SECONDS": "0.05",
        "RETRY_MAX_SECONDS": "0.5",
        "WORKER_LEASE_SECONDS": "2",
        "WORKER_HEARTBEAT_INTERVAL_SECONDS": "0.5",
        "WORKER_POLL_INTERVAL_SECONDS": "0.05",
        "WORKER_REAP_INTERVAL_SECONDS": "0.5",
        "WORKER_TIMEOUT_SECONDS": "30",
        "WORKER_SHUTDOWN_GRACE_SECONDS": "5",
        "PARTNER_API_URL": "http://127.0.0.1:1",
        "LOG_LEVEL": "WARNING",
    }
    for key, value in defaults.items():
        os.environ.setdefault(key, value)


@pytest.fixture(scope="session", autouse=True)
def prepare_database() -> Iterator[None]:
    from sqlalchemy import create_engine, text
    from sqlalchemy.engine import make_url
    from sqlalchemy.pool import NullPool

    database_url = os.environ["DATABASE_URL"]
    url = make_url(database_url)
    database = url.database
    if not database:
        raise RuntimeError(f"database URL has no database name: {database_url}")

    admin_engine = create_engine(
        url.set(database="postgres"),
        isolation_level="AUTOCOMMIT",
        poolclass=NullPool,
    )
    try:
        with admin_engine.connect() as connection:
            exists = connection.execute(
                text("SELECT 1 FROM pg_database WHERE datname = :name"),
                {"name": database},
            ).scalar()
            if not exists:
                connection.execute(text(f'CREATE DATABASE "{database}"'))
    except Exception as exc:
        raise RuntimeError(
            "cannot connect to Postgres. Start it with `docker compose up -d db` or set "
            f"TEST_DATABASE_URL (tried {database_url}): {exc}"
        ) from exc
    finally:
        admin_engine.dispose()

    from alembic.config import Config

    from alembic import command

    root = repo_root()
    config = Config(str(root / "alembic.ini"))
    config.set_main_option("script_location", str(root / "alembic"))
    config.set_main_option("sqlalchemy.url", database_url.replace("%", "%%"))
    command.upgrade(config, "head")
    yield


@pytest.fixture(autouse=True)
def clean_database(prepare_database: None) -> Iterator[None]:
    from sqlalchemy import create_engine, text
    from sqlalchemy.pool import NullPool

    engine = create_engine(os.environ["DATABASE_URL"], poolclass=NullPool)
    with engine.begin() as connection:
        connection.execute(
            text(
                "TRUNCATE TABLE jobs, job_attempts, operator_actions, workers, "
                "partner_calls RESTART IDENTITY CASCADE"
            )
        )
    engine.dispose()
    yield


@pytest.fixture
def client() -> Iterator[TestClient]:
    from fastapi.testclient import TestClient

    from app.main import app

    with TestClient(app) as test_client:
        yield test_client


@pytest.fixture(scope="session")
def partner_server() -> Iterator[str]:
    from mock_partner_api.app import app as partner_app

    port = free_port()
    config = uvicorn.Config(
        partner_app,
        host="127.0.0.1",
        port=port,
        log_level="warning",
        lifespan="on",
    )
    server = uvicorn.Server(config)
    thread = threading.Thread(target=server.run, daemon=True, name="mock-partner")
    thread.start()
    url = f"http://127.0.0.1:{port}"
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        try:
            response = httpx.get(f"{url}/health", timeout=0.5)
            if response.status_code == 200:
                break
        except httpx.HTTPError:
            time.sleep(0.05)
    else:
        raise RuntimeError("mock partner did not start")
    yield url
    server.should_exit = True
    thread.join(timeout=10)


@pytest.fixture
def partner(partner_server: str) -> Iterator[str]:
    """Partner with failures disabled. Tests enable them when needed."""
    reset_partner(partner_server)
    configure_partner(partner_server, failure_rate=0.0)
    yield partner_server
