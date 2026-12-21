from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, Mock

import pytest
from fastapi.testclient import TestClient

from dependencies import get_prediction_repository
from main import app
from repositories.predictions import PredictionRepository
from services import moderation, prediction_audit


@pytest.fixture(autouse=True)
def model(monkeypatch):
    for setting in ("DELAY_MIN_S", "DELAY_MAX_S", "FAILURE_RATE", "TIMEOUT_S",
                    "MAX_CONCURRENCY", "QUEUE_TIMEOUT_S"):
        monkeypatch.delenv(f"MODEL_{setting}", raising=False)
    service = moderation.SyncModerationService()
    monkeypatch.setattr(app.state, "model", service, raising=False)
    return service


@pytest.fixture(autouse=True)
def audit_log(tmp_path, monkeypatch):
    path = tmp_path / "predictions.jsonl"
    monkeypatch.setattr(prediction_audit, "AUDIT_LOG_PATH", path)
    return path


@pytest.fixture(autouse=True)
def model_sleep(monkeypatch):
    sleep = AsyncMock()
    monkeypatch.setattr(moderation, "sleep", sleep)
    return sleep


@pytest.fixture
def repository():
    return Mock(spec=PredictionRepository)


@asynccontextmanager
async def without_database(app):
    yield


@pytest.fixture
def client(repository, monkeypatch):
    app.dependency_overrides[get_prediction_repository] = lambda: repository
    # Unit tests replace DB dependencies; integration tests use the real lifespan.
    monkeypatch.setattr(app.router, "lifespan_context", without_database)
    # Real HTTP clients receive 500 instead of the server-side exception.
    try:
        with TestClient(app, raise_server_exceptions=False) as test_client:
            yield test_client
    finally:
        app.dependency_overrides.clear()


@pytest.fixture
def valid_payload() -> dict:
    return {
        "seller_id": 1,
        "is_verified_seller": False,
        "item_id": 10,
        "name": "Велосипед",
        "description": "Городской велосипед в хорошем состоянии",
        "category": 2,
        "images_qty": 1,
    }
