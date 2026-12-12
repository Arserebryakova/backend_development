from contextlib import asynccontextmanager
from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient

from dependencies import get_advertisement_repository, get_prediction_repository
from main import app
from repositories.advertisements import AdvertisementRepository
from repositories.predictions import PredictionRepository
from services import prediction_audit


@pytest.fixture(autouse=True)
def audit_log(tmp_path, monkeypatch):
    path = tmp_path / "predictions.jsonl"
    monkeypatch.setattr(prediction_audit, "AUDIT_LOG_PATH", path)
    return path


@pytest.fixture
def repository() -> PredictionRepository:
    return PredictionRepository()


@pytest.fixture
def advertisement_repository():
    return Mock(spec=AdvertisementRepository)


@asynccontextmanager
async def without_database(app):
    yield


@pytest.fixture
def client(repository: PredictionRepository, advertisement_repository, monkeypatch):
    app.dependency_overrides[get_prediction_repository] = lambda: repository
    app.dependency_overrides[get_advertisement_repository] = (
        lambda: advertisement_repository
    )
    # Unit tests replace DB dependencies; integration tests use the real lifespan.
    monkeypatch.setattr(app.router, "lifespan_context", without_database)
    # Real HTTP clients receive 500 instead of the server-side exception.
    try:
        with TestClient(app, raise_server_exceptions=False) as test_client:
            yield test_client
    finally:
        app.dependency_overrides.clear()


def pytest_addoption(parser):
    parser.addoption(
        "--run-db",
        action="store_true",
        default=False,
        help="Run integration tests against PostgreSQL",
    )


def pytest_collection_modifyitems(config, items):
    if not config.getoption("--run-db"):
        skip = pytest.mark.skip(reason="PostgreSQL tests: use --run-db")
        for item in items:
            if "integration" in item.keywords:
                item.add_marker(skip)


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
