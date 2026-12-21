import asyncio
import json
import logging
from io import StringIO
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest
from httpx import ASGITransport, AsyncClient
from prometheus_client import REGISTRY
from redis.exceptions import ConnectionError

from dependencies import get_moderation_task_repository, get_prediction_repository
from main import app
from observability.tracing import JsonFormatter, trace_id
from repositories.predictions import PredictionRepository
from schemas import PredictionRequest
from services import moderation
from storage.predictions import PostgresPredictionStorage
from storage.redis import PredictionCache


def value(metric, **labels):
    return REGISTRY.get_sample_value(metric, labels) or 0


def test_route_template_and_unmatched(client):
    tasks = Mock(get_result=AsyncMock(return_value=None))
    app.dependency_overrides[get_moderation_task_repository] = lambda: tasks
    labels = {"method": "GET", "path": "/moderation_result/{task_id}", "status": "404"}
    before = value("http_requests_total", **labels)
    for task_id in (1, 2):
        path = f"/moderation_result/{task_id}"
        assert client.get(path).status_code == 404
        assert REGISTRY.get_sample_value("http_requests_total", {**labels, "path": path}) is None
    assert value("http_requests_total", **labels) - before == 2

    labels["path"] = "unmatched"
    before = value("http_requests_total", **labels)
    assert client.get("/does-not-exist/42").status_code == 404
    assert value("http_requests_total", **labels) - before == 1


def test_exception_records_500_and_releases_gauge(client, repository):
    labels = {"method": "POST", "path": "/simple_predict"}
    metric = "http_requests_total"
    requests = value(metric, **labels, status="500")
    duration = value("http_request_duration_seconds_count", **labels)
    active = value("http_in_flight_requests")
    repository.predict.side_effect = RuntimeError("broken")
    response = client.post("/simple_predict?item_id=1", headers={"X-Request-ID": "test-500"})
    assert response.status_code == 500
    assert response.headers["X-Request-ID"] == "test-500"
    assert value(metric, **labels, status="500") - requests == 1
    assert value("http_request_duration_seconds_count", **labels) - duration == 1
    assert value("http_in_flight_requests") == active


def test_trace_header_and_metrics_exclusions(client):
    generated = client.get("/").headers["X-Request-ID"]
    assert generated and client.get("/").headers["X-Request-ID"] != generated
    assert client.get("/health/live").status_code == 200
    response = client.get("/metrics")
    assert response.status_code == 200
    assert "http_request_duration_seconds_bucket" in response.text
    for label in ("trace_id", "item_id", "task_id", "seller_id"):
        assert f'{label}="' not in response.text
    for path in ("/metrics", "/health/live", "/health/ready"):
        assert f'path="{path}"' not in response.text
    assert trace_id.get() is None


@pytest.fixture
def call_model(repository, valid_payload):
    async def predict(item_id, model, advertisement=None):
        return await model.predict(advertisement or PredictionRequest(**valid_payload))

    repository.predict.side_effect = predict


@pytest.mark.parametrize("endpoint", ["/predict", "/simple_predict?item_id=10"])
@pytest.mark.parametrize("outcome", ["timeout", "error"])
def test_model_timeout_and_failure(
    client, call_model, valid_payload, model, monkeypatch, endpoint, outcome,
):
    if outcome == "timeout":
        monkeypatch.setattr(moderation, "sleep", asyncio.sleep)
        model.settings.delay_min_s = model.settings.delay_max_s = 0.05
        model.settings.timeout_s = 0.005
    else:
        model.settings.failure_rate = 1

    before = value("model_predictions_total", result=outcome)
    active = value("model_in_flight")
    response = client.post(endpoint, json=valid_payload)
    assert response.status_code == 503
    assert "/async_predict" in response.json()["detail"]
    assert value("model_predictions_total", result=outcome) - before == 1
    assert value("model_in_flight") == active
    assert not model.slots.locked()


async def test_shared_model_limit(client, call_model, valid_payload, model, monkeypatch):
    model.slots = asyncio.Semaphore(1)
    model.settings.queue_timeout_s = 0.005
    before = value("model_rejected_total")
    active = value("model_in_flight")
    # Keep one call running until a request to the other route times out.
    started = asyncio.Event()
    release = asyncio.Event()

    async def wait_for_release(delay):
        started.set()
        await release.wait()

    monkeypatch.setattr(moderation, "sleep", wait_for_release)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as api:
        first = asyncio.create_task(api.post("/predict", json=valid_payload))
        try:
            await asyncio.wait_for(started.wait(), timeout=1)
            assert value("model_in_flight") == active + 1
            response = await api.post("/simple_predict?item_id=10")
            assert response.status_code == 503
            assert response.headers["Retry-After"] == "1"
            assert value("model_rejected_total") - before == 1
        finally:
            release.set()
        assert (await first).status_code == 200
        assert value("model_in_flight") == active
        assert (await api.post("/simple_predict?item_id=10")).status_code == 200


@pytest.mark.parametrize(
    "db_error, redis_error, code, body",
    [
        (None, None, 200, {"status": "ok"}),
        (TimeoutError(), None, 503, {"status": "unavailable", "unavailable": ["postgresql"]}),
        (None, ConnectionError(), 200, {"status": "degraded", "unavailable": ["redis"]}),
    ],
)
def test_health(client, monkeypatch, db_error, redis_error, code, body):
    connection = Mock(fetchval=AsyncMock(return_value=1, side_effect=db_error))
    pool = Mock(acquire=AsyncMock(return_value=connection), release=AsyncMock())
    redis = Mock(ping=AsyncMock(side_effect=redis_error))
    monkeypatch.setattr(app.state, "db_pool", pool, raising=False)
    monkeypatch.setattr(app.state, "prediction_cache", PredictionCache(redis), raising=False)
    assert client.get("/health/live").status_code == 200
    pool.acquire.assert_not_called()
    redis.ping.assert_not_called()
    response = client.get("/health/ready")
    assert response.status_code == code
    assert response.json() == body
    assert connection.fetchval.await_args.args == ("SELECT 1",)
    assert 'path="/health/' not in client.get("/metrics").text


def test_pool_timeout(client, monkeypatch):
    pool = Mock(acquire=AsyncMock(side_effect=TimeoutError()))
    monkeypatch.setattr(app.state, "db_pool", pool, raising=False)
    monkeypatch.setattr(app.state, "prediction_cache", MagicMock(), raising=False)
    before = value("db_pool_timeouts_total")
    response = client.post("/async_predict", json={"item_id": 1})
    assert response.status_code == 503
    assert pool.acquire.await_args.kwargs["timeout"] <= 0.5
    assert value("db_pool_timeouts_total") - before == 1


def test_redis_outage_uses_postgres_without_live_services(client, valid_payload):
    ad = PredictionRequest(**valid_payload)
    storage = Mock(spec=PostgresPredictionStorage)
    storage.load.return_value = (ad, None)
    storage.save_if_open.return_value = True
    redis = Mock(
        get=AsyncMock(side_effect=ConnectionError("offline")),
        set=AsyncMock(side_effect=ConnectionError("offline")),
    )
    repository = PredictionRepository(storage, PredictionCache(redis))
    app.dependency_overrides[get_prediction_repository] = lambda: repository
    before = value("cache_requests_total", result="error")

    response = client.post("/simple_predict?item_id=10")

    assert response.status_code == 200 and response.json() is False
    storage.load.assert_awaited_once_with(10, None)
    storage.save_if_open.assert_awaited_once()
    assert value("cache_requests_total", result="error") - before == 2


async def test_concurrent_requests_have_independent_json_logs(client, repository, monkeypatch, caplog):
    stream = StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(JsonFormatter())
    logger = logging.getLogger("observability.middleware")
    monkeypatch.setattr(logger, "handlers", [handler])
    caplog.set_level(logging.INFO, logger=logger.name)
    barrier = asyncio.Barrier(2)
    seen = {}

    async def predict(item_id, model):
        await asyncio.wait_for(barrier.wait(), timeout=1)
        seen[item_id] = trace_id.get()
        return False

    repository.predict.side_effect = predict
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as api:
        responses = await asyncio.gather(*(
            api.post(f"/simple_predict?item_id={i}", headers={"X-Request-ID": f"trace-{i}"})
            for i in (1, 2)
        ))
    assert seen == {1: "trace-1", 2: "trace-2"}
    assert [r.headers["X-Request-ID"] for r in responses] == ["trace-1", "trace-2"]
    assert trace_id.get() is None
    entries = [json.loads(line) for line in stream.getvalue().splitlines()]
    assert sorted(row["trace_id"] for row in entries) == ["trace-1", "trace-2"]
    assert all(row["message"] == "POST /simple_predict 200" for row in entries)
