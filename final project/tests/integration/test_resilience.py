import asyncio
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import asyncpg
import pytest
from httpx import ASGITransport, AsyncClient
from prometheus_client import REGISTRY
from redis.exceptions import ConnectionError

from jobs.outbox_relay import publish_batch
from main import app
from observability.tracing import trace_id
from repositories.predictions import PredictionRepository
from storage.predictions import PostgresPredictionStorage
from workers.moderation_worker import handle_message

pytestmark = pytest.mark.integration


@pytest.mark.parametrize("operation", ["get", "set"])
async def test_redis_failure_falls_back_to_db(
    db_client, db_advertisement, cache, operation, monkeypatch, model_sleep,
):
    params = {"item_id": db_advertisement.id}
    metric = "cache_requests_total"
    labels = {"result": "error"}
    before = REGISTRY.get_sample_value(metric, labels)
    with monkeypatch.context() as patch:
        patch.setattr(cache.client, operation, AsyncMock(side_effect=ConnectionError("offline")))
        response = await db_client.post("/simple_predict", params=params)
    assert response.status_code == 200 and response.json() is True
    assert REGISTRY.get_sample_value(metric, labels) - before == 1
    assert (await db_client.post("/simple_predict", params=params)).json() is True
    assert await cache.get_item(db_advertisement.id) is not None
    model_sleep.assert_awaited_once()


async def test_close_during_prediction(test_database_url, cache):
    async with asyncpg.create_pool(test_database_url, min_size=1, max_size=1) as pool:
        repository = PredictionRepository(PostgresPredictionStorage(pool), cache)
        item_id = await pool.fetchval(
            """
            WITH seller AS (
                INSERT INTO users (first_name, last_name, is_verified)
                VALUES ('Иван', 'Иванов', false) RETURNING id
            )
            INSERT INTO advertisements (seller_id, name, description, category, images_qty)
            SELECT id, 'Стол', 'Стол для кухни', 1, 0 FROM seller RETURNING id
            """
        )
        started = asyncio.Event()
        resume = asyncio.Event()

        async def predict(ad):
            started.set()
            await resume.wait()
            return True

        task = asyncio.create_task(repository.predict(item_id, Mock(predict=predict)))
        try:
            await asyncio.wait_for(started.wait(), timeout=1)
            assert pool.get_idle_size() == 1
            assert await repository.close(item_id)
        finally:
            resume.set()
        assert await task is None
        assert await cache.get_item(item_id) is None
        assert await pool.fetchval("SELECT count(*) FROM item_predictions WHERE item_id=$1", item_id) == 0


async def test_trace_propagation(
    db_client, db_advertisement, db_connection, pool, cache, caplog,
):
    caplog.set_level(logging.INFO)
    request_id = "request-42"
    response = await db_client.post(
        "/async_predict", json={"item_id": db_advertisement.id}, headers={"X-Request-ID": request_id},
    )
    assert response.headers["X-Request-ID"] == request_id
    assert await db_connection.fetchval("SELECT trace_id FROM outbox") == request_id
    producer = Mock(send_and_wait=AsyncMock())
    await publish_batch(pool, producer)
    args = producer.send_and_wait.await_args.kwargs
    assert args["headers"] == [("trace_id", request_id.encode())]
    assert trace_id.get() is None

    async def predict(ad):
        assert trace_id.get() == request_id
        return True

    before = REGISTRY.get_sample_value("moderation_task_e2e_seconds_count")
    await handle_message(pool, producer, SimpleNamespace(**args), Mock(predict=predict), cache)
    assert trace_id.get() is None
    assert REGISTRY.get_sample_value("moderation_task_e2e_seconds_count") - before == 1
    assert "Completed task" in caplog.text


async def test_exhausted_pool_returns_503(test_database_url, cache, monkeypatch):
    async with (
        asyncpg.create_pool(test_database_url, min_size=1, max_size=1) as pool,
        AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
    ):
        monkeypatch.setattr(app.state, "db_pool", pool, raising=False)
        monkeypatch.setattr(app.state, "prediction_cache", cache, raising=False)
        async with pool.acquire():
            response = await asyncio.wait_for(
                client.post("/async_predict", json={"item_id": 1}), timeout=1,
            )
            assert response.status_code == 503
        assert (await client.get("/health/ready")).status_code == 200
