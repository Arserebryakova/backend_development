from unittest.mock import AsyncMock

import pytest
from redis.exceptions import ConnectionError

from schemas import ModerationResult
from storage.redis import CACHE_TTL_SECONDS, PENDING_TTL_SECONDS


@pytest.mark.integration
async def test_close_clears_all_cached_results(db_client, db_advertisement, db_connection, cache, model_sleep):
    item_id = db_advertisement.id
    params = {"item_id": item_id}
    for _ in range(2):
        response = await db_client.post("/simple_predict", params=params)
        assert response.json() is True
    model_sleep.assert_awaited_once()
    assert 0 < await cache.client.ttl(f"{cache.prefix}:item:{item_id}") <= CACHE_TTL_SECONDS
    tasks = []
    for _ in range(2):
        task = (await db_client.post("/async_predict", json=params)).json()["task_id"]
        tasks.append(task)
        assert (await db_client.get(f"/moderation_result/{task}")).json()["status"] == "pending"
        assert await cache.get_task(task) is not None
    for _ in range(2):
        assert (await db_client.post("/close", params=params)).status_code == 204
    assert await db_connection.fetchval("SELECT is_closed FROM advertisements WHERE id=$1", item_id)
    assert not await db_connection.fetchval("SELECT count(*) FROM item_predictions WHERE item_id=$1", item_id)
    assert await cache.get_item(item_id) is None
    for task in tasks:
        assert await cache.get_task(task) is None
        assert (await db_client.get(f"/moderation_result/{task}")).status_code == 404
    assert (await db_client.post("/simple_predict", params=params)).status_code == 404
    assert (await db_client.post("/async_predict", json=params)).status_code == 404


@pytest.mark.integration
async def test_changed_payload_replaces_cached_prediction(db_client, valid_payload, cache, model_sleep):
    valid_payload["images_qty"] = 0
    assert (await db_client.post("/predict", json=valid_payload)).json() is True
    valid_payload["images_qty"] = 1
    assert (await db_client.post("/predict", json=valid_payload)).json() is False
    assert (await cache.get_item(valid_payload["item_id"])).is_violation is False
    assert (await db_client.post("/predict", json=valid_payload)).json() is False
    assert model_sleep.await_count == 2


@pytest.mark.integration
@pytest.mark.parametrize("status", ["pending", "completed"])
async def test_task_storage_ttl_and_invalidation(cache, status):
    result = ModerationResult(
        task_id=17, status=status,
        is_violation=None if status == "pending" else False, error_message=None,
    )
    await cache.set_task(result)
    assert await cache.get_task(17) == result
    ttl = await cache.client.pttl(f"{cache.prefix}:task:17")
    limit = PENDING_TTL_SECONDS if status == "pending" else CACHE_TTL_SECONDS
    assert 0 < ttl <= limit * 1000
    await cache.delete_task(17)
    assert await cache.get_task(17) is None


@pytest.mark.integration
async def test_close_when_redis_delete_fails(db_client, db_advertisement, cache, monkeypatch):
    item_id = db_advertisement.id
    params = {"item_id": item_id}
    assert (await db_client.post("/simple_predict", params=params)).status_code == 200
    task_id = (await db_client.post("/async_predict", json=params)).json()["task_id"]
    await db_client.get(f"/moderation_result/{task_id}")

    with monkeypatch.context() as patch:
        patch.setattr(cache.client, "delete", AsyncMock(side_effect=ConnectionError("offline")))
        assert (await db_client.post("/close", params=params)).status_code == 204

    # После восстановления Redis в нём остались ключи, записанные до закрытия.
    assert await cache.client.exists(f"{cache.prefix}:item:{item_id}")
    assert (await db_client.post("/simple_predict", params=params)).status_code == 404
    assert (await db_client.get(f"/moderation_result/{task_id}")).status_code == 404
    assert not await cache.client.exists(f"{cache.prefix}:item:{item_id}")


@pytest.mark.integration
async def test_failed_overwrite_never_restores_previous_decision(db_client, valid_payload, cache, monkeypatch):
    item_id = valid_payload["item_id"]
    assert (await db_client.post("/predict", json=valid_payload)).json() is False
    valid_payload["images_qty"] = 0
    with monkeypatch.context() as patch:
        patch.setattr(cache.client, "set", AsyncMock(side_effect=ConnectionError("offline")))
        assert (await db_client.post("/predict", json=valid_payload)).json() is True
    assert await cache.get_item(item_id) is None
    assert (await db_client.post("/predict", json=valid_payload)).json() is True
    assert (await cache.get_item(item_id)).is_violation is True
