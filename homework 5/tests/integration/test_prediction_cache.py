import pytest

from prediction_cache import CACHE_TTL_SECONDS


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
