from unittest.mock import AsyncMock, Mock

import pytest
from prometheus_client import REGISTRY
from redis.exceptions import ConnectionError

from repositories.moderation_tasks import ModerationTaskRepository
from repositories.predictions import PredictionRepository
from schemas import ItemPrediction, ModerationResult, PredictionRequest
from storage.moderation_tasks import PostgresModerationStorage
from storage.predictions import PostgresPredictionStorage
from storage.redis import PredictionCache


@pytest.fixture
def cache():
    return Mock(spec=PredictionCache)


@pytest.fixture
def storage():
    return Mock(spec=PostgresPredictionStorage)


@pytest.fixture
def prediction():
    return ItemPrediction(
        is_verified_seller=False, has_images=True, is_violation=False, from_catalog=True,
    )


async def test_cached_false_skips_db_and_model(storage, cache, prediction):
    model = AsyncMock()
    cache.get_item.return_value = prediction
    before = REGISTRY.get_sample_value("cache_requests_total", {"result": "hit"})

    assert await PredictionRepository(storage, cache).predict(5, model) is False

    cache.get_item.assert_awaited_once_with(5)
    storage.load.assert_not_awaited()
    model.predict.assert_not_awaited()
    assert REGISTRY.get_sample_value("cache_requests_total", {"result": "hit"}) - before == 1


@pytest.mark.parametrize("persisted", [True, False])
async def test_prediction_cache_fill(storage, cache, valid_payload, prediction, persisted):
    ad = PredictionRequest(**valid_payload)
    cache.get_item.return_value = None
    storage.load.return_value = (ad, prediction if persisted else None)
    storage.save_if_open.return_value = True
    model = AsyncMock()
    model.predict.return_value = False
    before = REGISTRY.get_sample_value("cache_requests_total", {"result": "miss"})

    assert await PredictionRepository(storage, cache).predict(ad.item_id, model) is False

    storage.load.assert_awaited_once_with(ad.item_id, None)
    if persisted:
        model.predict.assert_not_awaited()
        storage.save_if_open.assert_not_awaited()
    else:
        model.predict.assert_awaited_once_with(ad)
        storage.save_if_open.assert_awaited_once_with(ad.item_id, prediction)
    cache.set_item.assert_awaited_once_with(ad.item_id, prediction)
    assert REGISTRY.get_sample_value("cache_requests_total", {"result": "miss"}) - before == 1


@pytest.mark.parametrize("task_ids", [[], [3, 7]])
async def test_close_invalidates_item_and_all_tasks(storage, cache, task_ids):
    storage.close.return_value = task_ids

    assert await PredictionRepository(storage, cache).close(9) is True

    storage.close.assert_awaited_once_with(9)
    cache.delete_item.assert_awaited_once_with(9, task_ids)


async def test_close_missing_item_does_not_invalidate(storage, cache):
    storage.close.return_value = None
    assert await PredictionRepository(storage, cache).close(9) is False
    cache.delete_item.assert_not_awaited()


async def test_close_survives_redis_failure(storage, cache, caplog):
    storage.close.return_value = [17]
    cache.delete_item.side_effect = ConnectionError("offline")
    before = REGISTRY.get_sample_value("cache_requests_total", {"result": "error"})
    assert await PredictionRepository(storage, cache).close(9) is True
    assert REGISTRY.get_sample_value("cache_requests_total", {"result": "error"}) - before == 1
    assert "Cache unavailable" in caplog.text


@pytest.mark.parametrize("hit", [True, False])
async def test_task_cache_aside(hit, cache):
    result = ModerationResult(task_id=9, status="completed", is_violation=False, error_message=None)
    storage = Mock(spec=PostgresModerationStorage)
    storage.get_result.return_value = result
    cache.get_task.return_value = result if hit else None
    assert await ModerationTaskRepository(storage, cache).get_result(9) == result
    cache.get_task.assert_awaited_once_with(9)
    if hit:
        storage.get_result.assert_not_awaited()
        cache.set_task.assert_not_awaited()
    else:
        storage.get_result.assert_awaited_with(9)
        cache.set_task.assert_awaited_once_with(result)


@pytest.mark.parametrize("closed", [False, True])
async def test_task_changes_while_cache_is_filled(closed, cache):
    pending = ModerationResult(task_id=9, status="pending", is_violation=None, error_message=None)
    current = None if closed else pending.model_copy(update={"status": "completed", "is_violation": True})
    storage = Mock(spec=PostgresModerationStorage)
    storage.get_result.side_effect = [pending, current]
    cache.get_task.return_value = None

    assert await ModerationTaskRepository(storage, cache).get_result(9) == current
    cache.set_task.assert_awaited_once_with(pending)
    cache.delete_task.assert_awaited_once_with(9)


@pytest.mark.parametrize("item_id,found,status", [(9, True, 204), (9, False, 404), (0, False, 400)])
def test_close_api(client, repository, item_id, found, status):
    repository.close.return_value = found
    assert client.post("/close", params={"item_id": item_id}).status_code == status
    if item_id > 0:
        repository.close.assert_awaited_once_with(item_id)
    else:
        repository.close.assert_not_awaited()
