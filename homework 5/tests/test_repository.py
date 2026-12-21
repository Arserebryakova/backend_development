from contextlib import nullcontext
from unittest.mock import AsyncMock, Mock

import pytest

from repositories.moderation_tasks import ModerationTaskRepository
from repositories.predictions import PredictionRepository
from schemas import ItemPrediction, ModerationResult, PredictionRequest
from storage.moderation_tasks import PostgresModerationStorage
from storage.predictions import LockedItem, PostgresPredictionStorage
from storage.redis import PredictionCache


@pytest.fixture
def cache():
    return Mock(spec=PredictionCache)


@pytest.fixture
def item():
    return Mock(spec=LockedItem)


@pytest.fixture
def storage(item):
    storage = Mock(spec=PostgresPredictionStorage)
    storage.locked_item.return_value = nullcontext(item)
    return storage


@pytest.fixture
def prediction():
    return ItemPrediction(
        is_verified_seller=False, has_images=True, is_violation=False, from_catalog=True,
    )


async def test_cached_false_skips_db_and_model(storage, cache, prediction):
    model = AsyncMock()
    cache.get_item.return_value = prediction
    assert await PredictionRepository(storage, cache).predict(5, model) is False
    cache.get_item.assert_awaited_once_with(5)
    storage.locked_item.assert_not_called()
    model.predict.assert_not_awaited()


@pytest.mark.parametrize("persisted", [True, False])
async def test_prediction_cache_fill(storage, item, cache, valid_payload, prediction, persisted):
    ad = PredictionRequest(**valid_payload)
    cache.get_item.return_value = None
    item.load.return_value = (ad, prediction if persisted else None)
    model = AsyncMock()
    model.predict.return_value = False

    assert await PredictionRepository(storage, cache).predict(ad.item_id, model) is False

    storage.locked_item.assert_called_once_with(ad.item_id)
    item.load.assert_awaited_once_with(None)
    if persisted:
        model.predict.assert_not_awaited()
        item.save.assert_not_awaited()
        cache.delete_item.assert_not_awaited()
    else:
        model.predict.assert_awaited_once_with(ad)
        item.save.assert_awaited_once_with(prediction)
        cache.delete_item.assert_awaited_once_with(ad.item_id)
    cache.set_item.assert_awaited_once_with(ad.item_id, prediction)


@pytest.mark.parametrize("task_ids", [[], [3, 7]])
async def test_close_invalidates_item_and_all_tasks(storage, item, cache, task_ids):
    item.close.return_value = nullcontext(task_ids)
    assert await PredictionRepository(storage, cache).close(9) is True
    storage.locked_item.assert_called_once_with(9)
    item.close.assert_called_once_with()
    cache.delete_item.assert_awaited_once_with(9, task_ids)


async def test_unknown_item_preserves_cache(storage, item, cache):
    item.close.return_value = nullcontext(None)
    assert await PredictionRepository(storage, cache).close(9) is False
    cache.delete_item.assert_not_awaited()


@pytest.mark.parametrize("hit", [True, False])
async def test_task_cache_aside(hit, cache):
    result = ModerationResult(task_id=9, status="completed", is_violation=False, error_message=None)
    storage = Mock(spec=PostgresModerationStorage)
    storage.locked_result.return_value = nullcontext(result)
    cache.get_task.return_value = result if hit else None
    assert await ModerationTaskRepository(storage, cache).get_result(9) == result
    cache.get_task.assert_awaited_once_with(9)
    if hit:
        storage.locked_result.assert_not_called()
        cache.set_task.assert_not_awaited()
    else:
        storage.locked_result.assert_called_once_with(9)
        cache.set_task.assert_awaited_once_with(result)


@pytest.mark.parametrize("item_id,found,status", [(9, True, 204), (9, False, 404), (0, False, 400)])
def test_close_api(client, repository, item_id, found, status):
    repository.close.return_value = found
    assert client.post("/close", params={"item_id": item_id}).status_code == status
    if item_id > 0:
        repository.close.assert_awaited_once_with(item_id)
    else:
        repository.close.assert_not_awaited()
