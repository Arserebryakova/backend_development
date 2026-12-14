from unittest.mock import AsyncMock, MagicMock, Mock

import pytest

from prediction_cache import PredictionCache
from repositories.moderation_tasks import ModerationTaskRepository
from repositories.predictions import PredictionRepository
from schemas import ItemPrediction, ModerationResult


async def test_cached_false_skips_db_and_model():
    pool, model = Mock(), AsyncMock()
    cache = Mock(spec=PredictionCache)
    cache.get_item.return_value = ItemPrediction(
        is_verified_seller=True, has_images=False, is_violation=False, from_catalog=True,
    )
    assert await PredictionRepository(pool, cache).predict(5, model) is False
    cache.get_item.assert_awaited_once_with(5)
    pool.acquire.assert_not_called()
    model.predict.assert_not_awaited()


@pytest.mark.parametrize("hit", [True, False])
async def test_task_cache_aside(hit):
    result = ModerationResult(task_id=9, status="completed", is_violation=False, error_message=None)
    pool, connection, cache = MagicMock(), MagicMock(), Mock(spec=PredictionCache)
    pool.acquire.return_value.__aenter__.return_value = connection
    connection.fetchrow = AsyncMock(return_value=result.model_dump())
    cache.get_task.return_value = result if hit else None
    assert await ModerationTaskRepository(pool, cache).get_result(9) == result
    cache.get_task.assert_awaited_once_with(9)
    if hit:
        pool.acquire.assert_not_called()
        cache.set_task.assert_not_awaited()
    else:
        assert connection.fetchrow.await_args.args[1] == 9
        cache.set_task.assert_awaited_once_with(result)


@pytest.mark.parametrize("item_id,found,status", [(9, True, 204), (9, False, 404), (0, False, 400)])
def test_close_api(client, repository, item_id, found, status):
    repository.close.return_value = found
    assert client.post("/close", params={"item_id": item_id}).status_code == status
    if item_id > 0:
        repository.close.assert_awaited_once_with(item_id)
    else:
        repository.close.assert_not_awaited()
