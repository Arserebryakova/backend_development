from schemas import ModerationResult
from storage.moderation_tasks import PostgresModerationStorage
from storage.redis import PredictionCache


class ModerationTaskRepository:
    def __init__(self, storage: PostgresModerationStorage, cache: PredictionCache) -> None:
        self._storage = storage
        self._cache = cache

    async def enqueue(self, item_id: int) -> int | None:
        return await self._storage.enqueue(item_id)

    async def get_result(self, task_id: int) -> ModerationResult | None:
        cached = await self._cache.get_task(task_id)
        if cached is not None:
            return cached
        # The worker must invalidate after the cache fill, never before it.
        async with self._storage.locked_result(task_id) as result:
            if result is not None:
                await self._cache.set_task(result)
            return result
