from observability.metrics import cache_requests
from observability.tracing import trace_id
from repositories.cache import optional_cache
from schemas import ModerationResult
from storage.moderation_tasks import PostgresModerationStorage
from storage.redis import PredictionCache


class ModerationTaskRepository:
    def __init__(self, storage: PostgresModerationStorage, cache: PredictionCache) -> None:
        self._storage = storage
        self._cache = cache

    async def enqueue(self, item_id: int) -> int | None:
        return await self._storage.enqueue(item_id, trace_id.get())

    async def get_result(self, task_id: int) -> ModerationResult | None:
        with optional_cache():
            cached = await self._cache.get_task(task_id)
            cache_requests.labels("hit" if cached else "miss").inc()
            if cached is not None:
                return cached

        result = await self._storage.get_result(task_id)
        if result is None:
            return None
        with optional_cache():
            await self._cache.set_task(result)

        # Пока шёл SET, воркер мог завершить задачу или /close мог удалить её.
        # Повторное чтение только на промахе заменяет удержание FOR SHARE во время Redis.
        current = await self._storage.get_result(task_id)
        if current != result:
            with optional_cache():
                await self._cache.delete_task(task_id)
        return current
