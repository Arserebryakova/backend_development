import asyncio
from typing import Protocol
from weakref import WeakValueDictionary

from observability.metrics import cache_requests
from repositories.cache import optional_cache
from schemas import ItemPrediction, PredictionRequest
from storage.predictions import PostgresPredictionStorage
from storage.redis import PredictionCache

# Репозитории создаются на каждый запрос, а блокировки общие для процесса API.
_locks: WeakValueDictionary[int, asyncio.Lock] = WeakValueDictionary()


def item_lock(item_id: int) -> asyncio.Lock:
    return _locks.setdefault(item_id, asyncio.Lock())


class Predictor(Protocol):
    async def predict(self, advertisement: PredictionRequest) -> bool: ...


class PredictionRepository:
    def __init__(self, storage: PostgresPredictionStorage, cache: PredictionCache) -> None:
        self._storage = storage
        self._cache = cache

    async def predict(
        self, item_id: int, model: Predictor, advertisement: PredictionRequest | None = None,
    ) -> bool | None:
        from_catalog = advertisement is None
        with optional_cache():
            cached = await self._cache.get_item(item_id)
            if cached and (cached.from_catalog if from_catalog else cached.matches(advertisement)):
                cache_requests.labels("hit").inc()
                return cached.is_violation
            cache_requests.labels("miss").inc()

        # Согласуем заполнение кэша из БД с /close, но не блокируем закрытие на время модели.
        async with item_lock(item_id):
            data = await self._storage.load(item_id, advertisement)
            if data is None:
                return None
            advertisement, saved = data
            if saved is not None and saved.matches(advertisement):
                with optional_cache():
                    await self._cache.set_item(item_id, saved)
                return saved.is_violation

        result = ItemPrediction(
            is_verified_seller=advertisement.is_verified_seller,
            has_images=advertisement.images_qty > 0,
            is_violation=await model.predict(advertisement),
            from_catalog=from_catalog,
        )
        async with item_lock(item_id):
            if not await self._storage.save_if_open(item_id, result):
                return None
            with optional_cache():
                await self._cache.set_item(item_id, result)
        return result.is_violation

    async def close(self, item_id: int) -> bool:
        async with item_lock(item_id):
            task_ids = await self._storage.close(item_id)
            if task_ids is None:
                return False
            with optional_cache():
                await self._cache.delete_item(item_id, task_ids)
            return True
