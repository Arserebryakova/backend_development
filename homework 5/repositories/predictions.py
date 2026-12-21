from schemas import ItemPrediction, PredictionRequest
from services.moderation import ModerationService
from storage.predictions import PostgresPredictionStorage
from storage.redis import PredictionCache


class PredictionRepository:
    def __init__(self, storage: PostgresPredictionStorage, cache: PredictionCache) -> None:
        self._storage = storage
        self._cache = cache

    async def predict(
        self, item_id: int, model: ModerationService, advertisement: PredictionRequest | None = None,
    ) -> bool | None:
        cached = await self._cache.get_item(item_id)
        if cached is not None:
            if advertisement is None and cached.from_catalog:
                return cached.is_violation
            if advertisement is not None and cached.matches(advertisement):
                return cached.is_violation

        async with self._storage.locked_item(item_id) as item:
            loaded = await item.load(advertisement)
            if loaded is None:
                return None
            data, result = loaded
            if result is None or not result.matches(data):
                result = ItemPrediction(
                    is_verified_seller=data.is_verified_seller,
                    has_images=data.images_qty > 0,
                    is_violation=await model.predict(data),
                    from_catalog=advertisement is None,
                )
                await self._cache.delete_item(item_id)
                await item.save(result)
            await self._cache.set_item(item_id, result)
            return result.is_violation

    async def close(self, item_id: int) -> bool:
        async with self._storage.locked_item(item_id) as item, item.close() as task_ids:
            if task_ids is None:
                return False
            await self._cache.delete_item(item_id, task_ids)
            return True
