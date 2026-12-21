from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg

from prediction_cache import PredictionCache
from repositories.advertisements import AdvertisementRepository
from schemas import ItemPrediction, PredictionRequest
from services.moderation import ModerationService


class PredictionRepository:
    def __init__(self, pool: asyncpg.Pool, cache: PredictionCache) -> None:
        self._pool = pool
        self._cache = cache

    @asynccontextmanager
    async def _locked_item(self, item_id: int) -> AsyncIterator[asyncpg.Connection]:
        # Keep the item locked across DB commit and cache fill so concurrent close
        # or recomputation cannot be followed by a stale fill. Hits need no lock.
        async with self._pool.acquire() as connection:
            key = str(item_id)
            await connection.execute("SELECT pg_advisory_lock(hashtextextended($1, 0))", key)
            try:
                yield connection
            finally:
                await connection.execute("SELECT pg_advisory_unlock(hashtextextended($1, 0))", key)

    async def predict(
        self, item_id: int, model: ModerationService, advertisement: PredictionRequest | None = None,
    ) -> bool | None:
        cached = await self._cache.get_item(item_id)
        if cached is not None:
            if advertisement is None and cached.from_catalog:
                return cached.is_violation
            if advertisement is not None and cached.matches(advertisement):
                return cached.is_violation

        from_catalog = advertisement is None
        async with self._locked_item(item_id) as connection:
            if from_catalog:
                advertisement = await AdvertisementRepository(connection).get_prediction_data(item_id)
                if advertisement is None:
                    return None
            elif await connection.fetchval(
                "SELECT is_closed FROM advertisements WHERE id = $1::numeric", item_id,
            ):
                return None

            row = await connection.fetchrow(
                "SELECT is_verified_seller, has_images, is_violation FROM item_predictions "
                "WHERE item_id = $1", item_id,
            )
            result = ItemPrediction(**dict(row), from_catalog=from_catalog) if row else None
            if result is None or not result.matches(advertisement):
                result = ItemPrediction(
                    is_verified_seller=advertisement.is_verified_seller,
                    has_images=advertisement.images_qty > 0,
                    is_violation=await model.predict(advertisement),
                    from_catalog=from_catalog,
                )
                # Invalidate first. If the DB write fails, the next reader reloads PostgreSQL.
                await self._cache.delete_item(item_id)
                await connection.execute(
                    """
                    INSERT INTO item_predictions (item_id, is_verified_seller, has_images, is_violation)
                    VALUES ($1, $2, $3, $4)
                    ON CONFLICT (item_id) DO UPDATE SET
                        is_verified_seller = EXCLUDED.is_verified_seller,
                        has_images = EXCLUDED.has_images, is_violation = EXCLUDED.is_violation
                    """,
                    item_id, result.is_verified_seller, result.has_images, result.is_violation,
                )
            await self._cache.set_item(item_id, result)
            return result.is_violation

    async def close(self, item_id: int) -> bool:
        async with self._locked_item(item_id) as connection, connection.transaction():
            closed = await connection.fetchval(
                "UPDATE advertisements SET is_closed = TRUE WHERE id = $1 RETURNING id", item_id,
            )
            if closed is None:
                return False
            tasks = await connection.fetch(
                "DELETE FROM moderation_results WHERE item_id = $1 RETURNING id", item_id,
            )
            await connection.execute("DELETE FROM item_predictions WHERE item_id = $1", item_id)
            await self._cache.delete_item(item_id, [task["id"] for task in tasks])
            return True
