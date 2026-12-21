from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg

from schemas import ItemPrediction, PredictionRequest
from storage.advertisements import AdvertisementStorage


class LockedItem:
    def __init__(self, connection: asyncpg.Connection, item_id: int) -> None:
        self._connection = connection
        self._item_id = item_id

    async def load(
        self, advertisement: PredictionRequest | None,
    ) -> tuple[PredictionRequest, ItemPrediction | None] | None:
        from_catalog = advertisement is None
        if from_catalog:
            ads = AdvertisementStorage(self._connection)
            advertisement = await ads.get_prediction_data(self._item_id)
            if advertisement is None:
                return None
        elif await self._connection.fetchval(
            "SELECT is_closed FROM advertisements WHERE id = $1::numeric", self._item_id,
        ):
            return None
        row = await self._connection.fetchrow(
            "SELECT is_verified_seller, has_images, is_violation FROM item_predictions "
            "WHERE item_id = $1", self._item_id,
        )
        saved = ItemPrediction(**dict(row), from_catalog=from_catalog) if row else None
        return advertisement, saved

    async def save(self, result: ItemPrediction) -> None:
        await self._connection.execute(
            """
            INSERT INTO item_predictions (item_id, is_verified_seller, has_images, is_violation)
            VALUES ($1, $2, $3, $4)
            ON CONFLICT (item_id) DO UPDATE SET
                is_verified_seller = EXCLUDED.is_verified_seller,
                has_images = EXCLUDED.has_images, is_violation = EXCLUDED.is_violation
            """,
            self._item_id, result.is_verified_seller, result.has_images, result.is_violation,
        )

    @asynccontextmanager
    async def close(self) -> AsyncIterator[list[int] | None]:
        async with self._connection.transaction():
            closed = await self._connection.fetchval(
                "UPDATE advertisements SET is_closed = TRUE WHERE id = $1 RETURNING id",
                self._item_id,
            )
            if closed is None:
                yield None
                return
            tasks = await self._connection.fetch(
                "DELETE FROM moderation_results WHERE item_id = $1 RETURNING id", self._item_id,
            )
            await self._connection.execute(
                "DELETE FROM item_predictions WHERE item_id = $1", self._item_id,
            )
            yield [task["id"] for task in tasks]


class PostgresPredictionStorage:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    @asynccontextmanager
    async def locked_item(self, item_id: int) -> AsyncIterator[LockedItem]:
        # Keep the same session through commit and cache fill to serialize with close.
        async with self._pool.acquire() as connection:
            key = str(item_id)
            await connection.execute("SELECT pg_advisory_lock(hashtextextended($1, 0))", key)
            try:
                yield LockedItem(connection, item_id)
            finally:
                await connection.execute("SELECT pg_advisory_unlock(hashtextextended($1, 0))", key)
