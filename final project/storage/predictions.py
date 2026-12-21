import asyncpg

from clients.postgres import acquire
from schemas import ItemPrediction, PredictionRequest
from storage.advertisements import AdvertisementStorage


class PostgresPredictionStorage:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    @staticmethod
    async def _closed(connection: asyncpg.Connection, item_id: int) -> bool:
        # /predict также принимает данные ещё не зарегистрированных объявлений.
        if item_id > 2**31 - 1:
            return False
        return bool(await connection.fetchval(
            "SELECT is_closed FROM advertisements WHERE id = $1 FOR SHARE", item_id,
        ))

    async def load(
        self, item_id: int, advertisement: PredictionRequest | None,
    ) -> tuple[PredictionRequest, ItemPrediction | None] | None:
        from_catalog = advertisement is None
        async with acquire(self._pool) as connection:
            if advertisement is None:
                row = await AdvertisementStorage(connection).get_prediction_data(item_id)
                if row is None:
                    return None
                advertisement = PredictionRequest(**dict(row))
            elif await self._closed(connection, item_id):
                return None

            row = await connection.fetchrow(
                "SELECT is_verified_seller, has_images, is_violation FROM item_predictions "
                "WHERE item_id = $1", item_id,
            )
        saved = ItemPrediction(**dict(row), from_catalog=from_catalog) if row else None
        return advertisement, saved

    async def save_if_open(self, item_id: int, result: ItemPrediction) -> bool:
        async with acquire(self._pool) as connection, connection.transaction():
            if await self._closed(connection, item_id):
                return False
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
        return True

    async def close(self, item_id: int) -> list[int] | None:
        async with acquire(self._pool) as connection, connection.transaction():
            closed = await connection.fetchval(
                "UPDATE advertisements SET is_closed = TRUE WHERE id = $1 RETURNING id", item_id,
            )
            if closed is None:
                return None
            tasks = await connection.fetch(
                "DELETE FROM moderation_results WHERE item_id = $1 RETURNING id", item_id,
            )
            await connection.execute("DELETE FROM item_predictions WHERE item_id = $1", item_id)
        return [task["id"] for task in tasks]
