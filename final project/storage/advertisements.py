import asyncpg

from schemas import AdvertisementCreate


class AdvertisementStorage:
    def __init__(self, connection: asyncpg.Connection) -> None:
        self._connection = connection

    async def create(self, advertisement: AdvertisementCreate) -> asyncpg.Record:
        return await self._connection.fetchrow(
            """
            INSERT INTO advertisements
                (seller_id, name, description, category, images_qty)
            VALUES ($1, $2, $3, $4, $5)
            RETURNING id, seller_id, name, description, category, images_qty, is_closed
            """,
            advertisement.seller_id,
            advertisement.name,
            advertisement.description,
            advertisement.category,
            advertisement.images_qty,
        )

    async def get_prediction_data(self, item_id: int) -> asyncpg.Record | None:
        return await self._connection.fetchrow(
            """
            SELECT a.id AS item_id, a.seller_id, u.is_verified AS is_verified_seller,
                   a.name, a.description, a.category, a.images_qty
            FROM advertisements AS a
            JOIN users AS u ON u.id = a.seller_id
            WHERE a.id = $1 AND NOT a.is_closed
            """,
            item_id,
        )

    async def create_batch(self, seller_id: int, count: int) -> list[asyncpg.Record]:
        return await self._connection.fetch(
            """
            INSERT INTO advertisements (seller_id, name, description, category, images_qty)
            SELECT $1, 'Велосипед ' || n, 'Городской велосипед', 2, (n - 1) % 4
            FROM generate_series(1, $2::integer) AS n
            RETURNING id
            """,
            seller_id, count,
        )
