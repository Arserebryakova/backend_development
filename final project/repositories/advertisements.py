from schemas import Advertisement, AdvertisementCreate, PredictionRequest
from storage.advertisements import AdvertisementStorage


class AdvertisementRepository:
    def __init__(self, storage: AdvertisementStorage) -> None:
        self._storage = storage

    async def create(self, advertisement: AdvertisementCreate) -> Advertisement:
        return Advertisement(**dict(await self._storage.create(advertisement)))

    async def get_prediction_data(self, item_id: int) -> PredictionRequest | None:
        row = await self._storage.get_prediction_data(item_id)
        return PredictionRequest(**dict(row)) if row is not None else None

    async def create_batch(self, seller_id: int, count: int) -> list[int]:
        rows = await self._storage.create_batch(seller_id, count)
        return [row["id"] for row in rows]
