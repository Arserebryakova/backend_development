import os
from collections.abc import Sequence

from redis.asyncio import Redis

from schemas import ItemPrediction, ModerationResult


# Пользователь обычно повторяет запрос в течение нескольких минут. Десять минут
# покрывают это окно и ограничивают память для объявлений, к которым больше не обращаются.
CACHE_TTL_SECONDS = 10 * 60


def create_redis() -> Redis:
    return Redis.from_url(
        os.getenv("REDIS_URL", "redis://localhost:6379/0"),
        socket_connect_timeout=2, socket_timeout=2,
    )


class PredictionCache:
    def __init__(self, client: Redis, prefix: str = "moderation:v1") -> None:
        self.client = client
        self.prefix = prefix

    async def get_item(self, item_id: int) -> ItemPrediction | None:
        value = await self.client.get(f"{self.prefix}:item:{item_id}")
        return ItemPrediction.model_validate_json(value) if value is not None else None

    async def set_item(self, item_id: int, result: ItemPrediction) -> None:
        await self.client.set(
            f"{self.prefix}:item:{item_id}", result.model_dump_json(), ex=CACHE_TTL_SECONDS,
        )

    async def get_task(self, task_id: int) -> ModerationResult | None:
        value = await self.client.get(f"{self.prefix}:task:{task_id}")
        return ModerationResult.model_validate_json(value) if value is not None else None

    async def set_task(self, result: ModerationResult) -> None:
        await self.client.set(
            f"{self.prefix}:task:{result.task_id}", result.model_dump_json(), ex=CACHE_TTL_SECONDS,
        )

    async def delete_task(self, task_id: int) -> None:
        await self.client.delete(f"{self.prefix}:task:{task_id}")

    async def delete_item(self, item_id: int, task_ids: Sequence[int] = ()) -> None:
        await self.client.delete(
            f"{self.prefix}:item:{item_id}", *(f"{self.prefix}:task:{i}" for i in task_ids),
        )
