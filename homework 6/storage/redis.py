import asyncio
import os
from collections.abc import Sequence

from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.exceptions import RedisError

from schemas import ItemPrediction, ModerationResult

# Десять минут покрывают повторные проверки одного объявления и ограничивают
# срок хранения невостребованных решений. Статус pending меняется гораздо чаще.
CACHE_TTL_SECONDS = 10 * 60
PENDING_TTL_SECONDS = 2


def create_redis() -> Redis:
    return Redis.from_url(
        os.getenv("REDIS_URL", "redis://localhost:6379/0"),
        socket_connect_timeout=0.15, socket_timeout=0.15,
        retry=Retry(NoBackoff(), 0),
    )


class PredictionCache:
    def __init__(self, client: Redis, prefix: str = "moderation:v1") -> None:
        self.client = client
        self.prefix = prefix
        self._failed_deletes: set[str] = set()

    async def _delete(self, *keys: str) -> None:
        try:
            await self.client.delete(*keys)
        except (RedisError, OSError):
            # Redis может восстановиться со старым снимком после /close.
            # Не читаем такие ключи, пока не удалось удалить их или не истёк TTL.
            loop = asyncio.get_running_loop()
            for key in keys:
                if key not in self._failed_deletes:
                    self._failed_deletes.add(key)
                    loop.call_later(CACHE_TTL_SECONDS, self._failed_deletes.discard, key)
            raise
        self._failed_deletes.difference_update(keys)

    async def _get(self, key: str) -> bytes | None:
        if key in self._failed_deletes:
            await self._delete(key)
            return None
        return await self.client.get(key)

    async def ping(self) -> bool:
        return await self.client.ping()

    async def get_item(self, item_id: int) -> ItemPrediction | None:
        value = await self._get(f"{self.prefix}:item:{item_id}")
        return ItemPrediction.model_validate_json(value) if value is not None else None

    async def set_item(self, item_id: int, result: ItemPrediction) -> None:
        await self.client.set(
            f"{self.prefix}:item:{item_id}", result.model_dump_json(), ex=CACHE_TTL_SECONDS,
        )

    async def get_task(self, task_id: int) -> ModerationResult | None:
        value = await self._get(f"{self.prefix}:task:{task_id}")
        return ModerationResult.model_validate_json(value) if value is not None else None

    async def set_task(self, result: ModerationResult) -> None:
        ttl = PENDING_TTL_SECONDS if result.status == "pending" else CACHE_TTL_SECONDS
        await self.client.set(
            f"{self.prefix}:task:{result.task_id}", result.model_dump_json(), ex=ttl,
        )

    async def delete_task(self, task_id: int) -> None:
        await self._delete(f"{self.prefix}:task:{task_id}")

    async def delete_item(self, item_id: int, task_ids: Sequence[int] = ()) -> None:
        await self._delete(
            f"{self.prefix}:item:{item_id}", *(f"{self.prefix}:task:{i}" for i in task_ids),
        )
