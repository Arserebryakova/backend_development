import asyncio
from collections.abc import Sequence

from redis.asyncio import Redis
from redis.exceptions import RedisError

from schemas import ItemPrediction, ModerationResult

# Десять минут покрывают повторные проверки одного объявления и ограничивают
# срок хранения невостребованных решений. Статус pending меняется гораздо чаще.
CACHE_TTL_SECONDS = 10 * 60
PENDING_TTL_SECONDS = 2


class PredictionCache:
    def __init__(self, client: Redis, prefix: str = "moderation:v1") -> None:
        self.client = client
        self.prefix = prefix
        self._stale: dict[str, asyncio.TimerHandle] = {}

    def _forget(self, key: str) -> None:
        timer = self._stale.pop(key, None)
        if timer is not None:
            timer.cancel()

    def _mark_stale(self, *keys: str) -> None:
        # Redis может восстановиться со старым снимком после закрытия или
        # пересчёта. Не читаем ключ до успешного удаления, перезаписи или TTL.
        loop = asyncio.get_running_loop()
        for key in keys:
            self._forget(key)
            self._stale[key] = loop.call_later(CACHE_TTL_SECONDS, self._forget, key)

    async def _delete(self, *keys: str) -> None:
        try:
            await self.client.delete(*keys)
        except (RedisError, OSError):
            self._mark_stale(*keys)
            raise
        for key in keys:
            self._forget(key)

    async def _set(self, key: str, data: str, ttl: int) -> None:
        try:
            await self.client.set(key, data, ex=ttl)
        except (RedisError, OSError):
            self._mark_stale(key)
            raise
        self._forget(key)

    async def _get(self, key: str) -> bytes | None:
        if key in self._stale:
            await self._delete(key)
            return None
        return await self.client.get(key)

    async def ping(self) -> bool:
        return await self.client.ping()

    async def get_item(self, item_id: int) -> ItemPrediction | None:
        value = await self._get(f"{self.prefix}:item:{item_id}")
        return ItemPrediction.model_validate_json(value) if value is not None else None

    async def set_item(self, item_id: int, result: ItemPrediction) -> None:
        await self._set(
            f"{self.prefix}:item:{item_id}", result.model_dump_json(), CACHE_TTL_SECONDS,
        )

    async def get_task(self, task_id: int) -> ModerationResult | None:
        value = await self._get(f"{self.prefix}:task:{task_id}")
        return ModerationResult.model_validate_json(value) if value is not None else None

    async def set_task(self, result: ModerationResult) -> None:
        ttl = PENDING_TTL_SECONDS if result.status == "pending" else CACHE_TTL_SECONDS
        await self._set(
            f"{self.prefix}:task:{result.task_id}", result.model_dump_json(), ttl,
        )

    async def delete_task(self, task_id: int) -> None:
        await self._delete(f"{self.prefix}:task:{task_id}")

    async def delete_item(self, item_id: int, task_ids: Sequence[int] = ()) -> None:
        await self._delete(
            f"{self.prefix}:item:{item_id}", *(f"{self.prefix}:task:{i}" for i in task_ids),
        )
