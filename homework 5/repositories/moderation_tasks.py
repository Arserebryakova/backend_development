from uuid import uuid4

import asyncpg

from moderation_events import REQUESTS_TOPIC, ModerationRequestEvent
from prediction_cache import PredictionCache
from schemas import ModerationResult


class ModerationTaskRepository:
    def __init__(self, pool: asyncpg.Pool, cache: PredictionCache) -> None:
        self._pool = pool
        self._cache = cache

    async def enqueue(self, item_id: int) -> int | None:
        async with self._pool.acquire() as connection, connection.transaction():
            task = await connection.fetchrow(
                """
                INSERT INTO moderation_results (item_id)
                SELECT id FROM advertisements WHERE id = $1 AND NOT is_closed FOR SHARE
                RETURNING id, created_at
                """,
                item_id,
            )
            if task is None:
                return None

            event = ModerationRequestEvent(
                event_id=uuid4(),
                task_id=task["id"],
                item_id=item_id,
                created_at=task["created_at"],
            )
            await connection.execute(
                """
                INSERT INTO outbox (event_id, topic, key, payload, created_at)
                VALUES ($1, $2, $3, $4, $5)
                """,
                event.event_id,
                REQUESTS_TOPIC,
                str(item_id),
                event.model_dump_json(),
                event.created_at,
            )
            return event.task_id

    async def get_result(self, task_id: int) -> ModerationResult | None:
        cached = await self._cache.get_task(task_id)
        if cached is not None:
            return cached
        async with self._pool.acquire() as connection, connection.transaction():
            # A writer must wait until the cache fill completes before invalidating.
            row = await connection.fetchrow(
                """
                SELECT id AS task_id, status, is_violation, error_message
                FROM moderation_results WHERE id = $1 FOR SHARE
                """,
                task_id,
            )
            if row is None:
                return None
            result = ModerationResult(**dict(row))
            await self._cache.set_task(result)
            return result
