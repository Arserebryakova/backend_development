from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from uuid import uuid4

import asyncpg

from moderation_events import REQUESTS_TOPIC, ModerationRequestEvent
from schemas import ModerationResult


class PostgresModerationStorage:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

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

    @asynccontextmanager
    async def locked_result(self, task_id: int) -> AsyncIterator[ModerationResult | None]:
        async with self._pool.acquire() as connection, connection.transaction():
            row = await connection.fetchrow(
                """
                SELECT id AS task_id, status, is_violation, error_message
                FROM moderation_results WHERE id = $1 FOR SHARE
                """,
                task_id,
            )
            yield ModerationResult(**dict(row)) if row is not None else None
