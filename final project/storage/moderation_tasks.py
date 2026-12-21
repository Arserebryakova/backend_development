from uuid import uuid4

import asyncpg

from clients.postgres import acquire
from moderation_events import REQUESTS_TOPIC, ModerationRequestEvent
from schemas import ModerationResult


class PostgresModerationStorage:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def enqueue(self, item_id: int, trace_id: str | None) -> int | None:
        async with acquire(self._pool) as connection, connection.transaction():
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
                INSERT INTO outbox (event_id, topic, key, payload, created_at, trace_id)
                VALUES ($1, $2, $3, $4, $5, $6)
                """,
                event.event_id,
                REQUESTS_TOPIC,
                str(item_id),
                event.model_dump_json(),
                event.created_at,
                trace_id or str(event.event_id),
            )
            return event.task_id

    async def get_result(self, task_id: int) -> ModerationResult | None:
        async with acquire(self._pool) as connection:
            row = await connection.fetchrow(
                """
                SELECT id AS task_id, status, is_violation, error_message
                FROM moderation_results WHERE id = $1
                """,
                task_id,
            )
        return ModerationResult(**dict(row)) if row else None
