from uuid import uuid4

import asyncpg

from moderation_events import REQUESTS_TOPIC, ModerationRequestEvent
from schemas import ModerationResult


class ModerationTaskRepository:
    def __init__(self, connection: asyncpg.Connection) -> None:
        self._connection = connection

    async def enqueue(self, item_id: int) -> int | None:
        async with self._connection.transaction():
            task = await self._connection.fetchrow(
                """
                INSERT INTO moderation_results (item_id)
                SELECT id FROM advertisements WHERE id = $1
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
            await self._connection.execute(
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
        row = await self._connection.fetchrow(
            """
            SELECT id AS task_id, status, is_violation, error_message
            FROM moderation_results
            WHERE id = $1
            """,
            task_id,
        )
        return ModerationResult(**dict(row)) if row is not None else None
