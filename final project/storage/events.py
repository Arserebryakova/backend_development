import logging
from uuid import UUID

from asyncpg import Connection

from moderation_events import ModerationRequestEvent

logger = logging.getLogger(__name__)


async def claim_event(connection: Connection, event_id: UUID) -> bool:
    claimed = await connection.fetchval(
        """
        INSERT INTO processed_events (event_id) VALUES ($1)
        ON CONFLICT DO NOTHING
        RETURNING event_id
        """,
        event_id,
    )
    if claimed is None:
        logger.info("Skipping duplicate moderation event %s", event_id)
    return claimed is not None


async def lookup(connection: Connection, event: ModerationRequestEvent):
    task = await connection.fetchrow(
        """
        SELECT item_id, status, EXISTS (
            SELECT 1 FROM processed_events WHERE event_id = $2
        ) AS processed
        FROM moderation_results WHERE id = $1
        """,
        event.task_id, event.event_id,
    )
    closed = task is None and await connection.fetchval(
        "SELECT is_closed FROM advertisements WHERE id = $1", event.item_id,
    )
    return task, closed


async def complete(connection: Connection, event: ModerationRequestEvent, is_violation: bool) -> float | None:
    return await connection.fetchval(
        """
        UPDATE moderation_results
        SET status = 'completed', is_violation = $2, processed_at = clock_timestamp()
        WHERE id = $1 AND status = 'pending'
        RETURNING EXTRACT(EPOCH FROM processed_at - created_at)::double precision
        """,
        event.task_id, is_violation,
    )


async def fail(connection: Connection, task_id: int, error_message: str, item_id: int | None) -> float | None:
    return await connection.fetchval(
        """
        UPDATE moderation_results
        SET status = 'failed', error_message = $2, processed_at = clock_timestamp()
        WHERE id = $1 AND status = 'pending' AND ($3::integer IS NULL OR item_id = $3)
        RETURNING EXTRACT(EPOCH FROM processed_at - created_at)::double precision
        """,
        task_id,
        error_message,
        item_id,
    )
