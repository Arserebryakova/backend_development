from datetime import timedelta

import asyncpg

CLEANUP_LOCK = 65102941


async def cleanup(connection: asyncpg.Connection, days: int) -> dict[str, int] | None:
    if days < 1:
        raise ValueError("Retention must be at least one day")
    async with connection.transaction():
        if not await connection.fetchval("SELECT pg_try_advisory_xact_lock($1)", CLEANUP_LOCK):
            return None
        # Never discard pending deliveries, even if they were created long ago.
        row = await connection.fetchrow(
            """
            WITH sent AS (
                DELETE FROM outbox WHERE published_at < now() - $1::interval RETURNING 1
            ), processed AS (
                DELETE FROM processed_events
                WHERE processed_at < now() - $1::interval RETURNING 1
            )
            SELECT (SELECT count(*) FROM sent) AS outbox,
                   (SELECT count(*) FROM processed) AS processed_events
            """,
            timedelta(days=days),
        )
        return dict(row)


async def queue_metrics(connection: asyncpg.Connection) -> dict:
    row = await connection.fetchrow(
        """
        SELECT
            pending_count, oldest_pending_age_seconds,
            unpublished_count, oldest_unpublished_age_seconds,
            (SELECT count(*) FROM moderation_results
             WHERE status = 'failed' AND processed_at >= now() - INTERVAL '1 hour')
                AS failed_last_hour
        FROM (
            SELECT count(*) AS pending_count,
                   EXTRACT(EPOCH FROM now() - min(created_at))::double precision
                       AS oldest_pending_age_seconds
            FROM moderation_results
            WHERE status = 'pending'
        ) AS pending
        CROSS JOIN (
            SELECT count(*) AS unpublished_count,
                   EXTRACT(EPOCH FROM now() - min(created_at))::double precision
                       AS oldest_unpublished_age_seconds
            FROM outbox
            WHERE published_at IS NULL
        ) AS unpublished
        """
    )
    return dict(row)
