from contextlib import asynccontextmanager

from asyncpg import Pool

from clients.postgres import acquire


async def backlog(pool: Pool):
    async with acquire(pool) as connection:
        row = await connection.fetchrow(
            """
            SELECT count(*) AS pending,
                   COALESCE(EXTRACT(EPOCH FROM clock_timestamp() - min(created_at)), 0) AS age
            FROM outbox WHERE published_at IS NULL
            """
        )
    return row


@asynccontextmanager
async def pending_batch(pool: Pool, limit: int):
    async with acquire(pool) as connection, connection.transaction():
        rows = await connection.fetch(
            """
            SELECT event_id, topic, key, payload::text AS payload, trace_id
            FROM outbox
            WHERE published_at IS NULL
            ORDER BY created_at, event_id
            LIMIT $1
            FOR UPDATE SKIP LOCKED
            """,
            limit,
        )
        yield rows
        if rows:
            await connection.execute(
                "UPDATE outbox SET published_at = clock_timestamp() WHERE event_id = ANY($1::uuid[])",
                [row["event_id"] for row in rows],
            )
