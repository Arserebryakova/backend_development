import asyncpg
import pytest

from storage.maintenance import CLEANUP_LOCK, cleanup

pytestmark = pytest.mark.integration


async def test_cleanup_keeps_unpublished_and_recent_rows(db_connection):
    await db_connection.execute("""
        INSERT INTO outbox (event_id, topic, key, payload, created_at, published_at)
        VALUES
          (gen_random_uuid(),'test','old','{}',now()-interval '30 days',now()-interval '15 days'),
          (gen_random_uuid(),'test','new','{}',now()-interval '30 days',now()),
          (gen_random_uuid(),'test','pending','{}',now()-interval '30 days',NULL);
        INSERT INTO processed_events (event_id, processed_at)
        VALUES (gen_random_uuid(),now()-interval '15 days'), (gen_random_uuid(),now());
    """)
    assert await cleanup(db_connection, 14) == {"outbox": 1, "processed_events": 1}
    keys = await db_connection.fetch("SELECT key FROM outbox ORDER BY key")
    assert [row["key"] for row in keys] == ["new", "pending"]
    assert await db_connection.fetchval("SELECT count(*) FROM processed_events") == 1
    assert await cleanup(db_connection, 14) == {"outbox": 0, "processed_events": 0}


async def test_only_one_cleanup_runs_across_connections(db_connection, test_database_url):
    other = await asyncpg.connect(test_database_url)
    try:
        async with other.transaction():
            await other.execute("SELECT pg_advisory_xact_lock($1)", CLEANUP_LOCK)
            assert await cleanup(db_connection, 14) is None
        assert await cleanup(db_connection, 14) is not None
    finally:
        await other.close()
