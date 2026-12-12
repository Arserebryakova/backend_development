from unittest.mock import AsyncMock, Mock

import pytest

from jobs import moderation_monitor as monitor

pytestmark = pytest.mark.integration


async def test_monitor_aggregates_queue_metrics(db_connection, monkeypatch):
    connection = Mock(fetchrow=db_connection.fetchrow, close=AsyncMock())
    monkeypatch.setattr(monitor.asyncpg, "connect", AsyncMock(return_value=connection))
    empty = await monitor.collect_metrics()
    assert empty == {
        "pending_count": 0,
        "oldest_pending_age_seconds": None,
        "unpublished_count": 0,
        "oldest_unpublished_age_seconds": None,
        "failed_last_hour": 0,
        "alert": False,
    }

    await db_connection.execute(
        """
        INSERT INTO moderation_results (item_id, status, created_at, processed_at, error_message)
        VALUES
            (1, 'pending', now() - INTERVAL '601 sec', NULL, NULL),
            (2, 'pending', now() - INTERVAL '60 sec', NULL, NULL),
            (1, 'failed', now() - INTERVAL '10 min', now() - INTERVAL '9 min', 'error'),
            (2, 'failed', now() - INTERVAL '2 hour', now() - INTERVAL '2 hour', 'old error');

        INSERT INTO outbox (event_id, topic, key, payload, created_at, published_at)
        VALUES
            (gen_random_uuid(), 'moderation.requests', '1', '{}', now() - INTERVAL '700 sec', NULL),
            (gen_random_uuid(), 'moderation.requests', '2', '{}', now() - INTERVAL '2 hour', now());
        """
    )

    assert await monitor.collect_metrics() == {
        "pending_count": 2,
        "oldest_pending_age_seconds": 601.0,
        "unpublished_count": 1,
        "oldest_unpublished_age_seconds": 700.0,
        "failed_last_hour": 1,
        "alert": True,
    }
