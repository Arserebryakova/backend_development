import logging
from contextlib import nullcontext
from unittest.mock import AsyncMock, Mock

import pytest

from jobs import cleanup as job
from storage.maintenance import CLEANUP_LOCK, cleanup


async def test_busy_cleanup_lock_never_deletes_records():
    conn = Mock(transaction=Mock(return_value=nullcontext()), fetchval=AsyncMock(return_value=False))
    assert await cleanup(conn, 14) is None
    conn.fetchval.assert_awaited_once_with("SELECT pg_try_advisory_xact_lock($1)", CLEANUP_LOCK)
    conn.fetchrow.assert_not_called()


async def test_invalid_retention_never_touches_database():
    conn = Mock()
    with pytest.raises(ValueError):
        await cleanup(conn, 0)
    conn.transaction.assert_not_called()


@pytest.mark.parametrize("locked", [True, False])
async def test_cleanup_log(locked, monkeypatch, caplog):
    monkeypatch.setattr(job, "configure_logging", Mock())
    monkeypatch.setattr(job, "create_pool", lambda: nullcontext(Mock()))
    monkeypatch.setattr(job, "acquire", lambda pool: nullcontext(Mock()))
    record = None if locked else {"outbox": 3, "processed_events": 2}
    monkeypatch.setattr(job, "cleanup", AsyncMock(return_value=record))
    caplog.set_level(logging.INFO)
    await job.run()
    assert ("holds the cleanup lock" if locked else "outbox=3 processed_events=2") in caplog.text
