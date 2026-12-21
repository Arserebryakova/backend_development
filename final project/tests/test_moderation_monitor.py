import fcntl
import json
from unittest.mock import AsyncMock

import pytest

from jobs import moderation_monitor as monitor


@pytest.fixture
def paths(tmp_path, monkeypatch):
    log_path = tmp_path / "moderation_monitor.log"
    lock_path = tmp_path / "moderation_monitor.lock"
    monkeypatch.setattr(monitor, "MONITOR_LOG_PATH", log_path)
    monkeypatch.setattr(monitor, "LOCK_PATH", lock_path)
    return log_path, lock_path


async def test_monitor_reports_database_error(paths, monkeypatch):
    log_path, _ = paths
    monkeypatch.setattr(monitor, "collect_metrics", AsyncMock(side_effect=OSError("DB offline")))

    await monitor.run()

    entry = json.loads(log_path.read_text(encoding="utf-8"))
    assert entry.pop("timestamp")
    assert entry.pop("trace_id")
    assert entry == {"ok": False, "error": "DB offline"}


async def test_monitor_skips_already_locked_run(paths, monkeypatch):
    log_path, lock_path = paths
    collect = AsyncMock()
    monkeypatch.setattr(monitor, "collect_metrics", collect)

    with lock_path.open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        await monitor.run()

    collect.assert_not_awaited()
    assert not log_path.exists()


async def test_monitor_reports_old_unpublished_event(paths, monkeypatch):
    from unittest.mock import Mock

    metrics = {
        "pending_count": 0, "oldest_pending_age_seconds": None,
        "unpublished_count": 1, "oldest_unpublished_age_seconds": 601,
        "failed_last_hour": 0,
    }
    conn = Mock(fetchrow=AsyncMock(return_value=metrics), close=AsyncMock())
    monkeypatch.setattr(monitor.asyncpg, "connect", AsyncMock(return_value=conn))
    await monitor.run()
    entry = json.loads(paths[0].read_text())
    assert entry["ok"] and entry["alert"] and entry["trace_id"]
    conn.close.assert_awaited_once()
