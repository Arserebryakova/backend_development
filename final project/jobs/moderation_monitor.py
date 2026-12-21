import asyncio
import fcntl
from datetime import UTC, datetime

import asyncpg

from clients.postgres import database_url
from log_files import LOG_DIR, append_json_line
from observability.tracing import trace, trace_id
from storage.maintenance import queue_metrics

MONITOR_LOG_PATH = LOG_DIR / "moderation_monitor.log"
LOCK_PATH = LOG_DIR / "moderation_monitor.lock"
ALERT_THRESHOLD_SECONDS = 600


async def collect_metrics() -> dict:
    connection = await asyncpg.connect(database_url(), timeout=5, command_timeout=5)
    try:
        row = await queue_metrics(connection)
    finally:
        await connection.close()

    metrics = dict(row)
    oldest = max(metrics["oldest_pending_age_seconds"] or 0, metrics["oldest_unpublished_age_seconds"] or 0)
    return {
        **metrics,
        "alert": oldest > ALERT_THRESHOLD_SECONDS,
    }


async def run() -> None:
    LOCK_PATH.parent.mkdir(parents=True, exist_ok=True)
    with LOCK_PATH.open("a") as lock, trace(None):
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return

        try:
            result = {"ok": True, **await collect_metrics()}
        except (OSError, asyncpg.PostgresError, ValueError) as exc:
            result = {"ok": False, "error": str(exc) or type(exc).__name__}
        append_json_line(
            MONITOR_LOG_PATH, {"timestamp": datetime.now(UTC).isoformat(), "trace_id": trace_id.get(), **result}
        )


if __name__ == "__main__":
    asyncio.run(run())
