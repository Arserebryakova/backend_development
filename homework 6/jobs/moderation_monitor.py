import asyncio
import fcntl
from datetime import UTC, datetime

import asyncpg

from database import database_url
from log_files import LOG_DIR, append_json_line

MONITOR_LOG_PATH = LOG_DIR / "moderation_monitor.log"
LOCK_PATH = LOG_DIR / "moderation_monitor.lock"
ALERT_THRESHOLD_SECONDS = 600


async def collect_metrics() -> dict:
    connection = await asyncpg.connect(database_url(), timeout=5, command_timeout=5)
    try:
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
    finally:
        await connection.close()

    metrics = dict(row)
    oldest_pending = metrics["oldest_pending_age_seconds"]
    return {
        **metrics,
        "alert": oldest_pending is not None and oldest_pending > ALERT_THRESHOLD_SECONDS,
    }


async def run() -> None:
    LOCK_PATH.parent.mkdir(parents=True, exist_ok=True)
    with LOCK_PATH.open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return

        try:
            result = {"ok": True, **await collect_metrics()}
        except (OSError, asyncpg.PostgresError, ValueError) as exc:
            result = {"ok": False, "error": str(exc) or type(exc).__name__}
        append_json_line(
            MONITOR_LOG_PATH, {"timestamp": datetime.now(UTC).isoformat(), **result}
        )


if __name__ == "__main__":
    asyncio.run(run())
