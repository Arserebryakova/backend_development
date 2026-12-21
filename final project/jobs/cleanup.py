import asyncio
import logging

from clients.postgres import acquire, create_pool
from observability.tracing import configure_logging, trace
from settings import Settings
from storage.maintenance import cleanup

logger = logging.getLogger(__name__)


async def run() -> None:
    configure_logging("cleanup")
    with trace(None):
        try:
            async with create_pool() as pool, acquire(pool) as connection:
                deleted = await cleanup(connection, Settings().retention_days)
        except Exception:
            logger.exception("Cleanup failed")
            raise
        if deleted is None:
            logger.info("Another instance holds the cleanup lock")
        else:
            logger.info("Deleted outbox=%d processed_events=%d", deleted["outbox"], deleted["processed_events"])


if __name__ == "__main__":
    asyncio.run(run())
