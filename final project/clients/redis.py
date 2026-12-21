from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff

from settings import Settings


def create_redis() -> Redis:
    return Redis.from_url(
        Settings().redis_url,
        socket_connect_timeout=0.15, socket_timeout=0.15,
        retry=Retry(NoBackoff(), 0),
    )
