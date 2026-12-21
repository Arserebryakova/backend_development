import logging
from contextlib import contextmanager

from pydantic import ValidationError
from redis.exceptions import RedisError

from observability.metrics import cache_requests

logger = logging.getLogger(__name__)


@contextmanager
def optional_cache():
    """Only wrap a cache operation, so a DB or model failure is never swallowed."""
    try:
        yield
    except (RedisError, OSError, ValidationError) as exc:
        cache_requests.labels("error").inc()
        logger.warning("Cache unavailable: %s", exc)
