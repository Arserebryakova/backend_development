import logging
from datetime import UTC, datetime

from log_files import LOG_DIR, append_json_line
from observability.tracing import trace_id

logger = logging.getLogger(__name__)
AUDIT_LOG_PATH = LOG_DIR / "predictions.jsonl"


def audit_prediction(item_id: int, is_violation: bool, endpoint: str) -> None:
    try:
        append_json_line(
            AUDIT_LOG_PATH,
            {
                "trace_id": trace_id.get(),
                "timestamp": datetime.now(UTC).isoformat(),
                "item_id": item_id,
                "is_violation": is_violation,
                "endpoint": endpoint,
            },
        )
    except OSError:
        logger.exception("Could not write prediction audit for item %s", item_id)
