import json
import logging
from datetime import datetime, timezone

from settings import LOG_DIR
from tracing import trace_id

AUDIT_PATH = LOG_DIR / "predictions.jsonl"
logger = logging.getLogger(__name__)


def write_prediction(item_id: int, is_violation: bool, endpoint: str) -> None:
    record = {
        "trace_id": trace_id.get(),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "item_id": item_id,
        "is_violation": is_violation,
        "endpoint": endpoint,
    }
    try:
        AUDIT_PATH.parent.mkdir(parents=True, exist_ok=True)
        with AUDIT_PATH.open("a", encoding="utf-8") as log:
            log.write(json.dumps(record) + "\n")
    except OSError:
        logger.exception("Could not write prediction audit log")
