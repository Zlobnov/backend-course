import json
import logging
from datetime import datetime, timezone
from pathlib import Path

from services.tracing import trace_id

AUDIT_PATH = Path("logs/predictions.jsonl")
logger = logging.getLogger(__name__)


def audit_prediction(item_id: int, is_violation: bool, endpoint: str) -> None:
    record = {
        "trace_id": trace_id.get(),
        "time": datetime.now(timezone.utc).isoformat(),
        "item_id": item_id, "is_violation": is_violation, "endpoint": endpoint,
    }
    try:
        AUDIT_PATH.parent.mkdir(parents=True, exist_ok=True)
        with AUDIT_PATH.open("a", encoding="utf-8") as log:
            log.write(json.dumps(record) + "\n")
    except OSError:
        logger.exception("Не удалось записать аудит %s для объявления %s", endpoint, item_id)
