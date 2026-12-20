import json
import logging
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone

trace_id = ContextVar("trace_id", default="-")


@contextmanager
def trace_scope(value: str):
    token = trace_id.set(value)
    try:
        yield
    finally:
        trace_id.reset(token)


class JsonFormatter(logging.Formatter):
    def format(self, record):
        data = {
            "time": datetime.fromtimestamp(record.created, timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "trace_id": trace_id.get(),
            "message": record.getMessage(),
        }
        if record.exc_info:
            data["exception"] = self.formatException(record.exc_info)
        return json.dumps(data, ensure_ascii=False)


def configure_logging():
    logging.basicConfig(level=logging.INFO)
    formatter = JsonFormatter()
    for name in ("", "uvicorn", "uvicorn.error", "uvicorn.access"):
        for handler in logging.getLogger(name).handlers:
            handler.setFormatter(formatter)
