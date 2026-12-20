import json
import logging
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
from uuid import uuid4

from starlette.datastructures import Headers, MutableHeaders

from settings import LOG_DIR

trace_id = ContextVar("trace_id", default=None)


@contextmanager
def trace(value=None):
    if not value or not value.isascii() or not value.isprintable():
        value = uuid4().hex
    token = trace_id.set(value)
    try:
        yield value
    finally:
        trace_id.reset(token)


class RequestTrace:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        with trace(Headers(scope=scope).get("x-request-id")) as value:
            scope.setdefault("state", {})["trace_id"] = value

            async def respond(message):
                if message["type"] == "http.response.start":
                    MutableHeaders(scope=message)["X-Request-ID"] = value
                    logging.getLogger("api").info(
                        "%s %s %s", scope["method"], scope["path"], message["status"]
                    )
                await send(message)

            await self.app(scope, receive, respond)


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


@contextmanager
def json_logs(process):
    LOG_DIR.mkdir(exist_ok=True)
    root = logging.getLogger()
    level = root.level
    handler = logging.FileHandler(LOG_DIR / f"{process}.jsonl", encoding="utf-8")
    handler.setFormatter(JsonFormatter())
    root.addHandler(handler)
    root.setLevel(logging.INFO)
    try:
        yield
    finally:
        root.removeHandler(handler)
        root.setLevel(level)
        handler.close()
