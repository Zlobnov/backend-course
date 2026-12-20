import logging
import sys
import time
from uuid import uuid4

from prometheus_client import Counter, Gauge, Histogram
from starlette.datastructures import Headers, MutableHeaders

from services.tracing import trace_scope

logger = logging.getLogger(__name__)
requests = Counter("http_requests_total", "HTTP responses", ["method", "path", "status"])
in_flight = Gauge("http_in_flight_requests", "Requests awaiting a response")
# Шаг 2–10 мс для кэша, отдельная граница SLO 350 мс, затем таймаут 3 с
# и верхняя граница задержки модели 6 с с запасом на обращения в БД.
duration = Histogram(
    "http_request_duration_seconds", "HTTP latency", ["method", "path"],
    buckets=(.002, .005, .01, .02, .05, .1, .15, .2, .25, .3, .35, .4, .5, 1, 2, 3, 4, 6, 8),
)
if sys.platform == "darwin":  # Стандартный ProcessCollector читает /proc под Linux.
    Gauge("process_cpu_seconds_total", "CPU time used by this process").set_function(time.process_time)


class RequestMetrics:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)

        request_id = Headers(scope=scope).get("X-Request-ID") or uuid4().hex
        scope.setdefault("state", {})["trace_id"] = request_id
        tracked = scope["path"] not in ("/metrics", "/health/live", "/health/ready")
        method = scope["method"]
        start = time.perf_counter()
        status = 500
        recorded = False

        def record():
            nonlocal recorded
            if recorded or not tracked:
                return
            recorded = True
            path = getattr(scope.get("route"), "path", "unmatched")
            in_flight.dec()
            requests.labels(method, path, str(status)).inc()
            duration.labels(method, path).observe(time.perf_counter() - start)
            logger.info("%s %s %s", method, path, status)

        async def send_response(message):
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
                MutableHeaders(scope=message)["X-Request-ID"] = request_id
            await send(message)
            # BackgroundTasks выполняются после отправки последнего байта.
            if message["type"] == "http.response.body" and not message.get("more_body"):
                record()

        with trace_scope(request_id):
            if tracked:
                in_flight.inc()
            try:
                await self.app(scope, receive, send_response)
            finally:
                record()
