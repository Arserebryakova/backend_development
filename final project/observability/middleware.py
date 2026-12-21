import logging
from time import perf_counter

from starlette.datastructures import Headers, MutableHeaders
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from observability import metrics
from observability.tracing import trace

logger = logging.getLogger(__name__)
EXCLUDED = {"/metrics", "/health/live", "/health/ready"}


class RequestMiddleware:
    def __init__(self, app: ASGIApp):
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        method = scope["method"]
        tracked = scope["path"] not in EXCLUDED
        started = perf_counter()
        status = None
        finished = None
        if tracked:
            metrics.http_in_flight.inc()

        with trace(Headers(scope=scope).get("x-request-id")) as request_id:
            async def send_response(message: Message) -> None:
                nonlocal status, finished
                if message["type"] == "http.response.start":
                    status = message["status"]
                    MutableHeaders(scope=message)["X-Request-ID"] = request_id
                await send(message)
                # The audit runs after the response, outside the user's latency.
                if message["type"] == "http.response.body" and not message.get("more_body"):
                    finished = perf_counter()

            try:
                await self.app(scope, receive, send_response)
            except Exception:
                logger.exception("Unhandled error for %s %s", method, scope["path"])
                if status is not None:
                    raise
                response = JSONResponse({"detail": "Internal server error"}, status_code=500)
                await response(scope, receive, send_response)
            finally:
                if tracked:
                    # FastAPI resolves the template only during routing.
                    path = getattr(scope.get("route"), "path", "unmatched")
                    metrics.http_in_flight.dec()
                    metrics.http_requests.labels(method, path, str(status or 500)).inc()
                    metrics.http_duration.labels(method, path).observe((finished or perf_counter()) - started)
                    logger.info("%s %s %s", method, path, status or 500)
