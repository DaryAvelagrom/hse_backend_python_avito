from time import perf_counter

from prometheus_client import Counter, Gauge, Histogram

# Milliseconds for cached responses, dense buckets around the 300 ms load
# profile, then the timeout, full model delay and slower queued requests.
BUCKETS = (
    0.001,
    0.003,
    0.005,
    0.01,
    0.025,
    0.05,
    0.1,
    0.15,
    0.2,
    0.25,
    0.3,
    0.35,
    0.4,
    0.5,
    0.75,
    1,
    2,
    3,
    4,
    5,
    6,
    10,
)
requests = Counter("http_requests_total", "HTTP responses", ["method", "path", "status"])
duration = Histogram(
    "http_request_duration_seconds", "HTTP latency", ["method", "path"], buckets=BUCKETS
)
active = Gauge("http_in_flight_requests", "Active requests")
predictions = Counter("model_predictions_total", "Model outcomes", ["result"])
model_time = Histogram("model_prediction_duration_seconds", "Model latency", buckets=BUCKETS)
cache = Counter("cache_requests_total", "Cache outcomes", ["result"])
pool_used = Gauge("db_pool_used", "Checked out API connections")


async def monitor(request, call_next):
    if request.url.path in {"/metrics", "/health/live", "/health/ready"}:
        return await call_next(request)
    start = perf_counter()
    status = 500
    with active.track_inprogress():
        try:
            response = await call_next(request)
            status = response.status_code
            return response
        finally:
            path = getattr(request.scope.get("route"), "path", "unmatched")
            requests.labels(request.method, path, str(status)).inc()
            duration.labels(request.method, path).observe(perf_counter() - start)


model_in_flight = Gauge("model_in_flight", "Active synchronous model calls")
model_rejected = Counter("model_rejected_total", "Requests rejected by the model queue")
