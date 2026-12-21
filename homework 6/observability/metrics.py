from prometheus_client import Counter, Gauge, Histogram

# На попадания в Redis обычно уходят миллисекунды. Для расчёта нужны
# границы около 300 мс (нагрузочный тест), таймаута 3 с и максимума 6 с.
BUCKETS = (
    0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.15, 0.2, 0.25,
    0.3, 0.35, 0.4, 0.5, 0.75, 1, 1.5, 2, 2.5, 3, 3.5, 4, 5, 6, 8, 10,
)

http_requests = Counter("http_requests_total", "HTTP responses", ["method", "path", "status"])
http_duration = Histogram(
    "http_request_duration_seconds", "Time until HTTP response", ["method", "path"], buckets=BUCKETS,
)
http_in_flight = Gauge("http_in_flight_requests", "Requests being served")
db_in_use = Gauge("db_pool_in_use", "Checked out PostgreSQL connections")
db_timeouts = Counter("db_pool_timeouts_total", "Pool acquisition timeouts")
predictions = Counter("model_predictions_total", "Model calls by outcome", ["result"])
prediction_duration = Histogram(
    "model_prediction_duration_seconds", "Model time without queueing", buckets=BUCKETS,
)
model_in_flight = Gauge("model_in_flight", "Active synchronous model calls")
rejected = Counter("model_rejected_total", "Model queue timeouts")
cache_requests = Counter("cache_requests_total", "Cache lookups and operation failures", ["result"])

# Record a baseline even if the first burst of errors fits between scrapes.
for status in ("200", "500", "503"):
    http_requests.labels("POST", "/simple_predict", status)
for outcome in ("violation", "ok", "error", "timeout"):
    predictions.labels(outcome)
for outcome in ("hit", "miss", "error"):
    cache_requests.labels(outcome)
