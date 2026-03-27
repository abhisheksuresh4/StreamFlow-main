# API Reference

## Table of Contents

1. [Base URL and Conventions](#base-url-and-conventions)
2. [HTTP Endpoints](#http-endpoints)
   - [POST /events](#post-events)
   - [GET /health](#get-health)
   - [GET /metrics](#get-metrics)
   - [GET /stats](#get-stats)
   - [GET /analytics/results](#get-analyticsresults)
   - [GET /analytics/results/{rule}](#get-analyticsresultsrule)
   - [GET /analytics/time-series/{rule}/{aggregator}](#get-analyticstime-seriesruleaggregator)
   - [GET /analytics/top/{rule}/{aggregator}](#get-analyticstopruleaggregator)
3. [WebSocket Protocol](#websocket-protocol)
4. [Error Codes](#error-codes)
5. [Rate Limiting](#rate-limiting)
6. [Backpressure Behavior](#backpressure-behavior)

---

## Base URL and Conventions

```
http://localhost:8080
```

All request and response bodies use **JSON** (`Content-Type: application/json`).

Timestamps follow **RFC 3339** format: `2026-03-16T12:34:56.789Z`.

UUIDs are Version 4 strings: `xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx`.

---

## HTTP Endpoints

### POST /events

Ingest a single event into the platform.

**Request Headers**

| Header | Required | Value |
|--------|----------|-------|
| `Content-Type` | Yes | `application/json` |
| `X-Request-ID` | No | Client-provided trace ID (UUID). Auto-generated if absent. |

**Request Body**

```json
{
  "type": "user.signup",
  "stream_id": "users",
  "payload": {
    "user_id": "u-123",
    "email": "alice@example.com"
  }
}
```

| Field | Type | Required | Validation |
|-------|------|----------|------------|
| `type` | string | Yes | Alphanumeric characters, dots (`.`), and hyphens (`-`) only. Example: `user.signup`, `order.placed`, `system-alert`. |
| `stream_id` | string | Yes | Non-empty string. Names the target stream. Auto-created if `broker.auto_create = true`. |
| `payload` | object | Yes | Non-empty JSON object. Any key-value pairs are accepted. |

**Response 202 Accepted**

```json
{
  "id": "evt-3f2e1a4b-...",
  "status": "accepted",
  "request_id": "req-7c8d9e0f-..."
}
```

| Field | Type | Description |
|-------|------|-------------|
| `id` | string | Server-assigned event UUID prefixed with `evt-` |
| `status` | string | Always `"accepted"` |
| `request_id` | string | Echo of `X-Request-ID` header or auto-generated UUID |

**curl Example**

```bash
curl -s -X POST http://localhost:8080/events \
  -H "Content-Type: application/json" \
  -H "X-Request-ID: my-trace-001" \
  -d '{
    "type": "user.signup",
    "stream_id": "users",
    "payload": {"user_id": "u-123", "email": "alice@example.com"}
  }'
```

**Error Responses**

| Status | Cause |
|--------|-------|
| 400 Bad Request | Malformed JSON, missing required field, or invalid `type` format |
| 405 Method Not Allowed | Request method is not POST |
| 413 Request Entity Too Large | Body exceeds `server.max_request_size` (default 1 MB) |
| 415 Unsupported Media Type | `Content-Type` is not `application/json` |
| 429 Too Many Requests | Global or per-client rate limit exceeded |
| 503 Service Unavailable | Event channel full or load shedder rejected the event |

---

### GET /health

Basic liveness check for load balancers and Kubernetes probes.

**Request:** No parameters required.

**Response 200 OK**

```json
{
  "status": "healthy",
  "timestamp": 1742125696,
  "version": "1.0.0"
}
```

| Field | Type | Description |
|-------|------|-------------|
| `status` | string | Always `"healthy"` when the server is responding |
| `timestamp` | integer | Unix timestamp (seconds) |
| `version` | string | Platform version string |

**curl Example**

```bash
curl -s http://localhost:8080/health | jq .
```

---

### GET /metrics

Prometheus-compatible text format metrics. Intended for scraping by Prometheus or compatible collectors.

**Request:** No parameters required.

**Response 200 OK** — Prometheus text exposition format:

```
# HELP sp_broker_active_streams Number of active streams
# TYPE sp_broker_active_streams gauge
sp_broker_active_streams 3

# HELP sp_ingestion_events_accepted Events accepted by ingestion
# TYPE sp_ingestion_events_accepted gauge
sp_ingestion_events_accepted 15234

# HELP sp_processor_events_processed Total events processed by workers
# TYPE sp_processor_events_processed gauge
sp_processor_events_processed 15198
```

**Metric Prefix:** All metrics are prefixed with `sp_` (configurable via `metrics.collector.prefix`).

**Available Metric Groups:**

| Prefix | Description |
|--------|-------------|
| `sp_ingestion_*` | HTTP ingestion counters and latency histograms |
| `sp_broker_*` | Broker routing counts and stream buffer stats |
| `sp_processor_*` | Worker pool processing statistics |
| `sp_broadcaster_*` | Broadcaster delivery statistics |
| `sp_delivery_*` | Consumer counts and subscription counts |
| `sp_analytics_*` | Analytics engine event counts and rule stats |
| `sp_system_*` | Goroutine count, memory usage, GC stats |
| `sp_http_*` | HTTP request duration histograms |

---

### GET /stats

JSON-formatted platform statistics snapshot. Combines all metric groups into a structured response.

**Request:** No parameters required.

**Response 200 OK**

```json
{
  "timestamp": "2026-03-16T12:34:56Z",
  "uptime": "2h15m30s",
  "ingestion": {
    "events_total": 45231,
    "events_accepted": 44987,
    "events_rejected": 244,
    "request_latency_p50_ms": 1.2,
    "request_latency_p95_ms": 4.8,
    "request_latency_p99_ms": 12.1,
    "active_requests": 3
  },
  "broker": {
    "events_routed": 44987,
    "events_dropped": 0,
    "active_streams": 3,
    "streams": [
      {
        "id": "users",
        "event_count": 15234,
        "buffer_length": 12,
        "buffer_utilization": 0.012
      }
    ]
  },
  "processor": {
    "events_processed": 44987,
    "events_succeeded": 44952,
    "events_failed": 35,
    "events_filtered": 0,
    "active_workers": 12,
    "queue_depth": 0
  },
  "delivery": {
    "events_broadcast": 44952,
    "events_delivered": 44952,
    "events_dropped": 0,
    "active_consumers": 2,
    "active_subscriptions": 3
  },
  "system": {
    "goroutines": 42,
    "memory_alloc_mb": 18.4,
    "memory_total_alloc_mb": 312.7,
    "gc_runs": 28,
    "cpu_count": 8,
    "uptime_seconds": 8130.5
  }
}
```

---

### GET /analytics/results

Returns all current analytics results across all rules and windows.

**Request:** No parameters required.

**Response 200 OK**

```json
{
  "results": {
    "events_per_minute": {
      "windows": {
        "1m_sliding": {
          "groups": {
            "user.signup|users": {
              "event_count": 142,
              "events_per_second": 2.37
            }
          }
        }
      }
    }
  }
}
```

---

### GET /analytics/results/{rule}

Returns analytics results for a single named rule.

**Path Parameters**

| Parameter | Type | Description |
|-----------|------|-------------|
| `rule` | string | Rule name as defined in `analytics.rules[].name` |

**Response 200 OK** — Same structure as `/analytics/results` but scoped to the specified rule.

**Response 404 Not Found** — If the rule name does not exist.

**curl Example**

```bash
curl -s http://localhost:8080/analytics/results/events_per_minute | jq .
```

---

### GET /analytics/time-series/{rule}/{aggregator}

Returns time series data for a specific rule and aggregator combination, useful for charting.

**Path Parameters**

| Parameter | Type | Description |
|-----------|------|-------------|
| `rule` | string | Rule name |
| `aggregator` | string | Aggregator name as defined in `analytics.rules[].aggregators[].name` |

**Query Parameters**

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `window` | string | first configured window | Window name to query |
| `group` | string | (all groups) | Filter to a specific group key |

**Response 200 OK**

```json
{
  "rule": "events_per_minute",
  "aggregator": "event_count",
  "window": "1m_sliding",
  "series": [
    {"timestamp": "2026-03-16T12:33:00Z", "value": 87},
    {"timestamp": "2026-03-16T12:33:10Z", "value": 94},
    {"timestamp": "2026-03-16T12:33:20Z", "value": 102}
  ]
}
```

**curl Example**

```bash
curl -s "http://localhost:8080/analytics/time-series/events_per_minute/event_count?window=1m_sliding"
```

---

### GET /analytics/top/{rule}/{aggregator}

Returns the top-N groups ranked by the specified aggregator value.

**Path Parameters**

| Parameter | Type | Description |
|-----------|------|-------------|
| `rule` | string | Rule name |
| `aggregator` | string | Aggregator name to rank by |

**Query Parameters**

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `n` | integer | 10 | Number of top results to return |
| `window` | string | first configured window | Window name to query |

**Response 200 OK**

```json
{
  "rule": "order_revenue",
  "aggregator": "total_revenue",
  "window": "5m_sliding",
  "top": [
    {"group": "order.placed", "value": 48750.50, "rank": 1},
    {"group": "order.updated", "value": 12300.00, "rank": 2}
  ]
}
```

**curl Example**

```bash
curl -s "http://localhost:8080/analytics/top/order_revenue/total_revenue?n=5"
```

---

## WebSocket Protocol

### Connecting

```
GET ws://localhost:8080/ws?streams=users,orders HTTP/1.1
Upgrade: websocket
Connection: Upgrade
```

**Query Parameters**

| Parameter | Type | Description |
|-----------|------|-------------|
| `streams` | string | Comma-separated list of stream IDs to subscribe immediately. Omit to connect without subscriptions. |

**Example:** Subscribe to two streams on connect:

```bash
# Using wscat
wscat -c "ws://localhost:8080/ws?streams=users,orders"

# Using websocat
websocat ws://localhost:8080/ws?streams=users
```

### Welcome Message

Immediately after the WebSocket upgrade, the server sends a `connected` message:

```json
{
  "type": "connected",
  "id": "msg-uuid",
  "timestamp": "2026-03-16T12:34:56Z",
  "payload": {
    "consumer_id": "consumer-abc123",
    "message": "Connected to streaming platform",
    "subscriptions": ["users", "orders"]
  }
}
```

If initial subscriptions were provided, a `subscribed` confirmation follows immediately:

```json
{
  "type": "subscribed",
  "id": "msg-uuid",
  "timestamp": "2026-03-16T12:34:56Z",
  "payload": {
    "streams": ["users", "orders"],
    "action": "subscribed"
  }
}
```

### Client → Server Messages

**Subscribe to streams:**

```json
{
  "type": "subscribe",
  "payload": {
    "streams": ["payments", "notifications"]
  }
}
```

**Unsubscribe from streams:**

```json
{
  "type": "unsubscribe",
  "payload": {
    "streams": ["notifications"]
  }
}
```

**Ping (keepalive):**

```json
{
  "type": "ping"
}
```

### Server → Client Messages

**Event delivery:**

```json
{
  "type": "event",
  "id": "msg-uuid",
  "timestamp": "2026-03-16T12:34:56.789Z",
  "payload": {
    "stream_id": "users",
    "event_id": "evt-uuid",
    "event_type": "user.signup",
    "data": {
      "user_id": "u-123",
      "email": "alice@example.com",
      "processed_at": "2026-03-16T12:34:56.789Z",
      "processing_server": "server-hostname"
    },
    "timestamp": "2026-03-16T12:34:56.789Z"
  }
}
```

**Subscribe confirmation:**

```json
{
  "type": "subscribed",
  "id": "msg-uuid",
  "timestamp": "2026-03-16T12:34:56Z",
  "payload": {
    "streams": ["payments"],
    "action": "subscribed"
  }
}
```

**Unsubscribe confirmation:**

```json
{
  "type": "unsubscribed",
  "id": "msg-uuid",
  "timestamp": "2026-03-16T12:34:56Z",
  "payload": {
    "streams": ["notifications"],
    "action": "unsubscribed"
  }
}
```

**Pong response:**

```json
{
  "type": "pong",
  "id": "msg-uuid",
  "timestamp": "2026-03-16T12:34:56Z"
}
```

**Error notification:**

```json
{
  "type": "error",
  "id": "msg-uuid",
  "timestamp": "2026-03-16T12:34:56Z",
  "payload": {
    "code": 404,
    "message": "stream does not exist"
  }
}
```

### WebSocket Error Codes

| Code | Meaning |
|------|---------|
| 400 | Bad request (malformed message) |
| 401 | Unauthorized |
| 404 | Stream not found |
| 429 | Too many subscriptions |
| 500 | Internal server error |
| 503 | Service unavailable (max consumers reached) |

### Keepalive

The server sends WebSocket `ping` frames every `delivery.consumer.ping_interval` seconds (default 30 s). The client must respond with a `pong` frame within `delivery.consumer.pong_timeout` seconds (default 10 s) or the connection is closed. Most WebSocket client libraries handle ping/pong automatically at the protocol level.

Additionally, clients may send application-level `{"type":"ping"}` messages, which the server acknowledges with `{"type":"pong"}`.

---

## Error Codes

### HTTP Error Response Format

All error responses use this structure:

```json
{
  "error": "Service Unavailable",
  "message": "System overloaded, try again later"
}
```

| Field | Type | Description |
|-------|------|-------------|
| `error` | string | HTTP status text (e.g., `"Bad Request"`, `"Service Unavailable"`) |
| `message` | string | Human-readable explanation |

### HTTP Status Code Reference

| Code | Name | Platform Use |
|------|------|-------------|
| 200 | OK | Successful GET request |
| 202 | Accepted | Event successfully queued |
| 400 | Bad Request | Validation failure, malformed JSON |
| 404 | Not Found | Unknown route or analytics rule |
| 405 | Method Not Allowed | Wrong HTTP method |
| 413 | Request Entity Too Large | Body exceeds `max_request_size` |
| 415 | Unsupported Media Type | Missing `Content-Type: application/json` |
| 429 | Too Many Requests | Rate limit exceeded |
| 500 | Internal Server Error | Unhandled panic (recovered) |
| 503 | Service Unavailable | Buffer full, circuit breaker open, or load shed |

---

## Rate Limiting

The platform implements two independent rate limiting layers:

### Global Rate Limiter

Limits the total ingestion rate across all clients. Uses a token-bucket algorithm.

| Configuration Key | Default | Description |
|-------------------|---------|-------------|
| `backpressure.rate_limiter.rate` | 10000 | Tokens per second replenishment rate |
| `backpressure.rate_limiter.burst` | 1000 | Maximum burst size (token bucket capacity) |

When exceeded: HTTP 429, body `{"error":"Too Many Requests","message":"request rate exceeded"}`.

### Per-Client Rate Limiter

Each client IP address has its own token bucket.

| Configuration Key | Default | Description |
|-------------------|---------|-------------|
| `backpressure.client_rate_limiter.rate` | 1000 | Per-client tokens per second |
| `backpressure.client_rate_limiter.burst` | 100 | Per-client burst size |
| `backpressure.client_rate_limiter.max_clients` | 10000 | Maximum tracked client entries |

When exceeded: HTTP 429.

---

## Backpressure Behavior

### 503 Service Unavailable

The platform returns 503 in three scenarios:

1. **Event channel full** — The `ingestChan` channel is at capacity. This occurs when the broker or downstream components cannot keep up with the ingestion rate.

2. **Load shedder active** — System pressure is high enough to shed the event's priority class. Low-priority events (`debug.*`, `analytics.*`) are shed before high-priority events (`payment.*`, `system.*`).

3. **Maximum consumers reached** — The WebSocket connection limit (`delivery.consumer.max_consumers`) is reached. New WebSocket upgrade requests return 503.

### Retry Recommendations

When a client receives 503:

- **Exponential backoff:** Start with 100 ms, double on each retry, cap at 30 s.
- **Jitter:** Add random jitter (0–50% of delay) to avoid thundering herds.
- **Maximum retries:** After 5 consecutive 503 responses, log and alert.

Example retry logic:

```python
import time, random

def ingest_with_retry(event, max_retries=5):
    delay = 0.1
    for attempt in range(max_retries):
        resp = requests.post("http://localhost:8080/events", json=event)
        if resp.status_code == 202:
            return resp
        if resp.status_code == 503:
            jitter = random.uniform(0, delay * 0.5)
            time.sleep(delay + jitter)
            delay = min(delay * 2, 30.0)
        else:
            raise Exception(f"Non-retryable error: {resp.status_code}")
    raise Exception("Max retries exceeded")
```
