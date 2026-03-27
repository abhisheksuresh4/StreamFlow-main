# Configuration Reference

## Table of Contents

1. [Overview](#overview)
2. [Configuration File](#configuration-file)
3. [Server Configuration](#server-configuration)
4. [Broker Configuration](#broker-configuration)
5. [Worker Configuration](#worker-configuration)
6. [Delivery Configuration](#delivery-configuration)
7. [Metrics Configuration](#metrics-configuration)
8. [Backpressure Configuration](#backpressure-configuration)
9. [Analytics Configuration](#analytics-configuration)
10. [Shutdown Configuration](#shutdown-configuration)
11. [Logging Configuration](#logging-configuration)

---

## Overview

Configuration is loaded from a YAML file at startup via `config.Load(path)`. The default path is `configs/config.yaml`. All values have safe defaults; override only what you need.

---

## Configuration File

```yaml
# configs/config.yaml — minimal production example
server:
  port: 8080
broker:
  buffer_size: 10000
  max_streams: 100
workers:
  pool_size: 4
logging:
  level: info
  format: json
```

---

## Server Configuration

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `server.port` | int | `8080` | HTTP listen port (1–65535) |
| `server.read_timeout` | int | `10` | Read timeout in seconds |
| `server.write_timeout` | int | `10` | Write timeout in seconds |
| `server.max_request_size` | int | `1048576` | Max request body in bytes (1 MB) |

---

## Broker Configuration

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `broker.buffer_size` | int | `1000` | Main event channel buffer size |
| `broker.max_streams` | int | `100` | Maximum concurrent streams |
| `broker.default_stream_id` | string | `"default"` | Stream ID when none specified |
| `broker.auto_create` | bool | `true` | Auto-create streams on first event |

---

## Worker Configuration

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `workers.pool_size` | int | `4` | Workers per stream |
| `workers.queue_size` | int | `100` | Per-worker queue buffer |

---

## Delivery Configuration

### WebSocket

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `delivery.websocket.read_buffer_size` | int | `1024` | WS read buffer bytes |
| `delivery.websocket.write_buffer_size` | int | `1024` | WS write buffer bytes |
| `delivery.websocket.allowed_origins` | []string | `["*"]` | CORS allowed origins |
| `delivery.websocket.allow_all_origins` | bool | `true` | Bypass origin check |
| `delivery.websocket.handshake_timeout` | int | `10` | Handshake timeout (seconds) |

### Consumer Manager

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `delivery.consumer.max_consumers` | int | `100` | Max WebSocket clients |
| `delivery.consumer.stale_timeout` | int | `60` | Stale consumer timeout (seconds) |
| `delivery.consumer.cleanup_interval` | int | `30` | Cleanup check interval (seconds) |
| `delivery.consumer.send_buffer_size` | int | `256` | Per-consumer send buffer |
| `delivery.consumer.write_timeout` | int | `10` | Write timeout (seconds) |
| `delivery.consumer.read_timeout` | int | `60` | Read timeout (seconds) |
| `delivery.consumer.ping_interval` | int | `25` | Ping interval (seconds) |
| `delivery.consumer.pong_timeout` | int | `10` | Pong wait timeout (seconds) |
| `delivery.consumer.max_message_size` | int | `65536` | Max inbound message (bytes) |

### Broadcaster

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `delivery.broadcaster.delivery_timeout` | int | `5` | Delivery timeout (seconds) |
| `delivery.broadcaster.max_retries` | int | `3` | Max delivery retries |
| `delivery.broadcaster.retry_delay` | int | `1` | Retry delay (seconds) |
| `delivery.broadcaster.drop_on_full` | bool | `true` | Drop when consumer buffer full |
| `delivery.broadcaster.stats_interval` | int | `10` | Stats log interval (seconds) |

---

## Metrics Configuration

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `metrics.enabled` | bool | `true` | Enable metrics subsystem |

### Collector

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `metrics.collector.enabled` | bool | `true` | Enable periodic collection |
| `metrics.collector.collect_interval_ms` | int | `5000` | Collection interval (ms) |
| `metrics.collector.prefix` | string | `"streaming"` | Metric name prefix |
| `metrics.collector.history_size` | int | `60` | Snapshot ring buffer size |
| `metrics.collector.enable_system_metrics` | bool | `true` | Collect goroutine/memory stats |

### Reporter

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `metrics.reporter.enabled` | bool | `true` | Enable log reporter |
| `metrics.reporter.interval_seconds` | int | `10` | Report interval (seconds) |
| `metrics.reporter.include_streams` | bool | `true` | Include stream stats in report |
| `metrics.reporter.include_consumers` | bool | `true` | Include consumer stats |
| `metrics.reporter.include_system` | bool | `true` | Include system stats |

### Health

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `metrics.health.check_timeout_ms` | int | `5000` | Health check timeout (ms) |
| `metrics.health.memory_threshold_mb` | int | `512` | Memory health threshold (MB) |
| `metrics.health.goroutine_threshold` | int | `10000` | Goroutine count threshold |

### Exporter

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `metrics.exporter.path` | string | `"/metrics"` | Prometheus endpoint path |
| `metrics.exporter.stats_path` | string | `"/stats"` | JSON stats endpoint path |
| `metrics.exporter.health_path` | string | `"/health"` | Health endpoint path |

---

## Backpressure Configuration

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `backpressure.enabled` | bool | `true` | Enable backpressure |
| `backpressure.strategy` | string | `"adaptive"` | Strategy: `block`, `drop_oldest`, `drop_newest`, `reject`, `adaptive` |
| `backpressure.max_buffer_percent` | float | `0.80` | Max buffer fill before action |
| `backpressure.check_interval_ms` | int | `1000` | Monitor check interval (ms) |
| `backpressure.block_timeout_ms` | int | `5000` | Block strategy timeout (ms) |

### Thresholds

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `backpressure.thresholds.low` | float | `0.50` | Low pressure threshold |
| `backpressure.thresholds.medium` | float | `0.70` | Medium pressure threshold |
| `backpressure.thresholds.high` | float | `0.80` | High pressure threshold |
| `backpressure.thresholds.critical` | float | `0.95` | Critical pressure threshold |

### Circuit Breaker

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `backpressure.circuit_breaker.failure_threshold` | int | `5` | Failures to open circuit |
| `backpressure.circuit_breaker.success_threshold` | int | `3` | Successes to close circuit |
| `backpressure.circuit_breaker.timeout_seconds` | int | `30` | Half-open timeout |
| `backpressure.circuit_breaker.half_open_max_requests` | int | `3` | Max half-open probes |

### Rate Limiter

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `backpressure.rate_limiter.enabled` | bool | `true` | Enable global rate limiter |
| `backpressure.rate_limiter.rate` | float | `10000` | Tokens per second |
| `backpressure.rate_limiter.burst` | int | `1000` | Max burst size |

### Load Shedder

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `backpressure.load_shedder.enabled` | bool | `true` | Enable load shedding |
| `backpressure.load_shedder.default_priority` | string | `"medium"` | Default event priority |

---

## Analytics Configuration

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `analytics.enabled` | bool | `false` | Enable analytics engine |

### Store

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `analytics.store.max_rules` | int | `50` | Maximum analytics rules |
| `analytics.store.max_groups_per_rule` | int | `1000` | Max group-by groups |
| `analytics.store.max_values_per_bucket` | int | `10000` | Max values per bucket |
| `analytics.store.expiration_interval_seconds` | int | `60` | Bucket expiration check |

### Rules

Rules are defined as an array under `analytics.rules`:

```yaml
analytics:
  enabled: true
  rules:
    - name: "user-signups"
      description: "Count user signups per minute"
      filter:
        event_types: ["user.signup"]
        stream_ids: ["users"]
      windows:
        - name: "1m"
          type: "tumbling"
          duration: "1m"
          bucket_size: "10s"
      aggregators:
        - name: "count"
          type: "count"
      group_by:
        - name: "stream"
          field: "stream_id"
```

---

## Shutdown Configuration

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `shutdown.timeout_seconds` | int | `30` | Total shutdown timeout |
| `shutdown.component_timeout_seconds` | int | `10` | Default per-component timeout |
| `shutdown.drain_timeout_seconds` | int | `10` | Channel drain timeout |
| `shutdown.force_exit_timeout_seconds` | int | `5` | Force exit after second signal |
| `shutdown.log_progress` | bool | `true` | Log shutdown progress |

### Per-Component Overrides

```yaml
shutdown:
  components:
    http_server:
      timeout_seconds: 5
      critical: true
    broker:
      timeout_seconds: 10
      critical: true
    processor:
      timeout_seconds: 10
    delivery:
      timeout_seconds: 5
    metrics:
      timeout_seconds: 3
    backpressure:
      timeout_seconds: 3
    analytics:
      timeout_seconds: 5
```

### Drain

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `shutdown.drain.poll_interval_ms` | int | `100` | Drain poll interval (ms) |
| `shutdown.drain.log_progress` | bool | `true` | Log drain progress |

---

## Logging Configuration

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `logging.level` | string | `"info"` | Log level: `debug`, `info`, `warn`, `error` |
| `logging.format` | string | `"text"` | Output: `text` (console) or `json` |
