# Deployment Guide

## Table of Contents

1. [Binary Build](#binary-build)
2. [Docker](#docker)
3. [Docker Compose](#docker-compose)
4. [Production Configuration](#production-configuration)
5. [Health Checks](#health-checks)
6. [Resource Requirements](#resource-requirements)

---

## Binary Build

### Local Build

```bash
make build
# Binary at: bin/streaming-platform (or .exe on Windows)
```

### Cross-Platform Builds

```bash
# Linux (amd64)
GOOS=linux GOARCH=amd64 go build -o bin/streaming-platform-linux cmd/server/main.go

# macOS (arm64 — Apple Silicon)
GOOS=darwin GOARCH=arm64 go build -o bin/streaming-platform-mac cmd/server/main.go

# Windows
GOOS=windows GOARCH=amd64 go build -o bin/streaming-platform.exe cmd/server/main.go
```

### Release Build (Smaller Binary)

```bash
make build-release
# Strips debug info: -ldflags="-s -w"
```

---

## Docker

### Build Image

```bash
make docker-build
# or
docker build -t streaming-platform:latest .
```

### Run Container

```bash
docker run --rm -p 8080:8080 streaming-platform:latest
```

### Custom Config

```bash
docker run --rm -p 8080:8080 \
  -v /path/to/config.yaml:/app/configs/config.yaml \
  streaming-platform:latest
```

### Dockerfile Overview

The included `Dockerfile` uses a multi-stage build:

1. **Builder stage** — `golang:1.21-alpine`, downloads deps, builds static binary
2. **Runtime stage** — `alpine:3.19`, copies binary + config, exposes port 8080

Final image size: ~15 MB.

---

## Docker Compose

Create a `docker-compose.yml` for local development with monitoring:

```yaml
version: "3.8"

services:
  streaming-platform:
    build: .
    ports:
      - "8080:8080"
    volumes:
      - ./configs/config.yaml:/app/configs/config.yaml
    restart: unless-stopped
    healthcheck:
      test: ["CMD", "wget", "-qO-", "http://localhost:8080/health"]
      interval: 10s
      timeout: 5s
      retries: 3
      start_period: 5s

  prometheus:
    image: prom/prometheus:latest
    ports:
      - "9090:9090"
    volumes:
      - ./deployments/prometheus.yml:/etc/prometheus/prometheus.yml
    depends_on:
      - streaming-platform

  grafana:
    image: grafana/grafana:latest
    ports:
      - "3000:3000"
    depends_on:
      - prometheus
```

### Prometheus Config

Create `deployments/prometheus.yml`:

```yaml
global:
  scrape_interval: 5s

scrape_configs:
  - job_name: "streaming-platform"
    static_configs:
      - targets: ["streaming-platform:8080"]
    metrics_path: "/metrics"
```

---

## Production Configuration

Recommended `configs/config.yaml` for production:

```yaml
server:
  port: 8080
  read_timeout: 30
  write_timeout: 30
  max_request_size: 1048576

broker:
  buffer_size: 10000
  max_streams: 200
  auto_create: true

workers:
  pool_size: 8
  queue_size: 500

delivery:
  websocket:
    read_buffer_size: 4096
    write_buffer_size: 4096
    allow_all_origins: false
    allowed_origins: ["https://your-domain.com"]
  consumer:
    max_consumers: 500
    send_buffer_size: 512
  broadcaster:
    drop_on_full: true

metrics:
  enabled: true
  collector:
    collect_interval_ms: 5000
  reporter:
    enabled: true
    interval_seconds: 30

backpressure:
  enabled: true
  strategy: adaptive
  rate_limiter:
    enabled: true
    rate: 10000
    burst: 2000

logging:
  level: info
  format: json

shutdown:
  timeout_seconds: 30
  component_timeout_seconds: 10
  drain_timeout_seconds: 10
```

---

## Health Checks

### HTTP Health Endpoint

```
GET /health → 200 OK
```

### Kubernetes Probes

```yaml
livenessProbe:
  httpGet:
    path: /health
    port: 8080
  initialDelaySeconds: 5
  periodSeconds: 10

readinessProbe:
  httpGet:
    path: /health
    port: 8080
  initialDelaySeconds: 3
  periodSeconds: 5
```

---

## Resource Requirements

### Minimum (Development)

| Resource | Value |
|----------|-------|
| CPU | 1 core |
| Memory | 128 MB |
| Disk | 50 MB |

### Recommended (Production)

| Resource | Value | Notes |
|----------|-------|-------|
| CPU | 4+ cores | More cores = more worker parallelism |
| Memory | 512 MB – 1 GB | Depends on buffer sizes and consumer count |
| Disk | 100 MB | Binary + config + logs |

### Scaling Notes

- **Vertical scaling** — Increase `workers.pool_size` and `broker.buffer_size` with more CPU/RAM
- **Horizontal scaling** — Not built-in; requires external load balancer for HTTP and sticky sessions for WebSocket
- **Consumer scaling** — Each WebSocket consumer uses ~64 KB memory steady-state; 10,000 consumers ≈ 640 MB
