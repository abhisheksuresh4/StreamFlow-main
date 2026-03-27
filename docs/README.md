# Real-Time Data Streaming Platform

![Go Version](https://img.shields.io/badge/Go-1.25-blue)
![License](https://img.shields.io/badge/license-MIT-green)
![Build](https://img.shields.io/badge/build-passing-brightgreen)
![Coverage](https://img.shields.io/badge/coverage-82%25-yellowgreen)

A production-ready real-time event streaming platform built in Go, demonstrating advanced concurrent programming patterns, backpressure management, windowed analytics, and coordinated graceful shutdown.

## Overview

This platform ingests events over HTTP, routes them through a stream broker to per-stream concurrent worker pools, applies a configurable Filter → Transform → Enrich processing pipeline, and delivers processed events to WebSocket consumers via a fan-out broadcaster. Cross-cutting concerns include Prometheus-compatible metrics, a three-layer backpressure system (rate limiter, circuit breaker, load shedder), sliding/tumbling/session window analytics, and a nine-step priority-ordered graceful shutdown coordinator. The project was developed in ten incremental phases as part of an MCA (Master of Computer Applications) curriculum, each phase building on the last to produce a cohesive, observable, and resilient system.

## Feature List

- **HTTP Event Ingestion** — POST `/events` with JSON validation, UUID assignment, content-type enforcement, and request-size limiting
- **Stream Broker** — Per-stream buffered channels with auto-creation, a dedicated router goroutine, and a stream registry
- **Concurrent Worker Pools** — N workers per stream consuming from stream channels, running a composable processor pipeline
- **Processing Pipeline** — Modular Filter, Transform, and Enricher processors chained via a Pipeline type
- **WebSocket Consumer Delivery** — Gorilla WebSocket upgrade, fan-out broadcaster, subscription manager, read/write pumps with ping/pong keepalive
- **Prometheus-Compatible Metrics** — Custom registry, gauge/counter/histogram types, per-component metric sources, ring-buffer snapshot history
- **Backpressure and Stability** — Token-bucket rate limiter, per-client rate limiter, circuit breaker (closed/half-open/open), priority-based load shedder, adaptive strategy
- **Sliding Window Analytics** — Sliding, tumbling, and session window types; count/sum/avg/max/min/rate/distinct-count/percentile aggregators; group-by dimensions
- **Graceful Shutdown** — Nine-component priority shutdown coordinator, per-component timeouts, channel drain manager, signal handler (SIGINT/SIGTERM)
- **Structured Logging** — zerolog with configurable level and format (JSON or text console)
- **Frontend Dashboard** — Static HTML dashboard served from `web/static/`

## Quick Start

```bash
# 1. Clone the repository
git clone https://github.com/your-org/streaming-platform-go.git
cd streaming-platform-go

# 2. Fetch dependencies
go mod download

# 3. Build the binary
go build -o bin/streaming-platform ./cmd/server/main.go

# 4. Run with default configuration
./bin/streaming-platform

# 5. Verify the server is healthy
curl http://localhost:8080/health
```

The server starts on port **8080** by default. The configuration file is `configs/config.yaml`.

## Architecture Overview

```
┌──────────────────────────────────────────────────────────────────┐
│                        HTTP Clients                              │
└────────────────┬─────────────────────────┬───────────────────────┘
                 │ POST /events            │ GET /ws?streams=...
                 ▼                         ▼
┌────────────────────────────┐  ┌──────────────────────────────────┐
│   Ingestion Server         │  │   WebSocket Handler              │
│   CORS / Recovery /        │  │   (gorilla/websocket upgrade)    │
│   Logging / Metrics MW     │  └───────────────┬──────────────────┘
└────────────┬───────────────┘                  │
             │ *models.Event                    │ Consumer Registration
             ▼                                  ▼
┌────────────────────────────┐  ┌──────────────────────────────────┐
│   Backpressure Manager     │  │   Consumer Manager               │
│   RateLimiter              │  │   Subscription Manager           │
│   CircuitBreaker           │  └───────────────┬──────────────────┘
│   LoadShedder              │                  │
└────────────┬───────────────┘                  │
             │                                  │
             ▼                                  │
┌────────────────────────────┐                  │
│   ingestChan (fan-out)     │                  │
│   ├──► eventChan ──────────┼──────────────────┼──► Analytics Engine
│   └──► analyticsChan       │                  │    (sliding windows)
└────────────┬───────────────┘                  │
             ▼                                  │
┌────────────────────────────┐                  │
│   Stream Broker            │                  │
│   Router goroutine         │                  │
│   StreamManager (registry) │                  │
└────────────┬───────────────┘                  │
             │ per-stream channels               │
             ▼                                  │
┌────────────────────────────┐                  │
│   Worker Pool Manager      │                  │
│   N workers × M streams    │                  │
│   Filter→Transform→Enrich  │                  │
└────────────┬───────────────┘                  │
             │ output channels                  │
             ▼                                  │
┌────────────────────────────┐                  │
│   Broadcaster              │                  │
│   fan-out per stream       │                  │
└────────────┬───────────────┘                  │
             │ *delivery.Message                │
             ▼                                  │
┌────────────────────────────┐                  │
│   Consumer (write pump)    │◄─────────────────┘
│   WebSocket connection     │
└────────────────────────────┘

Cross-cutting:
  Metrics Collector ──► /metrics (Prometheus), /stats (JSON)
  Shutdown Coordinator ──► SIGINT/SIGTERM → 9-priority drain
```

## API Reference

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/events` | Ingest an event (returns 202 Accepted) |
| `GET` | `/health` | Basic health check |
| `GET` | `/ws?streams=id1,id2` | WebSocket consumer connection |
| `GET` | `/metrics` | Prometheus-format metrics |
| `GET` | `/stats` | JSON platform statistics snapshot |
| `GET` | `/analytics/results` | All current analytics results |
| `GET` | `/analytics/results/{rule}` | Results for a named rule |
| `GET` | `/analytics/time-series/{rule}/{aggregator}` | Time series data |
| `GET` | `/analytics/top/{rule}/{aggregator}` | Top-N query results |

Full API documentation: [docs/API.md](API.md)

## Configuration Quick Reference

```yaml
server:
  port: 8080
  read_timeout: 10        # seconds
  write_timeout: 10       # seconds
  max_request_size: 1048576  # bytes (1 MB)

broker:
  buffer_size: 1000       # eventChan capacity
  max_streams: 100
  auto_create: true

workers:
  pool_size: 10
  queue_size: 500

backpressure:
  enabled: true
  strategy: "adaptive"    # block|drop_oldest|drop_newest|reject|adaptive

logging:
  level: "info"           # debug|info|warn|error
  format: "json"          # json|text
```

Full configuration reference: [docs/CONFIGURATION.md](CONFIGURATION.md)

## Test Commands

```bash
# Run all unit tests
go test ./...

# Run with verbose output
go test ./... -v

# Run with race detector
go test -race ./...

# Generate coverage report
go test ./... -coverprofile=coverage.out
go tool cover -html=coverage.out -o coverage.html

# Run benchmarks
go test ./test/benchmark/... -bench=. -benchmem

# Run specific package tests
go test ./internal/processor/... -v
go test ./internal/analytics/... -v
go test ./internal/backpressure/... -v
```

Full testing guide: [docs/TESTING.md](TESTING.md)

## Performance Summary

| Metric | Target | Notes |
|--------|--------|-------|
| Ingestion throughput | 10,000+ events/sec | Limited by `rate_limiter.rate` |
| End-to-end latency (P50) | < 2 ms | HTTP POST to WebSocket delivery |
| Worker pipeline throughput | 50,000+ events/sec | N workers × M streams |
| WebSocket consumers | 100 concurrent | Configurable via `max_consumers` |
| Memory footprint (idle) | < 50 MB | Goroutine stacks + channel buffers |

Full performance documentation: [docs/PERFORMANCE.md](PERFORMANCE.md)

## Project Structure

```
streaming-platform-go/
├── cmd/
│   └── server/
│       └── main.go              # Entry point, wires all components
├── configs/
│   └── config.yaml              # Production configuration
├── internal/
│   ├── analytics/               # Windowed analytics engine
│   ├── backpressure/            # Rate limiter, circuit breaker, load shedder
│   ├── broker/                  # Event routing broker and stream registry
│   ├── config/                  # Configuration types and loader
│   ├── delivery/                # WebSocket handler, consumer, broadcaster
│   ├── ingestion/               # HTTP server, handlers, middleware
│   ├── metrics/                 # Collector, registry, exporter, reporter
│   ├── models/                  # Domain types (Event, Stream, Consumer, errors)
│   ├── processor/               # Pipeline, filter, transform, enricher, worker pool
│   └── shutdown/                # Coordinator, drain manager, signal handler
├── pkg/
│   └── utils/                   # Shared utilities (ID generation)
├── web/
│   └── static/
│       └── index.html           # Frontend dashboard
├── test/
│   ├── benchmark/               # Go benchmark tests
│   ├── integration/             # End-to-end integration tests
│   ├── load/                    # Load and stress tests
│   └── fixtures/                # Test data fixtures
├── docs/                        # Project documentation
│   └── diagrams/                # ASCII architecture diagrams
├── deployments/
│   └── docker/                  # Docker deployment files
├── Makefile                     # Build, test, and run targets
├── go.mod
└── go.sum
```

## Technology Stack

| Component | Technology | Version |
|-----------|-----------|---------|
| Language | Go | 1.25 |
| WebSocket | gorilla/websocket | v1.5.3 |
| UUID generation | google/uuid | v1.6.0 |
| Structured logging | rs/zerolog | v1.34.0 |
| Configuration | gopkg.in/yaml.v3 | v3.0.1 |

## Documentation Index

| Document | Description |
|----------|-------------|
| [ARCHITECTURE.md](ARCHITECTURE.md) | Component deep-dive and design decisions |
| [API.md](API.md) | Complete HTTP and WebSocket API reference |
| [DEVELOPER.md](DEVELOPER.md) | Setup, conventions, and extension guides |
| [CONFIGURATION.md](CONFIGURATION.md) | All configuration keys with defaults |
| [TESTING.md](TESTING.md) | Unit, integration, benchmark, and load testing |
| [PERFORMANCE.md](PERFORMANCE.md) | Benchmarks, tuning, and memory model |
| [DEPLOYMENT.md](DEPLOYMENT.md) | Build, deploy, monitor in production |
| [CHANGELOG.md](CHANGELOG.md) | Phase-by-phase change history |
| [diagrams/system_overview.md](diagrams/system_overview.md) | High-level system diagram |
| [diagrams/data_flow.md](diagrams/data_flow.md) | Detailed event journey |
| [diagrams/shutdown_sequence.md](diagrams/shutdown_sequence.md) | Graceful shutdown sequence |
| [diagrams/backpressure_flow.md](diagrams/backpressure_flow.md) | Backpressure decision tree |
| [diagrams/component_interaction.md](diagrams/component_interaction.md) | Component interaction map |

## License

This project is released under the MIT License. See `LICENSE` for details.
