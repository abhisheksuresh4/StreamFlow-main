# Changelog

All notable changes to this project are documented in this file.

---

## [1.0.0] — Phase 10: Testing & Documentation

### Added
- Comprehensive integration test suite (9 test files, ~70 tests)
- Load tests with sustained, burst, concurrent, multi-stream, and large payload scenarios
- Benchmark suite for ingestion, broker, processor, delivery, channels, and concurrency primitives
- Test fixtures (events.json, config_test.yaml, large_payload.json)
- Full documentation: README, Architecture, API, Developer Guide, Configuration, Testing, Performance, Deployment, Changelog
- Architecture diagrams (system overview, data flow, component interaction, shutdown sequence, backpressure flow)
- Dockerfile with multi-stage build
- Makefile targets for all test types, Docker, coverage, benchmarks

---

## [0.9.0] — Phase 9: Graceful Shutdown

### Added
- Shutdown coordinator with priority-ordered component shutdown
- Component interface: `Name()`, `Shutdown(ctx)`, `IsRunning()`
- Component registry with priority-based shutdown ordering
- Channel drain manager with progress monitoring
- Signal handler: first SIGINT/SIGTERM triggers graceful shutdown, second forces exit
- Error handler with severity classification
- Shutdown report with per-component timing and status
- 43 unit tests for the shutdown package

### Changed
- All 9 components now implement the `shutdown.Component` interface
- `backpressure.BackpressureManager` — added `IsRunning()`
- `ingestion.Server` — added `running` atomic.Bool and `IsRunning()`
- `processor.PoolManager` — added `Name()` and `IsRunning()`
- `main.go` — replaced `select{}` with coordinator + signal handler

---

## [0.8.0] — Phase 8: Sliding Window Analytics

### Added
- Analytics engine with configurable rules
- Window types: sliding, tumbling, session
- Aggregators: count, sum, avg, min, max, rate, distinct count, percentiles (p50, p95, p99), stddev, variance
- Group-by dimensions for multi-dimensional analysis
- Bucket-based time window storage with expiration
- Query engine with time-series and top-N query support
- HTTP API: `/analytics/results`, `/analytics/results/{rule}`, `/analytics/time-series/{rule}/{agg}`, `/analytics/top/{rule}/{agg}`
- Fan-out goroutine in main.go to feed events to both broker and analytics

---

## [0.7.0] — Phase 7: Backpressure & Stability

### Added
- Backpressure manager with configurable strategies
- Strategies: block, drop-oldest, drop-newest, reject, adaptive
- Circuit breaker pattern (closed → half-open → open)
- Token-bucket rate limiter (global) and per-client rate limiter
- Priority-based load shedder with configurable shed policy
- Pressure monitor with threshold-based alerting
- Buffer info tracking and pressure level calculation

---

## [0.6.0] — Phase 6: Metrics & Observability

### Added
- Custom metric types: Gauge, Counter
- Metric registry with prefix namespacing
- Metric collector with periodic collection and snapshot history
- Per-component `MetricSource` interface — all components register metrics
- Prometheus-compatible `/metrics` endpoint
- JSON `/stats` endpoint with derived rates
- Health checker with memory and goroutine checks
- HTTP metrics middleware (request count, latency, status codes)
- Log reporter with configurable interval
- Snapshot ring buffer with derived metric computation

---

## [0.5.0] — Phase 5: Consumer Delivery

### Added
- WebSocket connection handler using gorilla/websocket
- Consumer struct wrapping WebSocket with read/write pumps
- Consumer manager with registration, stale cleanup, and stats
- Subscription manager for consumer-to-stream mappings
- Fan-out broadcaster reading from processor output channels
- Message serialization (event, error, system message types)
- WebSocket endpoint: `GET /ws?streams=a,b,c`

---

## [0.4.0] — Phase 4: Concurrent Processing

### Added
- `Processor` interface: `Name()`, `IsEnabled()`, `Process(ctx, event)`, `GetStats()`
- `FilterProcessor` with include/exclude modes and field-based rules
- `TransformProcessor` with field rename, remove, set operations
- `EnricherProcessor` with timestamp, server ID, metadata enrichment
- `Pipeline` type chaining multiple processors
- `WorkerPool` consuming from a stream channel with N goroutines
- `PoolManager` managing per-stream worker pools with auto-create
- Panic recovery in workers

---

## [0.3.0] — Phase 3: Stream Broker

### Added
- Stream broker with input channel and router goroutine
- Thread-safe stream registry (create, get, delete, list)
- Per-stream buffered channels
- Auto-create streams on first event (configurable)
- Max streams limit enforcement
- Periodic stats logging

---

## [0.2.0] — Phase 2: HTTP Ingestion

### Added
- HTTP server with configurable port, read/write timeouts, request size limit
- `POST /events` endpoint with JSON body parsing and validation
- `GET /health` endpoint
- Event validation: required type, stream_id, payload
- Middleware stack: CORS, panic recovery, request logging
- Server lifecycle: `Start()`, `Shutdown(ctx)`

---

## [0.1.0] — Phase 1: Foundation & Setup

### Added
- Go module (`streaming-platform-go`)
- Configuration system with YAML parsing and validation (`internal/config`)
- Domain models: Event, Stream, Consumer (`internal/models`)
- Sentinel error definitions (`internal/models/errors.go`)
- UUID-based ID generation (`pkg/utils/id.go`)
- Structured logging with zerolog (`pkg/utils/logger.go`)
- Config file: `configs/config.yaml`
