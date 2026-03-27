# Testing Guide

## Table of Contents

1. [Test Structure](#test-structure)
2. [Running Tests](#running-tests)
3. [Unit Tests](#unit-tests)
4. [Integration Tests](#integration-tests)
5. [Load Tests](#load-tests)
6. [Benchmark Tests](#benchmark-tests)
7. [Coverage](#coverage)
8. [Race Detection](#race-detection)
9. [Test Fixtures](#test-fixtures)
10. [Writing New Tests](#writing-new-tests)

---

## Test Structure

```
internal/
├── analytics/        *_test.go    Unit tests per source file
├── backpressure/     *_test.go
├── broker/           broker_test.go
├── config/           (tested via validation)
├── delivery/         *_test.go
├── ingestion/        *_test.go
├── metrics/          *_test.go
├── models/           *_test.go
├── processor/        *_test.go
└── shutdown/         *_test.go    43 tests
test/
├── integration/      End-to-end tests (build tag: integration)
│   ├── helpers_test.go            Shared setup/teardown
│   ├── full_pipeline_test.go      HTTP → WS full flow
│   ├── ingestion_broker_test.go   Ingestion → Broker
│   ├── broker_processor_test.go   Broker → Processor
│   ├── processor_delivery_test.go Processor → Delivery
│   ├── websocket_test.go          WebSocket lifecycle
│   ├── backpressure_test.go       Backpressure behavior
│   ├── shutdown_test.go           Graceful shutdown
│   └── analytics_test.go          Analytics engine
├── load/             Load/stress tests (build tag: load)
│   ├── load_test.go               Go-based load tests
│   └── scenarios/                 Reusable scenario configs
├── benchmark/        Go benchmarks (no build tag)
│   ├── ingestion_bench_test.go
│   ├── broker_bench_test.go
│   ├── processor_bench_test.go
│   ├── delivery_bench_test.go
│   ├── channel_bench_test.go
│   └── concurrent_bench_test.go
└── fixtures/         Shared test data
    ├── events.json
    ├── config_test.yaml
    └── large_payload.json
```

---

## Running Tests

### Quick Reference

```bash
# Unit tests (all internal packages)
make test

# Integration tests (starts full server)
make test-integration

# Load tests (scaled stress tests)
make test-load

# Benchmarks with memory allocation tracking
make test-bench

# Race detector
make test-race

# Coverage report (HTML)
make test-coverage

# All (unit + integration)
make test-all
```

### Direct Go Commands

```bash
# Unit tests — verbose
go test ./internal/... -v -timeout 60s

# Single package
go test ./internal/broker/... -v

# Single test by name
go test ./internal/shutdown/... -v -run TestCoordinator_Shutdown

# Integration tests
go test ./test/integration/... -v -tags=integration -timeout 2m

# Load tests
go test ./test/load/... -v -tags=load -timeout 5m

# Benchmarks
go test ./test/benchmark/... -bench=. -benchmem -benchtime=3s

# Specific benchmark
go test ./test/benchmark/... -bench=BenchmarkEventIngestion -benchmem

# Race detector on all packages
go test ./internal/... -race -timeout 90s

# Coverage with profile
go test ./internal/... -coverprofile=coverage.out
go tool cover -html=coverage.out -o coverage.html
```

---

## Unit Tests

Unit tests live alongside the source files they test. Each source file typically has a corresponding `*_test.go` file in the same package (using the `_test` package suffix for public API testing).

### Patterns Used

- **Table-driven tests**: Most test functions use sub-tests with `t.Run()`
- **Mock interfaces**: Inline mock structs implementing component interfaces
- **Helper functions**: `t.Helper()` marked setup helpers for concise test bodies
- **No external frameworks**: Standard `testing` package only

### Example

```go
func TestBroker_CreateStream(t *testing.T) {
    tests := []struct {
        name     string
        streamID string
        wantErr  bool
    }{
        {"valid stream", "users", false},
        {"empty stream ID", "", true},
    }
    for _, tt := range tests {
        t.Run(tt.name, func(t *testing.T) {
            br := newTestBroker(t)
            _, err := br.CreateStream(tt.streamID)
            if (err != nil) != tt.wantErr {
                t.Errorf("CreateStream(%q) error = %v, wantErr %v", tt.streamID, err, tt.wantErr)
            }
        })
    }
}
```

---

## Integration Tests

Integration tests verify that components work correctly when wired together. They use the `//go:build integration` build tag and are located in `test/integration/`.

### How They Work

1. `helpers_test.go` defines `setupTestServer()` which creates a full pipeline:
   - HTTP server on a random free port
   - Broker, processor pool manager, consumer manager, broadcaster
   - All wired with channels exactly like `cmd/server/main.go`
2. Each test calls `setupTestServer(t)` and `defer teardownTestServer(ts)`
3. Tests interact with the system through HTTP and WebSocket clients

### Key Helpers

| Helper | Description |
|--------|-------------|
| `setupTestServer(t)` | Full pipeline on random port |
| `teardownTestServer(ts)` | Ordered shutdown |
| `setupStream(ts, id)` | Pre-create stream + wire broadcaster |
| `sendEvent(ts, type, stream, payload)` | POST /events |
| `connectWebSocket(ts, streams)` | Dial WS with subscriptions |
| `waitForWSEvent(conn, timeout)` | Read next event from WS |
| `waitForCondition(fn, timeout)` | Poll until true |

---

## Load Tests

Load tests measure throughput and latency under sustained traffic. They use the `//go:build load` tag.

### Scenarios

| Test | Events | Duration | Concurrency |
|------|--------|----------|-------------|
| `TestLoad_SustainedThroughput` | 1K/s | 10s | 20 goroutines |
| `TestLoad_BurstTraffic` | 5,000 total | ~5s | 100 goroutines |
| `TestLoad_ConcurrentConnections` | 5,000 total | — | 50 goroutines |
| `TestLoad_ManyStreams` | 1,500 total | — | 30 streams |
| `TestLoad_LargePayload` | 200 × 5KB | — | 200 goroutines |

Targets (tune for your hardware):
- p95 latency < 100ms
- Error rate < 1%
- Throughput >= 80% of target rate

---

## Benchmark Tests

Benchmarks measure the raw performance of individual operations. Run with `go test -bench=.`.

### Categories

| File | What It Measures |
|------|-----------------|
| `ingestion_bench_test.go` | HTTP ingestion, validation, JSON parse, clone |
| `broker_bench_test.go` | Event routing, stream CRUD, stats |
| `processor_bench_test.go` | Filter, transform, enrich, full pipeline |
| `delivery_bench_test.go` | Subscription management, message serialize |
| `channel_bench_test.go` | Buffered/unbuffered sends, select patterns |
| `concurrent_bench_test.go` | Mutex, RWMutex, atomic, sync.Map |

### Reading Results

```
BenchmarkEventRouting-8    1234567    890.2 ns/op    256 B/op    3 allocs/op
│                     │    │          │              │           │
│                     │    │          │              │           └ allocations per op
│                     │    │          │              └ bytes allocated per op
│                     │    │          └ nanoseconds per operation
│                     │    └ iterations run
│                     └ GOMAXPROCS
└ benchmark name
```

---

## Coverage

```bash
# Generate coverage report
make test-coverage

# View in browser
# Opens coverage.html with per-file line-by-line coverage
```

### Coverage Targets

| Package | Target |
|---------|--------|
| `internal/models` | 95%+ |
| `internal/config` | 90%+ |
| `internal/ingestion` | 85%+ |
| `internal/broker` | 90%+ |
| `internal/processor` | 85%+ |
| `internal/delivery` | 85%+ |
| `internal/metrics` | 80%+ |
| `internal/backpressure` | 85%+ |
| `internal/analytics` | 80%+ |
| `internal/shutdown` | 90%+ |
| **Overall** | **85%+** |

---

## Race Detection

The Go race detector finds concurrent access issues at runtime:

```bash
make test-race
# or
go test ./internal/... -race -timeout 90s
```

All unit tests pass cleanly under the race detector. Integration tests can also be run with `-race` but will be slower.

---

## Test Fixtures

Shared test data lives in `test/fixtures/`:

| File | Contents |
|------|----------|
| `events.json` | Valid and invalid event samples |
| `config_test.yaml` | Minimal config for integration tests |
| `large_payload.json` | ~10KB event for size testing |

Load fixture data in tests:

```go
data, err := os.ReadFile("../../test/fixtures/events.json")
```

---

## Writing New Tests

### Unit Test Checklist

1. Create `*_test.go` in the same directory as the source
2. Use `package foo_test` (external test package) for public API tests
3. Use table-driven tests with `t.Run()` for multiple cases
4. Call `t.Helper()` in setup functions
5. Use `t.Parallel()` when tests don't share mutable state
6. Assert with `t.Errorf` / `t.Fatalf` (no external assertion libraries)

### Integration Test Checklist

1. Add `//go:build integration` at the top
2. Use `package integration`
3. Call `setupTestServer(t)` and `defer teardownTestServer(ts)`
4. Pre-create streams with `setupStream(ts, "my-stream")`
5. Keep tests deterministic — use `waitForCondition` instead of `time.Sleep`
