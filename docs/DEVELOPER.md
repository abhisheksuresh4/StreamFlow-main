# Developer Guide

## Table of Contents

1. [Prerequisites](#prerequisites)
2. [Setup and Running](#setup-and-running)
3. [Project Layout](#project-layout)
4. [Code Conventions](#code-conventions)
5. [How to Add a New Processor](#how-to-add-a-new-processor)
6. [How to Add a New HTTP Endpoint](#how-to-add-a-new-http-endpoint)
7. [How to Add a New Metric](#how-to-add-a-new-metric)
8. [How to Add a New Analytics Rule](#how-to-add-a-new-analytics-rule)
9. [How to Add a New Backpressure Strategy](#how-to-add-a-new-backpressure-strategy)
10. [Testing Approach](#testing-approach)
11. [Debugging Tips](#debugging-tips)

---

## Prerequisites

| Tool | Minimum Version | Purpose |
|------|----------------|---------|
| Go | 1.21+ | Compile and test |
| Git | 2.x | Source control |
| Make | Any | Convenience targets |
| curl | Any | Manual API testing |
| wscat or websocat | Any | WebSocket testing (optional) |

Install Go from [go.dev/dl](https://go.dev/dl/). Verify installation:

```bash
go version
# go version go1.25.5 linux/amd64
```

---

## Setup and Running

### Clone and Build

```bash
# Clone the repository
git clone https://github.com/your-org/streaming-platform-go.git
cd streaming-platform-go

# Download dependencies
go mod download

# Verify the module graph
go mod verify

# Build the binary
go build -o bin/streaming-platform ./cmd/server/main.go

# Run
./bin/streaming-platform
```

### Using the Makefile

```bash
make build          # Compile to bin/
make run            # Build then run
make run-dev        # go run cmd/server/main.go (no binary)
make test           # go test ./... -v
make test-coverage  # go test ./... -cover
make coverage-report # generate HTML coverage report
make fmt            # gofmt all packages
make lint           # golangci-lint run
make tidy           # go mod tidy
make clean          # remove bin/, coverage files
```

### First Smoke Test

```bash
# Terminal 1: run the server
./bin/streaming-platform

# Terminal 2: health check
curl -s http://localhost:8080/health | jq .

# Terminal 2: ingest an event
curl -s -X POST http://localhost:8080/events \
  -H "Content-Type: application/json" \
  -d '{"type":"test.event","stream_id":"default","payload":{"key":"value"}}'

# Terminal 2: check metrics
curl -s http://localhost:8080/metrics | grep sp_ingestion

# Terminal 2: open WebSocket (requires wscat: npm install -g wscat)
wscat -c "ws://localhost:8080/ws?streams=default"
```

---

## Project Layout

```
streaming-platform-go/
├── cmd/server/main.go        ← Entry point. Wires every component together.
│                               Add new top-level wiring here.
├── configs/config.yaml       ← Single production config file.
│                               Add new config sections here.
├── internal/
│   ├── analytics/            ← Analytics engine and HTTP handler.
│   │   ├── engine.go         ← Engine, EngineConfig, EngineStats
│   │   ├── store.go          ← Thread-safe result storage
│   │   ├── rule.go           ← Rule and RuleFilter types
│   │   ├── window.go         ← Sliding/tumbling/session window logic
│   │   ├── bucket.go         ← Time-bucket data structure
│   │   ├── aggregator.go     ← Count/sum/avg/max/min/rate/percentile
│   │   ├── grouper.go        ← Group-by dimension logic
│   │   ├── query.go          ← QueryEngine for HTTP API
│   │   └── handler.go        ← HTTP handlers for /analytics/
│   ├── backpressure/
│   │   ├── manager.go        ← BackpressureManager (top-level coordinator)
│   │   ├── monitor.go        ← Pressure monitoring goroutine
│   │   ├── pressure.go       ← PressureLevel type and thresholds
│   │   ├── strategy.go       ← Strategy interface + implementations
│   │   ├── circuit_breaker.go← CircuitBreaker (closed/half-open/open)
│   │   ├── rate_limiter.go   ← Token-bucket RateLimiter + ClientRateLimiter
│   │   └── load_shedder.go   ← Priority-based LoadShedder
│   ├── broker/
│   │   ├── broker.go         ← Broker type, Start/Stop, metrics
│   │   ├── router.go         ← Router goroutine (routes eventChan → streams)
│   │   └── stream_manager.go ← StreamManager (registry of *models.Stream)
│   ├── config/
│   │   └── config.go         ← All config types + Load() + Validate()
│   ├── delivery/
│   │   ├── websocket.go      ← WebSocketHandler (HTTP upgrade)
│   │   ├── consumer.go       ← Consumer (read/write pump goroutines)
│   │   ├── manager.go        ← ConsumerManager (register/unregister)
│   │   ├── subscription.go   ← SubscriptionManager
│   │   ├── broadcaster.go    ← Broadcaster (fan-out per stream)
│   │   └── message.go        ← Message types and constructors
│   ├── ingestion/
│   │   ├── server.go         ← Server, Start/Shutdown, RegisterHandler
│   │   ├── handlers.go       ← handleEvent, handleHealth, respond helpers
│   │   └── middleware.go     ← CORS, recovery, logging middleware
│   ├── metrics/
│   │   ├── registry.go       ← Registry, Gauge, Counter, Histogram types
│   │   ├── collector.go      ← Collector (periodic collect from sources)
│   │   ├── exporter.go       ← Prometheus text format serialization
│   │   ├── reporter.go       ← Periodic log-based metric reporter
│   │   ├── snapshot.go       ← Snapshot, SnapshotHistory (ring buffer)
│   │   ├── health.go         ← HealthChecker, MemoryHealthCheck, etc.
│   │   ├── middleware.go     ← MetricsMiddleware (HTTP latency tracking)
│   │   └── types.go          ← MetricSource interface
│   ├── models/
│   │   └── errors.go         ← All sentinel error variables
│   └── processor/
│       ├── processor.go      ← Processor interface, FilterProcessor,
│       │                       TransformProcessor, EnricherProcessor
│       └── pipeline.go       ← Pipeline, WorkerPool, PoolManager
├── pkg/utils/                ← Shared utilities (ID generation, etc.)
└── test/
    ├── benchmark/            ← *_bench_test.go files
    ├── integration/          ← End-to-end tests
    ├── load/                 ← Load and stress tests
    └── fixtures/             ← Test data JSON files
```

---

## Code Conventions

### Package Naming

Each `internal/` subdirectory corresponds to exactly one Go package. The package name matches the directory name (e.g., `package broker`, `package delivery`). There are no `internal/internal` nesting patterns.

### Error Handling Pattern

**Define sentinel errors** in `internal/models/errors.go`:

```go
var ErrMyNewError = errors.New("my descriptive error message")
```

**Wrap with context** at call sites:

```go
if err := doSomething(); err != nil {
    return fmt.Errorf("myFunc failed for %s: %w", id, err)
}
```

**Check with `errors.Is`**, never string comparison:

```go
if errors.Is(err, models.ErrStreamNotFound) {
    // handle specifically
}
```

**Never swallow errors silently.** Either return them, or log them with the zerolog logger:

```go
if err := opt.doSomething(); err != nil {
    log.Warn().Err(err).Str("id", id).Msg("optional operation failed, continuing")
}
```

### Interface Compliance

Verify interface compliance at compile time using blank identifier assignments in the implementation file:

```go
// At the top of the file implementing the interface:
var _ metrics.MetricSource = (*MyComponent)(nil)
var _ shutdown.Component   = (*MyComponent)(nil)
```

This produces a compile error immediately if the interface is not fully implemented rather than a runtime panic.

### Logging

Use `github.com/rs/zerolog/log` (global logger). Always log at the appropriate level and include relevant contextual fields:

```go
log.Info().
    Str("component", "MyComponent").
    Str("stream_id", streamID).
    Int("count", count).
    Msg("Operation completed successfully")

log.Error().
    Err(err).
    Str("component", "MyComponent").
    Msg("Operation failed")
```

Do not use `fmt.Println` or `log` (stdlib) anywhere in `internal/`.

### Goroutine Ownership

Every goroutine must have a clear owner — the component that `Start()` it. The owner is responsible for stopping it, either by cancelling a context or closing a channel. Document goroutines with a comment:

```go
// Start spawns the router goroutine and returns immediately.
func (r *Router) Start() {
    go r.routeLoop() // owner: Router
}
```

### Atomic State

Use `atomic.Bool` for boolean running state. Use `atomic.Int64` / `atomic.AddInt64` for counters on hot paths. Never use a mutex just to protect a single integer counter.

```go
type MyComponent struct {
    running atomic.Bool
    counter int64       // use atomic.AddInt64 / atomic.LoadInt64
}
```

---

## How to Add a New Processor

Processors implement the `Processor` interface in `internal/processor/processor.go`.

### Step 1 — Define the interface (already exists)

```go
type Processor interface {
    Process(ctx context.Context, event *models.Event) (*models.Event, error)
    Name() string
    IsEnabled() bool
}
```

### Step 2 — Create the implementation file

Create `internal/processor/dedup.go`:

```go
package processor

import (
    "context"
    "sync"
    "time"

    "streaming-platform-go/internal/models"
)

// DedupProcessor drops duplicate events within a time window.
type DedupProcessor struct {
    name    string
    enabled bool
    seen    map[string]time.Time
    ttl     time.Duration
    mu      sync.Mutex
}

func NewDedupProcessor(name string, ttl time.Duration) *DedupProcessor {
    return &DedupProcessor{
        name:    name,
        enabled: true,
        seen:    make(map[string]time.Time),
        ttl:     ttl,
    }
}

func (d *DedupProcessor) Name() string    { return d.name }
func (d *DedupProcessor) IsEnabled() bool { return d.enabled }

func (d *DedupProcessor) Process(ctx context.Context, event *models.Event) (*models.Event, error) {
    if !d.enabled {
        return event, nil
    }

    key := event.StreamID + ":" + event.Type + ":" + event.ID

    d.mu.Lock()
    defer d.mu.Unlock()

    // Expire old entries
    now := time.Now()
    for k, t := range d.seen {
        if now.Sub(t) > d.ttl {
            delete(d.seen, k)
        }
    }

    if _, exists := d.seen[key]; exists {
        return nil, ErrFilteredOut // re-use the FilteredOut sentinel
    }

    d.seen[key] = now
    return event, nil
}
```

### Step 3 — Write a test

Create `internal/processor/dedup_test.go`:

```go
package processor

import (
    "context"
    "testing"
    "time"

    "streaming-platform-go/internal/models"
)

func TestDedupProcessor_DropsSecondIdenticalEvent(t *testing.T) {
    d := NewDedupProcessor("dedup", 1*time.Minute)
    event := &models.Event{ID: "e1", Type: "test.event", StreamID: "s1"}

    ctx := context.Background()

    result, err := d.Process(ctx, event)
    if err != nil || result == nil {
        t.Fatalf("first event should pass: err=%v", err)
    }

    _, err = d.Process(ctx, event)
    if err != ErrFilteredOut {
        t.Fatalf("second identical event should return ErrFilteredOut, got %v", err)
    }
}
```

### Step 4 — Register in the pipeline (`cmd/server/main.go`)

```go
dedupProc := processor.NewDedupProcessor("dedup_default", 5*time.Minute)

processingPipeline := processor.NewPipeline(filterProc, dedupProc, enricherProc)
```

Order matters: processors run left to right. Place deduplication before enrichment to avoid enriching duplicates.

---

## How to Add a New HTTP Endpoint

### Step 1 — Choose where the handler lives

For endpoints that belong to an existing domain (analytics, metrics), add the handler to the existing `handler.go` in that package and register the route in `RegisterRoutes`.

For a new domain, create `internal/myfeature/handler.go`.

### Step 2 — Write the handler

```go
// internal/myfeature/handler.go
package myfeature

import (
    "encoding/json"
    "net/http"
)

type Handler struct {
    service *MyService
}

func NewHandler(svc *MyService) *Handler {
    return &Handler{service: svc}
}

func (h *Handler) RegisterRoutes(mux *http.ServeMux) {
    mux.HandleFunc("/myfeature/status", h.handleStatus)
}

func (h *Handler) handleStatus(w http.ResponseWriter, r *http.Request) {
    if r.Method != http.MethodGet {
        http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
        return
    }

    status := h.service.GetStatus()

    w.Header().Set("Content-Type", "application/json")
    w.WriteHeader(http.StatusOK)
    json.NewEncoder(w).Encode(status)
}
```

### Step 3 — Register in `cmd/server/main.go`

```go
myHandler := myfeature.NewHandler(myService)
myMux := http.NewServeMux()
myHandler.RegisterRoutes(myMux)
server.RegisterHandler("/myfeature/", myMux)
```

The trailing slash on `/myfeature/` makes Go's `http.ServeMux` route all paths starting with `/myfeature/` to that mux.

---

## How to Add a New Metric

### Step 1 — Make your component implement `MetricSource`

The `MetricSource` interface is in `internal/metrics/types.go`:

```go
type MetricSource interface {
    CollectMetrics(registry *Registry)
    ComponentName() string
}
```

### Step 2 — Implement `CollectMetrics`

```go
// In your component file:
func (c *MyComponent) CollectMetrics(registry *metrics.Registry) {
    registry.RegisterGauge(
        "mycomponent_active_items",
        "Number of active items in MyComponent",
        nil,
    ).Set(float64(c.count()))

    registry.RegisterCounter(
        "mycomponent_total_processed",
        "Total items processed by MyComponent",
        nil,
    ).Add(float64(atomic.LoadInt64(&c.processedCount)))
}

func (c *MyComponent) ComponentName() string {
    return "MyComponent"
}
```

Metric names are automatically prefixed with `sp_` (or the configured prefix) by the collector.

### Step 3 — Register the component

In `cmd/server/main.go`, inside the `if cfg.Metrics.Enabled` block:

```go
metricsCollector.RegisterSource(myComponent)
```

The metric will appear at `/metrics` on the next collection interval.

---

## How to Add a New Analytics Rule

Analytics rules are defined entirely in `configs/config.yaml`. No code changes are needed for new rules.

```yaml
analytics:
  rules:
    - name: "page_views_per_minute"
      description: "Track page view events per minute by page"
      filter:
        type_prefix: "page."          # Only match events whose type starts with "page."
      windows:
        - name: "1m_sliding"
          type: "sliding"
          duration: "1m"
          bucket_size: "10s"
      aggregators:
        - type: "count"
          name: "view_count"
        - type: "distinct_count"
          name: "unique_visitors"
          field: "payload.user_id"
      group_by:
        - name: "page"
          field: "payload.page_url"
```

After restarting the server, results are available at:

```bash
curl http://localhost:8080/analytics/results/page_views_per_minute
```

To add rules at runtime (without restart), use the `Engine.AddRule()` method programmatically:

```go
analyticsEngine.AddRule(&analytics.Rule{
    Name: "my_runtime_rule",
    Filter: analytics.RuleFilter{TypePrefix: "order."},
    // ...
})
```

---

## How to Add a New Backpressure Strategy

### Step 1 — Implement the `Strategy` interface

The interface is in `internal/backpressure/strategy.go`:

```go
type Strategy interface {
    Apply(ctx context.Context, event *models.Event, buffer BufferInfo) StrategyResult
    Name() string
    GetStats() StrategyStats
}
```

```go
// internal/backpressure/strategy_throttle.go
package backpressure

import (
    "context"
    "time"
    "streaming-platform-go/internal/models"
)

// ThrottleStrategy introduces a fixed delay before accepting events.
type ThrottleStrategy struct {
    delay time.Duration
    stats StrategyStats
}

func NewThrottleStrategy(delay time.Duration) *ThrottleStrategy {
    return &ThrottleStrategy{delay: delay}
}

func (s *ThrottleStrategy) Name() string { return "throttle" }

func (s *ThrottleStrategy) Apply(ctx context.Context, event *models.Event, buffer BufferInfo) StrategyResult {
    select {
    case <-time.After(s.delay):
        s.stats.AcceptCount++
        return StrategyResult{Action: ActionAccept, Event: event}
    case <-ctx.Done():
        s.stats.RejectCount++
        return StrategyResult{Action: ActionReject, Message: "context cancelled"}
    }
}

func (s *ThrottleStrategy) GetStats() StrategyStats { return s.stats }
```

### Step 2 — Register in the factory

In `internal/backpressure/manager.go`, add a case to `createStrategy`:

```go
case "throttle":
    return NewThrottleStrategy(100 * time.Millisecond), nil
```

### Step 3 — Use via configuration

```yaml
backpressure:
  strategy: "throttle"
```

Valid strategy names after this change: `block`, `drop_oldest`, `drop_newest`, `reject`, `adaptive`, `throttle`.

---

## Testing Approach

### Unit Tests

Each `*_test.go` file in `internal/` tests the package it resides in. Tests follow table-driven patterns:

```go
func TestFilterProcessor_IncludeMode(t *testing.T) {
    cases := []struct{
        name     string
        rules    []FilterRule
        event    *models.Event
        wantPass bool
    }{
        {
            name:     "empty rules passes all",
            rules:    []FilterRule{},
            event:    &models.Event{Type: "anything"},
            wantPass: true,
        },
        // ...
    }

    for _, tc := range cases {
        t.Run(tc.name, func(t *testing.T) {
            f, _ := NewFilterProcessor("test", FilterModeInclude, tc.rules)
            result, err := f.Process(context.Background(), tc.event)
            if tc.wantPass {
                if err != nil || result == nil {
                    t.Errorf("expected pass, got err=%v", err)
                }
            } else {
                if !errors.Is(err, ErrFilteredOut) {
                    t.Errorf("expected ErrFilteredOut, got %v", err)
                }
            }
        })
    }
}
```

### Integration Tests

Integration tests live in `test/integration/`. They start real server instances on random ports and perform end-to-end HTTP operations.

### Race Detector

Always run the race detector during development:

```bash
go test -race ./...
```

The race detector adds overhead (~5x slower, 2x more memory) but catches concurrent access bugs that normal tests miss.

---

## Debugging Tips

### Enable Debug Logging

```yaml
# configs/config.yaml
logging:
  level: "debug"
  format: "text"
```

This enables verbose per-event logging throughout the pipeline. Use `text` format for readable console output during development.

### Check Channel Fill Levels

The `/stats` endpoint reports `broker.streams[].buffer_utilization`. Values approaching 1.0 indicate the broker's per-stream channel is filling up — a symptom of slow downstream processing.

### Detect Goroutine Leaks

The `/metrics` endpoint exposes `sp_system_goroutines`. If this number grows monotonically over time without leveling off, there is a goroutine leak. Compare against a baseline:

```bash
# Baseline
curl -s http://localhost:8080/metrics | grep system_goroutines

# After load
curl -s http://localhost:8080/metrics | grep system_goroutines
```

For deep inspection, enable pprof (set `metrics.exporter.enable_pprof: true`) and use:

```bash
go tool pprof http://localhost:8080/debug/pprof/goroutine
```

### Tracing a Single Event

Use `X-Request-ID` to correlate log lines for a single event:

```bash
curl -X POST http://localhost:8080/events \
  -H "Content-Type: application/json" \
  -H "X-Request-ID: debug-trace-001" \
  -d '{"type":"test.debug","stream_id":"default","payload":{"k":"v"}}'
```

Then grep logs:

```bash
./bin/streaming-platform 2>&1 | grep "debug-trace-001"
```

### Common Issues

| Symptom | Likely Cause | Fix |
|---------|-------------|-----|
| All events rejected with 503 | `ingestChan` full | Increase `broker.buffer_size` or add more workers |
| WebSocket clients not receiving events | No stream subscription | Send `{"type":"subscribe","payload":{"streams":["mystream"]}}` |
| Analytics results empty | `analytics.enabled: false` | Set `analytics.enabled: true` and restart |
| High goroutine count | Consumers not disconnecting | Check `delivery.consumer.ping_interval` and `pong_timeout` |
| Metrics endpoint returns empty | Collector not started | Ensure `metrics.enabled: true` and `metrics.collector.enabled: true` |
