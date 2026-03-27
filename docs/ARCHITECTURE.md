# Architecture

## Table of Contents

1. [System Overview](#system-overview)
2. [Component Reference](#component-reference)
3. [Data Flow Walkthrough](#data-flow-walkthrough)
4. [Concurrency Model](#concurrency-model)
5. [Thread Safety Approach](#thread-safety-approach)
6. [Backpressure Flow](#backpressure-flow)
7. [Startup and Shutdown Order](#startup-and-shutdown-order)
8. [Error Handling Strategy](#error-handling-strategy)

---

## System Overview

The platform is a single-binary Go service that connects an HTTP ingestion layer to a WebSocket delivery layer through a stream-partitioned processing pipeline. All components communicate exclusively through typed Go channels, which provides natural decoupling, back-pressure propagation, and eliminates shared-memory data races on the hot path.

```
┌─────────────────────────────────────────────────────────────────────────┐
│                         External Clients                                │
│          HTTP Producers                    WebSocket Consumers          │
└──────────────┬──────────────────────────────────────┬───────────────────┘
               │ POST /events                          │ GET /ws
               ▼                                       ▼
┌──────────────────────────┐             ┌─────────────────────────────┐
│   Ingestion Server       │             │   WebSocket Handler         │
│   (net/http + middleware)│             │   (gorilla/websocket)       │
└──────────────┬───────────┘             └─────────────┬───────────────┘
               │                                       │
               ▼                                       ▼
┌──────────────────────────┐             ┌─────────────────────────────┐
│   Backpressure Manager   │             │   Consumer Manager          │
│   ├── RateLimiter        │             │   Subscription Manager      │
│   ├── ClientRateLimiter  │             └─────────────┬───────────────┘
│   ├── CircuitBreaker     │                           │
│   └── LoadShedder        │                           │
└──────────────┬───────────┘                           │
               │                                       │
               ▼                                       │
        ingestChan (chan *Event)                        │
               │                                       │
        ┌──────┴──────────┐                            │
        ▼                 ▼                            │
   eventChan        analyticsChan                      │
        │                 │                            │
        ▼                 ▼                            │
┌──────────────┐  ┌───────────────────┐                │
│ Stream Broker│  │ Analytics Engine  │                │
│ Router gorout│  │ (windowed agg.)   │                │
│ StreamManager│  └───────────────────┘                │
└──────┬───────┘                                       │
       │ per-stream chan *Event                         │
       ▼                                               │
┌──────────────────────────┐                           │
│ Worker Pool Manager      │                           │
│ (N workers × M streams)  │                           │
│ Filter→Transform→Enrich  │                           │
└──────┬───────────────────┘                           │
       │ output chan *Event                             │
       ▼                                               │
┌──────────────────────────┐                           │
│ Broadcaster              │                           │
│ (fan-out per stream)     ├───────────────────────────┘
└──────────────────────────┘    delivers to Consumer write pumps

Cross-cutting components:
  ┌────────────────────┐   ┌──────────────────────────┐
  │ Metrics Collector  │   │ Shutdown Coordinator     │
  │ /metrics, /stats   │   │ 9-priority drain sequence│
  └────────────────────┘   └──────────────────────────┘
```

---

## Component Reference

### Ingestion Server (`internal/ingestion`)

**What it does:** Exposes the HTTP API. Registers routes (`/events`, `/health`) on a `http.ServeMux` and wraps them in a middleware chain. Writes validated `*models.Event` values into the `ingestChan` channel.

**Middleware chain (outermost to innermost):**
```
CORS → Recovery (panic) → Metrics (optional) → Logging → ServeMux
```

**Key design decisions:**
- The channel send in `handleEvent` is a `select` with `default`, making it non-blocking. If the channel is full the server immediately returns `503 Service Unavailable`. This is the final guard against overload after all backpressure checks have passed.
- `atomic.Int64` counters (`eventsAccepted`, `eventsRejected`) are updated without locks on the hot path and read in `CollectMetrics` which is called periodically on a background goroutine.
- External handlers (WebSocket, metrics, analytics, dashboard) are registered after construction via `RegisterHandler`, avoiding circular imports at construction time.

---

### Stream Broker (`internal/broker`)

**What it does:** Routes events from the central `eventChan` to per-stream buffered channels. Maintains a `StreamManager` (registry of `*models.Stream`) and a `Router` goroutine.

**Router goroutine logic:**
```
for event := range inputChan {
    stream = registry.Lookup(event.StreamID)
    if not found && auto_create:
        stream = registry.Create(event.StreamID)
    select {
        case stream.Channel <- event:   // route successfully
        default:                        // buffer full → drop + counter
    }
}
```

**Key design decisions:**
- Each stream has its own buffered channel (`make(chan *models.Event, bufferSize)`). This isolates slow streams from fast ones — backpressure on one stream does not stall the router goroutine beyond the non-blocking `select`.
- `sync.RWMutex` protects the stream registry. Reads (routing) take a read lock; create/delete take a write lock.
- `atomic.Int64` counters for routed and dropped events are updated lock-free.

---

### Processor Pipeline (`internal/processor`)

**What it does:** Provides `Pipeline`, `WorkerPool`, and `PoolManager` types. A `Pipeline` chains `Processor` implementations (Filter, Transform, Enricher) sequentially. A `WorkerPool` spawns N goroutines that read from a stream's output channel, run `pipeline.Process()`, and write to an output channel. `PoolManager` creates one pool per stream.

**Processor interface:**
```go
type Processor interface {
    Process(ctx context.Context, event *models.Event) (*models.Event, error)
    Name() string
    IsEnabled() bool
}
```

**Pipeline processing:**
```
event ──► Filter.Process() ──► ErrFilteredOut? → discard
                          └──► Transform.Process() ──► Enricher.Process() ──► output
```

**Key design decisions:**
- `ErrFilteredOut` is a sentinel error. The pipeline short-circuits on this error and the worker increments `EventsFiltered` rather than `EventsFailed`.
- Workers use `recover()` inside `processEvent` to catch processor panics. A panic increments `EventsFailed` but does not crash the goroutine or the pool.
- The output channel send is non-blocking (`select { default: drop }`). This prevents a slow broadcaster from stalling worker goroutines.
- `PoolManager.GetAllOutputChannels()` exposes `map[string]<-chan *models.Event` (receive-only), enforcing one-way data flow to the broadcaster.

---

### Broadcaster (`internal/delivery`)

**What it does:** For each stream, starts a goroutine that reads from the stream's output channel and fan-outs the event to all subscribed consumers. Uses `SubscriptionManager` to look up which consumers are subscribed to a given stream.

**Fan-out logic per stream:**
```
for event := range outputChan[streamID] {
    msg = NewEventMessage(event)
    subscribers = subscriptionManager.GetSubscribers(streamID)
    for _, consumer := range subscribers {
        consumer.SendMessage(msg)   // non-blocking, drops if buffer full
    }
}
```

**Key design decisions:**
- Each consumer has an internal `send chan *Message` buffer (`SendBufferSize`, default 256). The broadcaster never blocks on a slow consumer — if the buffer is full, the event is dropped for that consumer and `EventsDropped` is incremented.
- Stream goroutines are started lazily when `AddStream` is called, which allows the broadcaster to handle streams created after startup.

---

### Consumer (`internal/delivery`)

**What it does:** Represents one WebSocket client. Runs two goroutines: a **write pump** that drains the `send` channel and writes to the WebSocket connection, and a **read pump** that reads client messages (subscribe/unsubscribe/ping) and dispatches them.

**Write pump:**
```
for {
    select {
    case msg := <-consumer.send:
        conn.SetWriteDeadline(now + writeTimeout)
        conn.WriteMessage(JSON(msg))
    case <-ticker.C:   // ping keepalive
        conn.WriteMessage(websocket.PingMessage, nil)
    }
}
```

**Read pump:**
```
conn.SetReadDeadline(now + readTimeout)
conn.SetPongHandler(resetDeadline)
for {
    _, data, err = conn.ReadMessage()
    msg = ParseClientMessage(data)
    dispatch(msg)   // subscribe / unsubscribe / ping→pong
}
```

**Key design decisions:**
- Two-goroutine pattern (one reader, one writer) is required by gorilla/websocket which is not concurrent-safe on the same connection.
- Pong handler resets the read deadline, providing a keepalive mechanism without a separate ticker goroutine in the read pump.

---

### Metrics Collector (`internal/metrics`)

**What it does:** Implements a pull-based metrics system. A `Registry` stores named `Gauge`, `Counter`, and `Histogram` types. `MetricSource` components expose a `CollectMetrics(registry)` callback. The `Collector` calls all registered sources periodically and populates the registry. The `Exporter` serializes the registry to Prometheus text format at `/metrics`.

**Prometheus metric naming:** All metrics are prefixed with the configured `prefix` (default `sp`). Example: `sp_broker_active_streams`.

**Key design decisions:**
- The platform implements its own lightweight registry rather than importing `prometheus/client_golang`, keeping the dependency surface minimal while still producing standard Prometheus text format output.
- `SnapshotHistory` is a ring buffer (configurable size, default 60 entries) of `Snapshot` structs. This provides a rolling time window for the `/stats` endpoint without unbounded memory growth.
- `ComputeDerived` calculates rate metrics (throughput, error rate) from two consecutive snapshots using simple delta division.

---

### Backpressure Manager (`internal/backpressure`)

**What it does:** Guards the ingestion path with three independent layers:

1. **RateLimiter** — Token-bucket global rate limiter (default 10,000 events/sec, burst 1,000)
2. **ClientRateLimiter** — Per-client-IP token-bucket limiter (default 1,000 events/sec, burst 100)
3. **LoadShedder** — Assigns priority to events by pattern-matching the `type` field; sheds low-priority events when system pressure exceeds configured thresholds
4. **CircuitBreaker** — Named breakers (closed/half-open/open) for wrapping downstream calls
5. **Strategy** — Adaptive buffer-management strategy that selects block/drop/reject based on current pressure level

**Pressure levels:** `None (0%) → Low (50%) → Medium (70%) → High (80%) → Critical (90%)`

**Monitor:** A background goroutine polls registered `PressureSource` implementations at `check_interval_ms`. When the overall level crosses a threshold, it fires `OnPressureChange` and `OnAlert` callbacks.

**Key design decisions:**
- The strategy pattern (`Strategy` interface with `Apply(ctx, event, buffer)`) makes the buffer-overflow response pluggable without changing the manager's interface.
- The adaptive strategy automatically escalates from block → drop_oldest → reject as pressure increases through levels.
- All numeric state in the circuit breaker and rate limiter uses `sync/atomic` operations to avoid mutex contention on the hot ingestion path.

---

### Analytics Engine (`internal/analytics`)

**What it does:** Receives a copy of every ingested event via `analyticsChan` (a non-blocking fan-out from `ingestChan`). Evaluates each event against configured `Rule` definitions, updating `Window` buckets with aggregated values. Provides a query HTTP API at `/analytics/`.

**Window types:**
- **Sliding** — Fixed duration with sub-buckets (`bucket_size`). Older buckets expire as time advances.
- **Tumbling** — Non-overlapping fixed-duration windows. A new window starts when the previous one ends.
- **Session** — A window closes after `session_idle_timeout` of inactivity.

**Aggregation types:** `count`, `sum`, `avg`, `max`, `min`, `rate`, `distinct_count`, `percentile`

**Key design decisions:**
- Events are delivered to the analytics engine via a separate `analyticsChan` using a non-blocking `select { default: drop }`. This ensures analytics never creates back-pressure on the broker or processing pipeline.
- The `Store` is thread-safe using `sync.RWMutex`. Multiple rule evaluations are independent and could be parallelized in the future.
- An expiration goroutine runs every `expiration_interval` seconds to remove stale buckets from sliding windows, preventing unbounded memory growth.

---

### Shutdown Coordinator (`internal/shutdown`)

**What it does:** Orchestrates ordered shutdown of all registered components in response to OS signals. Components are registered with a `Priority` integer (lower = shuts down first). The coordinator iterates in priority order within a `TotalTimeout` budget, giving each component its own `ComponentTimeout`.

**Key design decisions:**
- `sync.Once` ensures `Shutdown()` is idempotent even if called from multiple goroutines.
- After all components stop, `DrainManager` polls registered channel length functions until they reach zero or `DrainTimeout` is exceeded.
- A second SIGINT/SIGTERM triggers `os.Exit(1)` after `ForceExitTimeout` seconds, providing an escape hatch for stuck shutdowns.

---

## Data Flow Walkthrough

The following traces a single event from HTTP POST to WebSocket delivery.

```
Step 1: Client sends HTTP POST /events
        Content-Type: application/json
        Body: {"type":"user.signup","stream_id":"users","payload":{"user_id":"u1"}}

Step 2: CORS middleware adds Access-Control-Allow-Origin: *
        Recovery middleware wraps with defer/recover
        Metrics middleware records request start time
        Logging middleware wraps response writer

Step 3: handleEvent() validates method (POST only)
        Validates Content-Type (application/json)
        Checks Content-Length vs MaxRequestSize
        Decodes JSON into *models.Event
        Assigns event.ID = uuid.New().String()
        Assigns event.Timestamp = time.Now()
        Calls ValidateEvent() → checks type, stream_id, payload

Step 4: Non-blocking send to ingestChan:
          select { case ingestChan <- &event: ... default: 503 }
        If 503 is returned here, the event is rejected at the HTTP layer.

Step 5: Fan-out goroutine (when analytics enabled):
          eventChan   <- event   (blocking, propagates backpressure to broker)
          analyticsChan <- event (non-blocking, drops on full)

Step 6: Broker router goroutine reads from eventChan:
          stream = registry.Lookup("users")
          if not found: stream = registry.Create("users")
          select { case stream.Channel <- event: ... default: drop }

Step 7: WorkerPool worker goroutine reads from stream.Channel:
          result, err = pipeline.Process(ctx, event)
          // Filter: checks allow/deny rules → passes through (empty rules = allow all)
          // Enricher: adds processed_at timestamp and processing_server fields
          select { case outputChan <- result: ... default: drop }

Step 8: Broadcaster stream goroutine reads from outputChan["users"]:
          msg = NewEventMessage(result)
          subscribers = subscriptionManager.GetSubscribers("users")
          for _, consumer := range subscribers:
              consumer.SendMessage(msg)   // non-blocking

Step 9: Consumer write pump reads from consumer.send channel:
          conn.SetWriteDeadline(now + writeTimeout)
          conn.WriteMessage(websocket.TextMessage, JSON(msg))

Step 10: Client WebSocket receives:
          {
            "type": "event",
            "id": "msg-uuid",
            "timestamp": "2026-03-16T...",
            "payload": {
              "stream_id": "users",
              "event_id": "evt-uuid",
              "event_type": "user.signup",
              "data": {"user_id": "u1", "processed_at": "...", "processing_server": "..."},
              "timestamp": "..."
            }
          }
```

---

## Concurrency Model

### Goroutine Inventory

| Goroutine | Owner | Count | Purpose |
|-----------|-------|-------|---------|
| HTTP server | `ingestion.Server` | 1 per request (stdlib) | Handle HTTP requests |
| Fan-out | `main` | 1 (when analytics enabled) | Copy events to eventChan + analyticsChan |
| Router | `broker.Router` | 1 | Route events from eventChan to stream channels |
| Worker | `processor.WorkerPool` | N per stream | Process events through pipeline |
| Broadcaster stream | `delivery.Broadcaster` | 1 per stream | Fan-out events to consumers |
| Consumer write pump | `delivery.Consumer` | 1 per consumer | Write events to WebSocket |
| Consumer read pump | `delivery.Consumer` | 1 per consumer | Read client messages from WebSocket |
| Metrics collector | `metrics.Collector` | 1 | Periodically collect component metrics |
| Metrics reporter | `metrics.Reporter` | 1 | Periodically log metric summaries |
| Backpressure monitor | `backpressure.Monitor` | 1 | Poll pressure sources |
| Analytics consumer | `analytics.Engine` | 1 per input channel | Consume events for analytics |
| Analytics expiration | `analytics.Engine` | 1 | Expire old window buckets |
| Broker stats logger | `main` | 1 | Periodic broker stats logging |

### Channel Pipeline

```
ingestChan (capacity: broker.buffer_size)
    └──► eventChan (capacity: broker.buffer_size)
              └──► stream.Channel × M streams (capacity: broker.buffer_size)
                        └──► outputChan × M streams (capacity: workers.output_buffer_size)
analyticsChan (capacity: broker.buffer_size)
consumer.send × K consumers (capacity: delivery.consumer.send_buffer_size)
```

### Worker Pool Pattern

Each stream gets its own `WorkerPool` with `WorkersPerStream` goroutines (default 4). All workers in a pool share the same input channel (stream.Channel) and output channel. Go's channel semantics provide natural load distribution: idle workers block on receive, and the channel scheduler delivers each event to exactly one worker.

---

## Thread Safety Approach

| Pattern | Usage |
|---------|-------|
| `sync/atomic` | Hot-path counters (`eventsAccepted`, `eventsRejected`, `routedCount`, `droppedCount`, worker stats). Lock-free reads and increments. |
| `sync.RWMutex` | Stream registry (many readers, occasional writer), pool manager pools map, subscription manager, backpressure circuit breaker map. |
| `atomic.Bool` | `running` state on Server, Broker, PoolManager, Consumer, BackpressureManager. CompareAndSwap for start/stop idempotency. |
| Channel ownership | Each channel has exactly one writer goroutine. Channels are closed only by the owning goroutine, preventing double-close panics. |
| `sync.Once` | Shutdown coordinator ensures one-shot execution even under concurrent SIGINT. |
| Context cancellation | Worker pools, analytics engine, and broadcaster stream goroutines exit when their `context.Context` is cancelled. |

---

## Backpressure Flow

An event traverses three independent guards before entering `ingestChan`:

```
POST /events
    │
    ▼
[1] Global Rate Limiter
    token-bucket @ 10,000 req/s (burst 1,000)
    FAIL → 429 Too Many Requests
    │ PASS
    ▼
[2] Per-Client Rate Limiter
    token-bucket @ 1,000 req/s per client IP (burst 100)
    FAIL → 429 Too Many Requests
    │ PASS
    ▼
[3] Load Shedder
    assigns priority from event.type pattern match
    checks current system pressure level
    if pressure ≥ priority's shed threshold → FAIL → 503 Overloaded
    │ PASS
    ▼
[4] Channel Send (ingestChan)
    select { case ingestChan <- event: PASS default: FAIL 503 }
    │ PASS
    ▼
   eventChan → Broker ...
```

When `buffer_utilization` crosses thresholds, the adaptive strategy adjusts:
- `< 50%` (None): Accept all
- `50–70%` (Low): Block briefly (up to `block_timeout_ms`)
- `70–80%` (Medium): Drop oldest events from the buffer
- `80–90%` (High): Drop newest incoming events
- `> 90%` (Critical): Reject immediately with 503

---

## Startup and Shutdown Order

### Startup (sequential in `main.go`)

```
1. Load config.yaml
2. Initialize logger
3. Create channels (eventChan, ingestChan, analyticsChan)
4. Start BackpressureManager
5. Start IngestionServer (goroutine)
6. Start StreamBroker
7. Start PoolManager (creates WorkerPool per existing stream)
8. Start SubscriptionManager + ConsumerManager
9. Register WebSocket handler (/ws)
10. Register static file handler (/)
11. Start Broadcaster + connect output channels
12. Start MetricsCollector + MetricsReporter (if enabled)
13. Register analytics routes + Start AnalyticsEngine (if enabled)
14. Build ShutdownCoordinator + SignalHandler
15. WaitForShutdown() — blocks until SIGINT/SIGTERM
```

### Shutdown (priority order)

| Priority | Component | Timeout | Critical |
|----------|-----------|---------|----------|
| 1 | HTTP Server | 5 s | Yes |
| 2 | Analytics Engine | 5 s | No |
| 3 | Broadcaster | 5 s | No |
| 4 | Consumer Manager | 5 s | No |
| 5 | Pool Manager | 10 s | No |
| 6 | Stream Broker | 10 s | Yes |
| 7 | Backpressure Manager | 3 s | No |
| 8 | Metrics Collector | 3 s | No |
| 9 | Metrics Reporter | 3 s | No |

After all components stop, `DrainManager` polls `len(eventChan)`, `len(ingestChan)`, and `len(analyticsChan)` every 100 ms until empty or until `drain_timeout_seconds` (15 s) elapses.

---

## Error Handling Strategy

The platform uses a combination of sentinel errors, wrapping, and structured logging:

### Sentinel Errors (`internal/models/errors.go`)

All domain errors are defined as package-level `var` values using `errors.New`. This enables `errors.Is` comparison throughout the codebase without string matching.

```go
// Example
if errors.Is(err, models.ErrSystemOverloaded) {
    respondError(w, http.StatusServiceUnavailable, "System overloaded")
}
```

### Error Wrapping

Functions wrap errors with context using `fmt.Errorf("...context: %w", err)`. This preserves the sentinel chain for `errors.Is` while adding call-site context for logging.

### Panic Recovery

The HTTP recovery middleware and each worker's `processEvent` function contain `defer recover()` blocks. Panics are logged with full context (path, method, panic value) and converted to 500 responses or `ErrFailed` worker stats increments. No panic escapes to the top-level goroutine.

### Non-Critical Component Failures

Components marked `Critical: false` in the shutdown registry log errors but do not abort the shutdown sequence. Only components marked `Critical: true` (HTTP Server, Broker) cause the shutdown report to be marked as failed.

### Structured Logging

All errors are logged using `zerolog` with contextual fields:

```go
log.Error().
    Err(err).
    Str("component", "StreamBroker").
    Str("stream_id", streamID).
    Msg("Failed to route event")
```
