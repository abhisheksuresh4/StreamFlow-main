# StreamFlow — Real-Time Data Streaming Platform

### A High-Performance Event Streaming System Built in Go

**Authors:** Anirudh G & Abhishek Suresh  
**Course:** MCA — III Trimester (Go Programming)  
**Technology:** Go (Golang) 1.25  
**Repository:** [Streaming-Platform-GO](https://github.com/Anirudh-Gonnuri/Streaming-Platform-GO)

---

## 1. Introduction & Motivation

### What is StreamFlow?

StreamFlow is a **real-time data streaming platform** built entirely in Go that can ingest, process, route, and deliver high-volume event streams to connected consumers — all in real time.

### Why is it Needed?

Modern applications generate massive streams of data — user clicks, IoT sensor readings, financial transactions, system logs — that need to be:

- **Ingested** at high throughput (thousands of events per second)
- **Processed** concurrently with filtering, enrichment, and transformation
- **Routed** to the right subscribers instantly
- **Analyzed** in real time with sliding-window aggregations
- **Monitored** for health, latency, and throughput

Existing solutions like Apache Kafka or RabbitMQ are powerful but heavy, requiring JVM clusters and complex infrastructure. StreamFlow demonstrates that a **lightweight, single-binary Go server** can deliver production-grade streaming with zero external dependencies.

### Real-World Use Cases

| Use Case | How StreamFlow Helps |
|---|---|
| **E-Commerce** | Track orders, payments, and user sessions in real time |
| **IoT / Telemetry** | Ingest sensor data and aggregate metrics per device |
| **Live Chat / Notifications** | Broadcast messages to WebSocket-connected clients |
| **System Monitoring** | Collect logs/metrics and alert on anomalies |
| **Financial Trading** | Stream market events with backpressure protection |
| **Gaming** | Deliver real-time game state updates to players |

---

## 2. Architecture Overview

```
┌──────────────────────────────────────────────────────────────────┐
│                        StreamFlow Platform                       │
│                                                                  │
│  ┌─────────┐   ┌──────────┐   ┌──────────┐   ┌──────────────┐  │
│  │  HTTP    │──▶│  Stream  │──▶│  Worker  │──▶│  WebSocket   │  │
│  │ Ingest  │   │  Broker  │   │  Pools   │   │  Broadcast   │  │
│  │  API    │   │ (Router) │   │(Pipeline)│   │  (Delivery)  │  │
│  └─────────┘   └──────────┘   └──────────┘   └──────────────┘  │
│       │              │              │                │           │
│       ▼              ▼              ▼                ▼           │
│  Validation     Topic-Based    Filter →         Fan-out to      │
│  Rate Limit     Routing        Enrich →         Subscribers     │
│  Backpressure   Buffering      Transform        Per-Topic       │
│                                                                  │
│  ┌──────────┐   ┌──────────┐   ┌──────────┐   ┌──────────────┐  │
│  │Analytics │   │ Metrics  │   │  Health   │   │  Graceful    │  │
│  │ Engine   │   │Collector │   │  Checker  │   │  Shutdown    │  │
│  └──────────┘   └──────────┘   └──────────┘   └──────────────┘  │
└──────────────────────────────────────────────────────────────────┘
```

### Data Flow

```
Producer ──POST /events──▶ Ingestion ──▶ Broker ──▶ Worker Pool ──▶ Broadcaster ──▶ Consumer (WebSocket)
                              │                                          │
                              ▼                                          ▼
                        Analytics Engine                          Dashboard UI
                    (sliding/tumbling windows)                 (real-time metrics)
```

---

## 3. Key Features & Go Concepts Demonstrated

### 3.1 High-Throughput Event Ingestion (Phase 2)
- REST API (`POST /events`) accepting JSON events
- Input validation (type, stream_id, payload)
- Request size limits (1 MB default)
- **Go Concepts:** `net/http`, JSON marshalling, middleware pattern

### 3.2 Stream Broker & Routing (Phase 3)
- Topic-based event routing (events are routed to named streams)
- Auto-creation of new topics on first publish
- Configurable buffer sizes per stream (1000 events)
- **Go Concepts:** `channels`, `goroutines`, `select`, fan-out pattern

### 3.3 Concurrent Processing Pipeline (Phase 4)
- Worker pool model with configurable concurrency (4 workers per stream)
- Pipeline processors: **Filter → Enrich → Transform**
- Enrichment adds `processed_at` timestamps and `server_id`
- **Go Concepts:** Worker pool pattern, `sync.WaitGroup`, pipeline composition

### 3.4 Real-Time Consumer Delivery (Phase 5)
- **WebSocket** connections for push-based delivery
- Subscription management — consumers subscribe to specific topics
- Broadcaster with fan-out to all matching consumers
- Connection lifecycle: connect → subscribe → receive → unsubscribe → disconnect
- **Go Concepts:** `gorilla/websocket`, concurrent map access, `sync.RWMutex`

### 3.5 Metrics & Observability (Phase 6)
- **Prometheus-compatible** metrics endpoint (`/metrics`)
- Full statistics API (`/stats`) exposing:
  - Ingestion: events total, accepted, rejected, p50/p95/p99 latency
  - Broker: events routed, dropped, active streams
  - Processor: processed, succeeded, failed, filtered
  - Delivery: broadcast, delivered, dropped, active consumers
  - System: goroutines, heap, GC runs, uptime
- Health checks (memory threshold, goroutine limits)
- **Go Concepts:** `runtime.MemStats`, atomic counters, metric registry pattern

### 3.6 Backpressure & Stability (Phase 7)
- **Adaptive strategy** that switches behavior based on system pressure
- Circuit breaker (trip after failures, auto-recover)
- Rate limiter — global (10,000 evt/s) and per-client (1,000 evt/s)
- Load shedder with priority-based event classification:
  - Critical → High → Medium → Low → Best-Effort
- 4 pressure levels: Low (50%) → Medium (70%) → High (80%) → Critical (90%)
- **Go Concepts:** Token bucket, state machines, `sync/atomic`

### 3.7 Real-Time Analytics Engine (Phase 8 — Innovation Feature)
- **Sliding windows** — aggregate over last N minutes (overlapping buckets)
- **Tumbling windows** — fixed, non-overlapping time periods
- **Session windows** — group events by user activity with idle timeout
- Aggregation functions: count, sum, avg, min, max, rate, distinct_count, percentiles (p50/p95/p99), stddev
- Group-by dimensions (by event_type, stream, user_id)
- Query API with Top-N, time series, and summary endpoints
- 3 pre-configured rules:
  - `events_per_minute` — global event throughput monitoring
  - `order_revenue` — revenue tracking with order aggregations
  - `user_sessions` — session tracking with unique user counts
- **Go Concepts:** Time-bucketed data structures, concurrent aggregation, fluent builder pattern

### 3.8 Graceful Shutdown (Phase 9)
- Coordinated multi-phase shutdown via OS signals (SIGINT/SIGTERM)
- Priority-ordered component shutdown:
  1. HTTP Server → 2. Analytics → 3. Broadcaster → 4. Consumers → 5. Workers → 6. Broker → 7. Backpressure → 8-9. Metrics
- Channel draining — ensures in-flight events are processed before exit
- Per-component timeouts to prevent hangs
- Force exit on second SIGINT
- **Go Concepts:** `os/signal`, `context.WithTimeout`, `sync.WaitGroup`, channel draining

---

## 4. Web Dashboard

StreamFlow includes a **built-in monitoring dashboard** served at `http://localhost:8080/` featuring:

| Section | Description |
|---|---|
| **Cluster Overview** | KPI cards (messages/sec, active topics, consumers, delivered), event pipeline visualization, system resources (goroutines, heap, CPU, uptime), request latency (p50/p95/p99), error/rejection rates |
| **Topics** | Table of active streams with message counts, buffer depth, and utilization bars |
| **Consumers** | Active consumer count, subscription management (subscribe/unsubscribe), delivery statistics |
| **Live Messages** | Real-time WebSocket event feed with auto-scroll, event type badges, payload preview |
| **Producer** | Compose & publish events directly from the UI, 6 built-in templates (Chat, Order, Alert, Metric, User, Payment) |
| **Analytics** | Analytics engine dashboard with rule configurations, live window results (count, sum, avg, rate, min, max, percentiles), per-window bucket counts |
| **Metrics** | Full platform metrics — Ingestion, Broker, Processor, Delivery, System, and Derived metrics |
| **Activity Log** | WebSocket event log with connection activity and error tracking |

---

## 5. API Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| `POST` | `/events` | Publish an event to a topic |
| `GET` | `/ws?streams=X,Y` | WebSocket connection for real-time delivery |
| `GET` | `/stats` | Full platform statistics (JSON) |
| `GET` | `/metrics` | Prometheus-compatible metrics |
| `GET` | `/health` | Health check endpoint |
| `GET` | `/analytics/rules` | List all analytics rules |
| `GET` | `/analytics/query` | Execute an analytics query |
| `GET` | `/analytics/summary` | Full analytics summary with results |
| `GET` | `/analytics/timeseries` | Time series data for a window |
| `GET` | `/analytics/top` | Top-N query results |
| `GET` | `/analytics/stats` | Analytics engine statistics |

---

## 6. Technology Stack

| Component | Technology |
|-----------|-----------|
| **Language** | Go 1.25 |
| **HTTP Server** | `net/http` (standard library) |
| **WebSocket** | `gorilla/websocket` |
| **Logging** | `rs/zerolog` (structured JSON/text logging) |
| **Configuration** | `gopkg.in/yaml.v3` (YAML config files) |
| **UUID Generation** | `google/uuid` |
| **Frontend** | Vanilla HTML/CSS/JavaScript (single-page app) |
| **Containerization** | Docker (Dockerfile included) |
| **Build System** | GNU Make (Makefile with build, test, run, coverage targets) |

**Zero external infrastructure required** — no database, no message queue, no Redis.

---

## 7. Project Structure

```
streaming-platform-go/
├── cmd/server/
│   └── main.go                  # Application entry point (689 lines)
├── internal/
│   ├── models/                  # Core data models (Event, Stream, Consumer)
│   ├── config/                  # YAML configuration loader
│   ├── ingestion/               # HTTP server, handlers, validation, middleware
│   ├── broker/                  # Stream broker, topic routing, stream manager
│   ├── processor/               # Worker pools, pipeline, filter/enrich/transform
│   ├── delivery/                # WebSocket, consumer management, broadcaster
│   ├── metrics/                 # Collector, exporter, health, registry, reporter
│   ├── backpressure/            # Circuit breaker, rate limiter, load shedder
│   ├── analytics/               # Windows, aggregators, query engine, rules, store
│   └── shutdown/                # Coordinator, signal handler, drain manager
├── web/static/
│   └── index.html               # Dashboard frontend (~1600 lines)
├── configs/
│   └── config.yaml              # Application configuration (267 lines)
├── Dockerfile                   # Container build
├── Makefile                     # Build automation
└── README.md                    # Quick start guide
```

---

## 8. Codebase Statistics

| Metric | Value |
|--------|-------|
| **Source Files (Go)** | 95 files |
| **Source Lines of Code** | ~11,200 lines |
| **Test Lines of Code** | ~10,100 lines |
| **Test Coverage** | Comprehensive unit tests for all modules |
| **Internal Packages** | 10 packages |
| **Frontend** | ~1,600 lines (HTML/CSS/JS) |
| **Config** | 267 lines (YAML) |
| **Total Project** | ~23,000+ lines |

---

## 9. Go Concurrency Patterns Used

| Pattern | Where Used |
|---------|-----------|
| **Goroutines** | Worker pools, broadcaster fan-out, periodic stats, shutdown coordination |
| **Channels** | Event pipeline (ingestion → broker → processor → delivery), drain management |
| **Select** | Non-blocking sends, timeout handling, signal handling |
| **sync.Mutex / RWMutex** | Consumer registry, subscription map, analytics window buckets |
| **sync.WaitGroup** | Worker pool lifecycle, shutdown coordination |
| **sync/atomic** | Lock-free counters (events processed, delivered, dropped) |
| **context.Context** | HTTP request lifecycle, graceful shutdown with timeouts |
| **Fan-out / Fan-in** | Event broadcast to multiple consumers, analytics fan-out |
| **Pipeline** | Filter → Enrich → Transform processor chain |
| **Worker Pool** | Configurable workers per stream with job queues |
| **Circuit Breaker** | Failure detection with half-open recovery state |
| **Token Bucket** | Rate limiting (global + per-client) |

---

## 10. How to Run

### Prerequisites
- Go 1.21+ installed
- Make (optional)

### Quick Start
```bash
# Clone and enter directory
git clone https://github.com/Anirudh-Gonnuri/Streaming-Platform-GO.git
cd Streaming-Platform-GO

# Install dependencies
go mod download

# Build
make build

# Run the platform
make run
```

### Access
- **Dashboard:** http://localhost:8080/
- **API:** http://localhost:8080/events
- **Metrics:** http://localhost:8080/metrics
- **Stats:** http://localhost:8080/stats

### Publish a Test Event
```bash
curl -X POST http://localhost:8080/events \
  -H "Content-Type: application/json" \
  -d '{
    "type": "order.created",
    "stream_id": "orders",
    "payload": {
      "order_id": "ORD-1234",
      "item": "Widget",
      "amount": 49.99
    }
  }'
```

### Run Tests
```bash
make test           # Run all tests
make test-race      # With race detector
make test-coverage  # Generate coverage report
```

---

## 11. Development Phases

| Phase | Component | Status |
|-------|-----------|--------|
| Phase 1 | Foundation & Project Setup | ✅ Complete |
| Phase 2 | Event Ingestion Module (HTTP API) | ✅ Complete |
| Phase 3 | Stream Broker (Topic Routing) | ✅ Complete |
| Phase 4 | Concurrent Processing (Worker Pools) | ✅ Complete |
| Phase 5 | Consumer Delivery (WebSocket) | ✅ Complete |
| Phase 6 | Metrics & Observability (Prometheus) | ✅ Complete |
| Phase 7 | Backpressure & Stability | ✅ Complete |
| Phase 8 | Analytics Engine (Innovation Feature) | ✅ Complete |
| Phase 9 | Graceful Shutdown | ✅ Complete |
| Phase 10 | Testing & Documentation | ✅ Complete |

---

## 12. Conclusion

StreamFlow demonstrates that **Go's concurrency model** (goroutines, channels, select) is ideally suited for building high-performance streaming systems. Key achievements:

- ✅ **10,000+ events/sec** ingestion throughput
- ✅ **Real-time delivery** via WebSocket push
- ✅ **Production-grade** backpressure, rate limiting, and circuit breaking
- ✅ **Zero external dependencies** — single binary, no JVM, no database
- ✅ **Real-time analytics** with sliding/tumbling/session windows
- ✅ **Full observability** with Prometheus metrics and built-in dashboard
- ✅ **Graceful shutdown** with zero data loss
- ✅ **23,000+ lines** of well-structured, tested Go code

The project showcases advanced Go programming concepts including concurrent design patterns, channel-based communication, graceful lifecycle management, and production-ready error handling — all in a clean, modular architecture.

---

*Built with ❤️ in Go*
