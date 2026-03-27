# System Overview

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        STREAMING PLATFORM — GO                               │
│                                                                              │
│    HTTP Producers ───────────────────────────  WebSocket Consumers           │
│    (POST /events)                              (GET /ws)                     │
│         │                                           ▲                        │
│         ▼                                           │                        │
│  ┌─────────────────┐         ┌─────────────────────────────────────────┐    │
│  │  Ingestion       │         │  Delivery Layer                         │    │
│  │  Server          │         │  ┌────────────┐  ┌───────────────────┐ │    │
│  │  (Phase 2)       │         │  │ Consumer   │  │   Broadcaster     │ │    │
│  │  • POST /events  │         │  │ Manager    │  │   (fan-out)       │ │    │
│  │  • GET /health   │         │  └────────────┘  └────────┬──────────┘ │    │
│  │  • Validation    │         │  ┌────────────┐           │            │    │
│  │  • Middleware     │         │  │ Subscription│          │            │    │
│  └────────┬─────────┘         │  │ Manager    │           │            │    │
│           │                   │  └────────────┘           │            │    │
│           ▼                   └───────────────────────────┼────────────┘    │
│  ┌─────────────────┐                                      │                 │
│  │  Event Channel   │                                      │                 │
│  │  (buffered chan)  │                                      │                 │
│  └────────┬─────────┘                                      │                 │
│           │                                                │                 │
│           ▼                                                │                 │
│  ┌─────────────────────────────────────────────┐          │                 │
│  │  Stream Broker (Phase 3)                     │          │                 │
│  │  ┌───────────┐ ┌───────┐ ┌───────┐          │          │                 │
│  │  │ Router    │ │Stream │ │Stream │ ...       │          │                 │
│  │  │ goroutine │→│  A    │ │  B    │           │          │                 │
│  │  └───────────┘ └───┬───┘ └───┬───┘          │          │                 │
│  └─────────────────────┼────────┼───────────────┘          │                 │
│                        │        │                          │                 │
│                        ▼        ▼                          │                 │
│  ┌─────────────────────────────────────────────┐          │                 │
│  │  Processor Pool Manager (Phase 4)            │          │                 │
│  │  ┌─────────────────────────┐                │          │                 │
│  │  │ Pipeline per worker:    │                │          │                 │
│  │  │ Filter → Transform →   │                │──────────┘                 │
│  │  │ Enrich                  │                │  output channels            │
│  │  └─────────────────────────┘                │                            │
│  │  N workers per stream                        │                            │
│  └──────────────────────────────────────────────┘                            │
│                                                                              │
│  ┌──────────────────────────────────────────────────────────────────────┐   │
│  │                     Cross-Cutting Concerns                            │   │
│  │                                                                       │   │
│  │  Metrics (Phase 6)    Backpressure (Phase 7)   Analytics (Phase 8)   │   │
│  │  • /metrics           • Rate limiter            • Sliding windows    │   │
│  │  • /stats             • Circuit breaker         • Tumbling windows   │   │
│  │  • Health checks      • Load shedder            • Session windows    │   │
│  │                                                                       │   │
│  │  Shutdown (Phase 9)   Config (Phase 1)          Logging (zerolog)    │   │
│  │  • 9-step ordered     • YAML config             • Structured JSON    │   │
│  │  • Channel drain      • Validation              • Console/text       │   │
│  └──────────────────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────────────┘
```

## Component Summary

| Component | Package | Phase | Goroutines |
|-----------|---------|-------|------------|
| Ingestion Server | `internal/ingestion` | 2 | 1 (HTTP listener) + N (per request) |
| Stream Broker | `internal/broker` | 3 | 1 (router) |
| Pool Manager | `internal/processor` | 4 | N × streams (worker pools) |
| Consumer Manager | `internal/delivery` | 5 | 1 (cleanup) |
| Broadcaster | `internal/delivery` | 5 | 1 per stream (fanout reader) |
| Metrics Collector | `internal/metrics` | 6 | 1 (periodic collection) |
| Metrics Reporter | `internal/metrics` | 6 | 1 (periodic log) |
| Backpressure Mgr | `internal/backpressure` | 7 | 1 (monitor) |
| Analytics Engine | `internal/analytics` | 8 | 1+ (input readers + expiration) |
| Shutdown Coord | `internal/shutdown` | 9 | 0 (triggered on signal) |
