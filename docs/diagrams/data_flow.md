# Data Flow

## Event Lifecycle

```
 Client POST /events
       │
       ▼
 ┌─────────────────────────────────────────────┐
 │ 1. HTTP Ingestion                            │
 │    • Content-Type check                      │
 │    • Size limit check (max_request_size)     │
 │    • JSON decode                             │
 │    • Event validation (type, stream_id, etc) │
 │    • UUID assignment                         │
 │    • Timestamp assignment                    │
 └──────────────────┬──────────────────────────┘
                    │ *models.Event
                    ▼
 ┌──────────────────────────────────────┐
 │ 2. Event Channel (ingestChan)        │
 │    buffered: broker.buffer_size      │
 │                                      │
 │    When analytics enabled:           │
 │    ingestChan → fan-out goroutine    │
 │      ├→ eventChan (broker)           │
 │      └→ analyticsChan (analytics)    │
 └──────────────────┬───────────────────┘
                    │
                    ▼
 ┌──────────────────────────────────────┐
 │ 3. Broker Router (goroutine)         │
 │    Reads eventChan continuously      │
 │    Routes by event.StreamID:         │
 │    • Lookup stream in registry       │
 │    • Auto-create if not found        │
 │    • Send to stream.Channel          │
 └──────────────────┬───────────────────┘
                    │ stream.Channel (per stream)
                    ▼
 ┌──────────────────────────────────────┐
 │ 4. Worker Pool (N workers/stream)    │
 │    Worker reads from stream.Channel  │
 │    Runs pipeline:                    │
 │                                      │
 │    ┌──────────┐                      │
 │    │  Filter  │ pass/drop            │
 │    └────┬─────┘                      │
 │         │                            │
 │    ┌────▼──────┐                     │
 │    │ Transform │ modify fields       │
 │    └────┬──────┘                     │
 │         │                            │
 │    ┌────▼──────┐                     │
 │    │  Enrich   │ add metadata        │
 │    └────┬──────┘                     │
 │         │                            │
 │    Output → outputChan[streamID]     │
 └──────────────────┬───────────────────┘
                    │
                    ▼
 ┌──────────────────────────────────────┐
 │ 5. Broadcaster                       │
 │    Reads outputChan[streamID]        │
 │    For each event:                   │
 │    • Get subscribers for streamID    │
 │    • For each subscriber:            │
 │      • Serialize event to JSON       │
 │      • Send to consumer send buffer  │
 │      • Drop if buffer full           │
 └──────────────────┬───────────────────┘
                    │
                    ▼
 ┌──────────────────────────────────────┐
 │ 6. Consumer Write Pump               │
 │    Per-consumer goroutine reads      │
 │    from send buffer                  │
 │    Writes JSON frame to WebSocket    │
 │    Handles ping/pong keepalive       │
 └──────────────────────────────────────┘
                    │
                    ▼
              WebSocket Client
```

## Channel Map

```
ingestChan ──┬──→ eventChan ──→ Broker Router ──→ stream["users"].Channel ──→ workers ──→ output["users"]
             │                                  → stream["orders"].Channel ──→ workers ──→ output["orders"]
             │                                  → stream["default"].Channel ─→ workers ──→ output["default"]
             │
             └──→ analyticsChan ──→ Analytics Engine (when enabled)
```

## Fan-out Detail

```
                  output["users"]
                       │
              ┌────────┤ Broadcaster
              │        │ GetConsumersForStream("users")
              ▼        ▼
         Consumer A   Consumer B   Consumer C
         (send buf)   (send buf)   (send buf)
              │            │            │
              ▼            ▼            ▼
          WS conn      WS conn     WS conn
```
