# Shutdown Sequence

## Signal Handling

```
  SIGINT / SIGTERM (first signal)
         │
         ▼
  ┌───────────────────────┐
  │  SignalHandler         │
  │  WaitForShutdown()     │──► triggers Coordinator.Shutdown()
  └───────────────────────┘
         │
         │  (if second signal arrives)
         ▼
  ┌───────────────────────┐
  │  os.Exit(1)           │
  │  Force immediate exit  │
  └───────────────────────┘
```

## Shutdown Order (Priority-Based)

```
Priority 1 ──→ HTTPServer.Shutdown()
               │ Stop accepting new HTTP requests
               │ Wait for in-flight requests to complete
               ▼
Priority 2 ──→ AnalyticsEngine.Shutdown()
               │ Stop processing analytics events
               │ Flush pending windows
               ▼
Priority 3 ──→ Broadcaster.Shutdown()
               │ Stop fan-out delivery
               │ Close stream readers
               ▼
Priority 4 ──→ ConsumerManager.Shutdown()
               │ Send close frames to all WebSocket clients
               │ Deregister all consumers
               ▼
Priority 5 ──→ PoolManager.Shutdown()
               │ Stop all worker pools
               │ Drain per-stream queues
               ▼
Priority 6 ──→ StreamBroker.Shutdown()
               │ Stop router goroutine
               │ Close all stream channels
               ▼
Priority 7 ──→ BackpressureManager.Shutdown()
               │ Stop pressure monitor
               ▼
Priority 8 ──→ MetricsCollector.Shutdown()
               │ Final metrics collection
               ▼
Priority 9 ──→ MetricsReporter.Shutdown()
               │ Final log report
               ▼
         ──→ DrainManager.DrainAll()
               │ Wait for eventChan to empty
               │ Wait for ingestChan to empty (if analytics)
               │ Wait for analyticsChan to empty (if analytics)
               ▼
         ──→ Shutdown Complete
               │ Generate ShutdownReport
               │ Log final stats
```

## Coordinator Logic

```
Coordinator.Shutdown(ctx):
  1. sync.Once ensures single execution
  2. Get components sorted by priority (ascending)
  3. For each component:
     a. Create component-specific context with timeout
     b. Call component.Shutdown(ctx)
     c. Record result (success, error, timeout, duration)
     d. Log progress if configured
  4. Call DrainManager.DrainAll(ctx)
  5. Build ShutdownReport with all results
  6. Return report
```

## Shutdown Report

```json
{
  "total_duration": "1.234s",
  "components": [
    {"name": "HTTPServer",       "status": "success", "duration": "0.150s"},
    {"name": "AnalyticsEngine",  "status": "success", "duration": "0.080s"},
    {"name": "Broadcaster",      "status": "success", "duration": "0.050s"},
    {"name": "ConsumerManager",  "status": "success", "duration": "0.200s"},
    {"name": "ProcessorPoolManager", "status": "success", "duration": "0.100s"},
    {"name": "StreamBroker",     "status": "success", "duration": "0.300s"},
    {"name": "BackpressureManager",  "status": "success", "duration": "0.010s"},
    {"name": "MetricsCollector", "status": "success", "duration": "0.020s"},
    {"name": "MetricsReporter",  "status": "success", "duration": "0.010s"}
  ],
  "drain_results": [
    {"channel": "eventChan",     "remaining": 0, "drained": true},
    {"channel": "ingestChan",    "remaining": 0, "drained": true},
    {"channel": "analyticsChan", "remaining": 0, "drained": true}
  ]
}
```

## Timeout Hierarchy

```
Total Timeout (shutdown.timeout_seconds = 30s)
  │
  ├── Component Timeout (component_timeout_seconds = 10s, default)
  │     ├── HTTPServer:   5s (override)
  │     ├── Broker:      10s (override)
  │     ├── Processor:   10s (default)
  │     └── ...
  │
  ├── Drain Timeout (drain_timeout_seconds = 10s)
  │
  └── Force Exit (force_exit_timeout_seconds = 5s)
        Triggers on second SIGINT/SIGTERM
```
