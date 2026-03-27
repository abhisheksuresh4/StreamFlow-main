# Performance Documentation

## Table of Contents

1. [Performance Targets](#performance-targets)
2. [Benchmark Results](#benchmark-results)
3. [Load Test Results](#load-test-results)
4. [Bottleneck Analysis](#bottleneck-analysis)
5. [Tuning Recommendations](#tuning-recommendations)
6. [Profiling](#profiling)

---

## Performance Targets

| Metric | Target | Notes |
|--------|--------|-------|
| Event ingestion throughput | 10,000+ events/sec | Single instance, 8 cores |
| Event routing (broker) | 100,000+ events/sec | Channel-based, zero-copy |
| Processing pipeline | 50,000+ events/sec | Filter + Enrich per event |
| End-to-end latency (p50) | < 5 ms | HTTP in → WS out |
| End-to-end latency (p95) | < 20 ms | Under sustained load |
| End-to-end latency (p99) | < 50 ms | Under sustained load |
| WebSocket fan-out | 1,000+ consumers | Per stream |
| Memory per consumer | < 64 KB | Steady state |
| Startup time | < 500 ms | Config load → ready |
| Graceful shutdown | < 30 s | All components drained |

---

## Benchmark Results

Run benchmarks to get numbers for your hardware:

```bash
make test-bench
```

### Expected Results (Reference: 8-core, 16 GB RAM)

| Benchmark | ops/sec | ns/op | allocs/op | bytes/op |
|-----------|---------|-------|-----------|----------|
| `EventIngestion` | ~40,000 | ~25,000 | ~15 | ~4,096 |
| `EventIngestion_Parallel` | ~100,000 | ~10,000 | ~15 | ~4,096 |
| `EventValidation` | ~5,000,000 | ~200 | 0 | 0 |
| `EventClone` | ~2,000,000 | ~500 | ~5 | ~512 |
| `EventRouting` | ~1,000,000 | ~1,000 | 0 | 0 |
| `StreamLookup` | ~20,000,000 | ~50 | 0 | 0 |
| `FilterProcessor` | ~5,000,000 | ~200 | ~1 | ~64 |
| `PipelineFull` | ~2,000,000 | ~500 | ~5 | ~512 |
| `BufferedChannelSend` | ~50,000,000 | ~20 | 0 | 0 |
| `AtomicIncrement` | ~200,000,000 | ~5 | 0 | 0 |
| `MutexLockUnlock` | ~50,000,000 | ~20 | 0 | 0 |

> **Note:** These are reference numbers. Actual results depend on hardware, OS, and Go version.

---

## Load Test Results

Run load tests:

```bash
make test-load
```

### Expected Results

| Scenario | Duration | Target Rate | Throughput | p50 | p95 | Errors |
|----------|----------|-------------|------------|-----|-----|--------|
| Sustained | 10s | 1,000/s | ~950/s | ~2ms | ~10ms | < 0.1% |
| Burst | ~5s | 5,000 total | ~3,000/s | ~5ms | ~25ms | < 1% |
| Concurrent | — | 50×100 | ~2,000/s | ~3ms | ~15ms | < 1% |
| Many Streams | — | 30×50 | ~1,500/s | ~3ms | ~12ms | < 2% |
| Large Payload | — | 200×5KB | ~500/s | ~8ms | ~30ms | < 5% |

---

## Bottleneck Analysis

### Hot Path

```
HTTP handler → JSON decode → channel send → broker route → channel send →
worker pool recv → pipeline process → channel send → broadcaster fanout →
per-consumer send → WS write
```

### Known Bottlenecks

1. **JSON decode/encode** — Most CPU time in ingestion and delivery. Consider switching to `json-iterator` or `sonic` for production workloads.

2. **Channel contention** — The main `eventChan` is a single-producer (HTTP) multi-consumer (broker) bottleneck. Increasing buffer size helps absorb bursts but doesn't increase steady-state throughput.

3. **WebSocket writes** — Each consumer gets a dedicated write goroutine, but `websocket.WriteMessage` holds a write lock. Fan-out to 1000+ consumers on a single event can take milliseconds.

4. **GC pauses** — Large numbers of small allocations (event payloads, map copies) increase GC pressure. The enricher's `Clone()` is the main source.

---

## Tuning Recommendations

### For Higher Throughput

| Knob | Setting | Effect |
|------|---------|--------|
| `broker.buffer_size` | 10,000+ | Absorbs burst traffic |
| `workers.pool_size` | NumCPU / 2 | Parallelizes processing |
| `GOMAXPROCS` | NumCPU | Use all cores (Go default) |
| `delivery.consumer.send_buffer_size` | 512+ | Reduces broadcaster blocking |
| `delivery.broadcaster.drop_on_full` | `true` | Prevents slow consumer blocking |

### For Lower Latency

| Knob | Setting | Effect |
|------|---------|--------|
| `broker.buffer_size` | 100–500 | Less queuing delay |
| `workers.pool_size` | 1–2 | Less scheduling overhead |
| `delivery.broadcaster.delivery_timeout` | 1 | Fast timeout for slow consumers |

### For Stability

| Knob | Setting | Effect |
|------|---------|--------|
| `backpressure.enabled` | `true` | Prevent unbounded growth |
| `backpressure.strategy` | `adaptive` | Auto-adjust to load |
| `backpressure.rate_limiter.enabled` | `true` | Cap ingestion rate |

---

## Profiling

### CPU Profile

```bash
go test ./test/benchmark/... -bench=BenchmarkEventIngestion -cpuprofile=cpu.prof
go tool pprof -http=:6060 cpu.prof
```

### Memory Profile

```bash
go test ./test/benchmark/... -bench=BenchmarkEventIngestion -memprofile=mem.prof
go tool pprof -http=:6060 mem.prof
```

### Runtime Profiling

Add to `main.go` for production profiling:

```go
import _ "net/http/pprof"

// In main(), before server starts:
go func() {
    http.ListenAndServe("localhost:6060", nil)
}()
```

Then: `go tool pprof http://localhost:6060/debug/pprof/profile?seconds=30`

### Trace

```bash
go test ./test/benchmark/... -bench=BenchmarkPipelineFull -trace=trace.out
go tool trace trace.out
```
