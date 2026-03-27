# Component Interaction

## Dependency Graph

```
                    ┌────────────────┐
                    │   main.go      │
                    │   (wiring)     │
                    └───────┬────────┘
                            │ creates all components
           ┌────────────────┼────────────────────────────┐
           │                │                             │
           ▼                ▼                             ▼
  ┌────────────────┐ ┌─────────────┐           ┌──────────────┐
  │ Config         │ │ Ingestion   │           │ Backpressure │
  │ (loaded first) │ │ Server      │           │ Manager      │
  └───────┬────────┘ └──────┬──────┘           └──────────────┘
          │                 │ eventChan
          │                 ▼
          │          ┌─────────────┐        ┌──────────────────┐
          │          │   Broker    │◄───────│ PoolManager      │
          │          │             │ Stream │ (StreamProvider)  │
          │          └──────┬──────┘Provider└────────┬─────────┘
          │                 │                        │
          │        stream channels              output channels
          │                 │                        │
          │                 ▼                        ▼
          │          ┌─────────────┐        ┌──────────────────┐
          │          │ WorkerPool  │        │  Broadcaster     │
          │          │ (per stream)│───────►│  (fan-out)       │
          │          └─────────────┘        └────────┬─────────┘
          │                                          │
          │                                          ▼
          │                                 ┌──────────────────┐
          │                                 │ ConsumerManager   │
          │                                 └────────┬─────────┘
          │                                          │
          │                                          ▼
          │                                 ┌──────────────────┐
          │                                 │ SubscriptionMgr  │
          │                                 └──────────────────┘
          │
          ▼
  ┌────────────────────────────────────────────────────────────┐
  │ Metrics Collector ◄── RegisterSource() ── all components   │
  │ Metrics Reporter  ◄── Collector + SnapshotHistory          │
  │ Metrics Exporter  ◄── Collector + History + HealthChecker  │
  └────────────────────────────────────────────────────────────┘
```

## Interface Contracts

### shutdown.Component (all 9 components)

```
┌──────────────────────┐
│  <<interface>>       │
│  Component           │
├──────────────────────┤
│ + Name() string      │
│ + Shutdown(ctx) error│
│ + IsRunning() bool   │
└──────────────────────┘
         ▲
         │ implements
    ┌────┼──────┬──────────┬──────────┬──────────┐
    │    │      │          │          │          │
  Server Broker PoolMgr  ConsMgr  Broadcaster  ...
```

### metrics.MetricSource (6 components)

```
┌───────────────────────────────────┐
│  <<interface>>                    │
│  MetricSource                    │
├───────────────────────────────────┤
│ + CollectMetrics(registry)       │
│ + ComponentName() string         │
└───────────────────────────────────┘
         ▲
         │ implements
    ┌────┼──────┬──────────┬──────────┬──────────┐
    │    │      │          │          │          │
  Server Broker PoolMgr  ConsMgr  Broadcaster  Engine
```

### processor.Processor (Filter, Transform, Enrich)

```
┌─────────────────────────────────────────────┐
│  <<interface>>                               │
│  Processor                                  │
├─────────────────────────────────────────────┤
│ + Name() string                             │
│ + IsEnabled() bool                          │
│ + Process(ctx, event) (*Event, error)       │
│ + GetStats() ProcessorStats                 │
└─────────────────────────────────────────────┘
         ▲
    ┌────┼──────────┬──────────────┐
    │               │              │
  Filter       Transform      Enricher
```

## Message Passing (Channels)

```
Component A ──chan *Event──► Component B

All inter-component communication uses typed Go channels.
No shared memory on the hot path. No locks needed for event flow.

Channel buffer sizes are configurable via YAML config.
```
