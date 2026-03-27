# Backpressure Flow

## Three-Layer Protection

```
                     Incoming HTTP Request
                            │
                            ▼
              ┌─────────────────────────────┐
              │  Layer 1: Rate Limiter      │
              │  Token bucket algorithm     │
              │                             │
              │  Global: 10,000 tokens/sec  │
              │  Per-client: 1,000 t/s      │
              │                             │
              │  ► Allow? → continue        │
              │  ► Deny?  → 429 Too Many    │
              └─────────────┬───────────────┘
                            │
                            ▼
              ┌─────────────────────────────┐
              │  Layer 2: Circuit Breaker   │
              │                             │
              │  States:                    │
              │  ┌────────┐  failures ≥ N   │
              │  │ CLOSED │ ───────────►    │
              │  │(normal)│              │  │
              │  └────────┘    ┌────────┐  │
              │       ▲        │  OPEN  │  │
              │       │        │(reject)│  │
              │  successes≥M   └───┬────┘  │
              │       │     timeout │       │
              │  ┌────┴───────┐    │       │
              │  │ HALF-OPEN  │◄───┘       │
              │  │(probe few) │            │
              │  └────────────┘            │
              │                             │
              │  ► Closed? → continue       │
              │  ► Open?   → 503 Unavail    │
              └─────────────┬───────────────┘
                            │
                            ▼
              ┌─────────────────────────────┐
              │  Layer 3: Load Shedder      │
              │                             │
              │  Priority assignment:       │
              │  Event → PriorityRule match │
              │    critical > high >        │
              │    medium > low >           │
              │    best_effort              │
              │                             │
              │  Shed policy (by pressure): │
              │  None     → accept all      │
              │  Low      → drop best_effort│
              │  Medium   → drop low        │
              │  High     → drop medium     │
              │  Critical → drop high       │
              │                             │
              │  ► Accept? → continue       │
              │  ► Shed?   → 503 Shed       │
              └─────────────┬───────────────┘
                            │
                            ▼
                   Event enters pipeline
```

## Pressure Monitoring

```
  ┌──────────────────────────────────────────────┐
  │ Pressure Monitor (periodic goroutine)         │
  │                                               │
  │ Polls registered PressureSources:             │
  │  • eventChan utilization (len/cap)            │
  │  • stream channel utilizations                │
  │  • consumer buffer utilizations               │
  │                                               │
  │ Computes SystemPressure:                      │
  │  max(all source pressures) → PressureLevel    │
  │                                               │
  │ Thresholds:                                   │
  │  0%─────50%─────70%─────80%─────95%───100%    │
  │  │ None  │  Low  │Medium│ High  │Critical│    │
  │                                               │
  │ Actions:                                      │
  │  • Adjusts adaptive strategy                  │
  │  • Updates load shedder thresholds            │
  │  • Logs pressure changes                      │
  └──────────────────────────────────────────────┘
```

## Adaptive Strategy

```
  PressureLevel    Strategy Used
  ─────────────    ─────────────────────────────
  None             accept all (no backpressure)
  Low              accept all (monitor only)
  Medium           drop_newest (shed overflow)
  High             reject (503 for new events)
  Critical         reject + load shed low-priority
```

## Buffer Utilization

```
  eventChan [████████░░░░░░░░░░░░] 40% → None
  eventChan [██████████████░░░░░░] 70% → Medium
  eventChan [████████████████████] 100% → Critical (channel full → block or 503)

  stream["users"]   [████░░░░░░] 40%
  stream["orders"]  [████████░░] 80% → individual stream pressure
  stream["default"] [██░░░░░░░░] 20%
```
