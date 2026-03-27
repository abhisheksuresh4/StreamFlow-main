// internal/metrics/snapshot.go
package metrics

import (
	"sync"
	"time"
)

// ============================================================================
// Snapshot Structs
// ============================================================================

// Snapshot represents a point-in-time system snapshot
type Snapshot struct {
	Timestamp time.Time         `json:"timestamp"`
	Uptime    time.Duration     `json:"uptime"`
	Ingestion IngestionSnapshot `json:"ingestion"`
	Broker    BrokerSnapshot    `json:"broker"`
	Processor ProcessorSnapshot `json:"processor"`
	Delivery  DeliverySnapshot  `json:"delivery"`
	System    SystemSnapshot    `json:"system"`
	Derived   DerivedSnapshot   `json:"derived"`
}

// IngestionSnapshot holds ingestion metrics at a point in time
type IngestionSnapshot struct {
	EventsTotal       int64   `json:"events_total"`
	EventsAccepted    int64   `json:"events_accepted"`
	EventsRejected    int64   `json:"events_rejected"`
	RequestLatencyP50 float64 `json:"request_latency_p50_ms"`
	RequestLatencyP95 float64 `json:"request_latency_p95_ms"`
	RequestLatencyP99 float64 `json:"request_latency_p99_ms"`
	ActiveRequests    int     `json:"active_requests"`
}

// BrokerSnapshot holds broker metrics at a point in time
type BrokerSnapshot struct {
	EventsRouted  int64            `json:"events_routed"`
	EventsDropped int64            `json:"events_dropped"`
	ActiveStreams int              `json:"active_streams"`
	StreamDetails []StreamSnapshot `json:"streams,omitempty"`
}

// StreamSnapshot holds per-stream metrics
type StreamSnapshot struct {
	ID                string  `json:"id"`
	EventCount        int64   `json:"event_count"`
	BufferLength      int     `json:"buffer_length"`
	BufferUtilization float64 `json:"buffer_utilization"`
}

// ProcessorSnapshot holds processor metrics at a point in time
type ProcessorSnapshot struct {
	EventsProcessed      int64   `json:"events_processed"`
	EventsSucceeded      int64   `json:"events_succeeded"`
	EventsFailed         int64   `json:"events_failed"`
	EventsFiltered       int64   `json:"events_filtered"`
	ProcessingLatencyP50 float64 `json:"processing_latency_p50_ms"`
	ProcessingLatencyP95 float64 `json:"processing_latency_p95_ms"`
	ProcessingLatencyP99 float64 `json:"processing_latency_p99_ms"`
	ActiveWorkers        int     `json:"active_workers"`
	QueueDepth           int     `json:"queue_depth"`
}

// DeliverySnapshot holds delivery metrics at a point in time
type DeliverySnapshot struct {
	EventsBroadcast     int64   `json:"events_broadcast"`
	EventsDelivered     int64   `json:"events_delivered"`
	EventsDropped       int64   `json:"events_dropped"`
	ActiveConsumers     int     `json:"active_consumers"`
	ActiveSubscriptions int     `json:"active_subscriptions"`
	BroadcastLatencyP50 float64 `json:"broadcast_latency_p50_ms"`
	BroadcastLatencyP95 float64 `json:"broadcast_latency_p95_ms"`
}

// SystemSnapshot holds system-level metrics
type SystemSnapshot struct {
	Goroutines         int     `json:"goroutines"`
	MemoryAllocMB      float64 `json:"memory_alloc_mb"`
	MemoryTotalAllocMB float64 `json:"memory_total_alloc_mb"`
	MemorySysMB        float64 `json:"memory_sys_mb"`
	GCRuns             uint32  `json:"gc_runs"`
	GCPauseMs          float64 `json:"gc_pause_ms"`
	CPUCount           int     `json:"cpu_count"`
	UptimeSeconds      float64 `json:"uptime_seconds"`
}

// DerivedSnapshot holds computed/derived metrics
type DerivedSnapshot struct {
	ThroughputPerSecond float64 `json:"throughput_per_second"`
	PipelineThroughput  float64 `json:"pipeline_throughput_per_second"`
	ErrorRatePercent    float64 `json:"error_rate_percent"`
	DropRatePercent     float64 `json:"drop_rate_percent"`
	AverageLatencyMs    float64 `json:"average_latency_ms"`
	BufferUtilization   float64 `json:"buffer_utilization"`
}

// ============================================================================
// SnapshotHistory - Ring Buffer
// ============================================================================

// SnapshotHistory stores snapshots in a ring buffer
type SnapshotHistory struct {
	snapshots []*Snapshot
	maxSize   int
	writeIdx  int
	count     int
	mu        sync.RWMutex
}

// NewSnapshotHistory creates a new snapshot history with the given max size
func NewSnapshotHistory(maxSize int) *SnapshotHistory {
	if maxSize <= 0 {
		maxSize = 360
	}
	return &SnapshotHistory{
		snapshots: make([]*Snapshot, maxSize),
		maxSize:   maxSize,
	}
}

// TakeSnapshot creates a snapshot from the current collector state
func TakeSnapshot(collector *Collector) *Snapshot {
	registry := collector.GetRegistry()
	snap := &Snapshot{
		Timestamp: time.Now(),
		Uptime:    collector.GetUptime(),
	}

	// Ingestion metrics (from ingestion.Server.CollectMetrics)
	if g, ok := registry.GetGauge("ingestion_events_total"); ok {
		snap.Ingestion.EventsTotal = int64(g.Value())
	}
	if g, ok := registry.GetGauge("ingestion_events_accepted"); ok {
		snap.Ingestion.EventsAccepted = int64(g.Value())
	}
	if g, ok := registry.GetGauge("ingestion_events_rejected"); ok {
		snap.Ingestion.EventsRejected = int64(g.Value())
	}
	if h, ok := registry.GetHistogram("http_request_duration_ms"); ok {
		snap.Ingestion.RequestLatencyP50 = h.P50()
		snap.Ingestion.RequestLatencyP95 = h.P95()
		snap.Ingestion.RequestLatencyP99 = h.P99()
	}
	if g, ok := registry.GetGauge("http_active_requests"); ok {
		snap.Ingestion.ActiveRequests = int(g.Value())
	}

	// Broker metrics (registered as Gauges by broker.CollectMetrics)
	if g, ok := registry.GetGauge("broker_events_routed"); ok {
		snap.Broker.EventsRouted = int64(g.Value())
	}
	if g, ok := registry.GetGauge("broker_events_dropped"); ok {
		snap.Broker.EventsDropped = int64(g.Value())
	}
	if g, ok := registry.GetGauge("broker_active_streams"); ok {
		snap.Broker.ActiveStreams = int(g.Value())
	}

	// Processor metrics (registered as Gauges by PoolManager.CollectMetrics)
	if g, ok := registry.GetGauge("processor_events_processed"); ok {
		snap.Processor.EventsProcessed = int64(g.Value())
	}
	if g, ok := registry.GetGauge("processor_events_succeeded"); ok {
		snap.Processor.EventsSucceeded = int64(g.Value())
	}
	if g, ok := registry.GetGauge("processor_events_failed"); ok {
		snap.Processor.EventsFailed = int64(g.Value())
	}
	if g, ok := registry.GetGauge("processor_events_filtered"); ok {
		snap.Processor.EventsFiltered = int64(g.Value())
	}
	if g, ok := registry.GetGauge("processor_active_workers"); ok {
		snap.Processor.ActiveWorkers = int(g.Value())
	}
	if g, ok := registry.GetGauge("processor_queue_depth"); ok {
		snap.Processor.QueueDepth = int(g.Value())
	}

	// Delivery metrics (registered as Gauges by Broadcaster and ConsumerManager)
	if g, ok := registry.GetGauge("broadcaster_events_broadcast"); ok {
		snap.Delivery.EventsBroadcast = int64(g.Value())
	}
	if g, ok := registry.GetGauge("broadcaster_events_delivered"); ok {
		snap.Delivery.EventsDelivered = int64(g.Value())
	}
	if g, ok := registry.GetGauge("broadcaster_events_dropped"); ok {
		snap.Delivery.EventsDropped = int64(g.Value())
	}
	if g, ok := registry.GetGauge("delivery_active_consumers"); ok {
		snap.Delivery.ActiveConsumers = int(g.Value())
	}
	if g, ok := registry.GetGauge("delivery_active_subscriptions"); ok {
		snap.Delivery.ActiveSubscriptions = int(g.Value())
	}

	// System metrics
	if g, ok := registry.GetGauge("system_goroutines"); ok {
		snap.System.Goroutines = int(g.Value())
	}
	if g, ok := registry.GetGauge("system_memory_alloc_bytes"); ok {
		snap.System.MemoryAllocMB = g.Value() / (1024 * 1024)
	}
	if g, ok := registry.GetGauge("system_memory_total_alloc_bytes"); ok {
		snap.System.MemoryTotalAllocMB = g.Value() / (1024 * 1024)
	}
	if g, ok := registry.GetGauge("system_memory_sys_bytes"); ok {
		snap.System.MemorySysMB = g.Value() / (1024 * 1024)
	}
	if c, ok := registry.GetCounter("system_gc_runs_total"); ok {
		snap.System.GCRuns = uint32(c.Value())
	}
	if g, ok := registry.GetGauge("system_cpu_count"); ok {
		snap.System.CPUCount = int(g.Value())
	}
	if g, ok := registry.GetGauge("system_uptime_seconds"); ok {
		snap.System.UptimeSeconds = g.Value()
	}

	return snap
}

// Add adds a snapshot to the history ring buffer
func (sh *SnapshotHistory) Add(snapshot *Snapshot) {
	sh.mu.Lock()
	defer sh.mu.Unlock()

	sh.snapshots[sh.writeIdx] = snapshot
	sh.writeIdx = (sh.writeIdx + 1) % sh.maxSize
	if sh.count < sh.maxSize {
		sh.count++
	}
}

// Latest returns the most recent snapshot
func (sh *SnapshotHistory) Latest() *Snapshot {
	sh.mu.RLock()
	defer sh.mu.RUnlock()

	if sh.count == 0 {
		return nil
	}

	idx := (sh.writeIdx - 1 + sh.maxSize) % sh.maxSize
	return sh.snapshots[idx]
}

// GetAll returns all snapshots in chronological order
func (sh *SnapshotHistory) GetAll() []*Snapshot {
	sh.mu.RLock()
	defer sh.mu.RUnlock()

	if sh.count == 0 {
		return nil
	}

	result := make([]*Snapshot, 0, sh.count)
	startIdx := 0
	if sh.count == sh.maxSize {
		startIdx = sh.writeIdx
	}

	for i := 0; i < sh.count; i++ {
		idx := (startIdx + i) % sh.maxSize
		if sh.snapshots[idx] != nil {
			result = append(result, sh.snapshots[idx])
		}
	}
	return result
}

// GetLast returns the last N snapshots in chronological order
func (sh *SnapshotHistory) GetLast(n int) []*Snapshot {
	sh.mu.RLock()
	defer sh.mu.RUnlock()

	if sh.count == 0 || n <= 0 {
		return nil
	}

	if n > sh.count {
		n = sh.count
	}

	result := make([]*Snapshot, 0, n)
	startIdx := (sh.writeIdx - n + sh.maxSize) % sh.maxSize

	for i := 0; i < n; i++ {
		idx := (startIdx + i) % sh.maxSize
		if sh.snapshots[idx] != nil {
			result = append(result, sh.snapshots[idx])
		}
	}
	return result
}

// GetSince returns snapshots taken after the given time
func (sh *SnapshotHistory) GetSince(since time.Time) []*Snapshot {
	all := sh.GetAll()
	var result []*Snapshot
	for _, s := range all {
		if s.Timestamp.After(since) {
			result = append(result, s)
		}
	}
	return result
}

// ComputeDerived calculates derived metrics from two consecutive snapshots
func ComputeDerived(current, previous *Snapshot) DerivedSnapshot {
	if previous == nil || current == nil {
		return DerivedSnapshot{}
	}

	timeDelta := current.Timestamp.Sub(previous.Timestamp).Seconds()
	if timeDelta <= 0 {
		return DerivedSnapshot{}
	}

	derived := DerivedSnapshot{}

	// Throughput = (current total - previous total) / time delta
	ingestDelta := float64(current.Ingestion.EventsTotal - previous.Ingestion.EventsTotal)
	derived.ThroughputPerSecond = ingestDelta / timeDelta

	// Pipeline throughput
	procDelta := float64(current.Processor.EventsProcessed - previous.Processor.EventsProcessed)
	derived.PipelineThroughput = procDelta / timeDelta

	// Error rate
	if current.Processor.EventsProcessed > 0 {
		derived.ErrorRatePercent = (float64(current.Processor.EventsFailed) / float64(current.Processor.EventsProcessed)) * 100
	}

	// Drop rate
	if current.Broker.EventsRouted > 0 {
		derived.DropRatePercent = (float64(current.Broker.EventsDropped) / float64(current.Broker.EventsRouted)) * 100
	}

	// Average latency from ingestion histogram
	derived.AverageLatencyMs = current.Ingestion.RequestLatencyP50

	return derived
}

// Count returns the number of stored snapshots
func (sh *SnapshotHistory) Count() int {
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	return sh.count
}

// Clear removes all snapshots
func (sh *SnapshotHistory) Clear() {
	sh.mu.Lock()
	defer sh.mu.Unlock()

	sh.snapshots = make([]*Snapshot, sh.maxSize)
	sh.writeIdx = 0
	sh.count = 0
}
