// internal/metrics/reporter.go
package metrics

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog/log"
)

// ============================================================================
// Reporter Config
// ============================================================================

// ReporterConfig holds reporter configuration
type ReporterConfig struct {
	Enabled          bool          `yaml:"enabled"`
	Interval         time.Duration `yaml:"interval"`
	IncludeStreams   bool          `yaml:"include_streams"`
	IncludeConsumers bool          `yaml:"include_consumers"`
	IncludeSystem    bool          `yaml:"include_system"`
}

// ============================================================================
// Reporter
// ============================================================================

// Reporter periodically logs metrics snapshots using zerolog
type Reporter struct {
	collector *Collector
	history   *SnapshotHistory
	config    *ReporterConfig
	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	running   atomic.Bool
	mu        sync.RWMutex
}

// NewReporter creates a new metrics reporter
func NewReporter(collector *Collector, history *SnapshotHistory, config *ReporterConfig) *Reporter {
	if config == nil {
		config = &ReporterConfig{
			Enabled:          true,
			Interval:         30 * time.Second,
			IncludeStreams:   true,
			IncludeConsumers: true,
			IncludeSystem:    true,
		}
	}
	return &Reporter{
		collector: collector,
		history:   history,
		config:    config,
	}
}

// Name returns the reporter component name
func (r *Reporter) Name() string {
	return "MetricsReporter"
}

// IsRunning returns whether the reporter is currently running
func (r *Reporter) IsRunning() bool {
	return r.running.Load()
}

// Start begins periodic metrics reporting
func (r *Reporter) Start() error {
	if r.running.Load() {
		return errReporterAlreadyRunning
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.ctx, r.cancel = context.WithCancel(context.Background())
	r.running.Store(true)

	r.wg.Add(1)
	go r.reportLoop()

	log.Info().
		Str("component", r.Name()).
		Dur("interval", r.config.Interval).
		Msg("Metrics reporter started")

	return nil
}

// Stop stops the reporter gracefully
func (r *Reporter) Stop() {
	if !r.running.Load() {
		return
	}

	r.mu.Lock()
	if r.cancel != nil {
		r.cancel()
	}
	r.mu.Unlock()

	r.wg.Wait()
	r.running.Store(false)

	log.Info().
		Str("component", r.Name()).
		Msg("Metrics reporter stopped")
}

// Shutdown stops the reporter with a context deadline
func (r *Reporter) Shutdown(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		r.Stop()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Report triggers a single metrics report immediately
func (r *Reporter) Report() {
	snapshot := TakeSnapshot(r.collector)

	// Compute derived metrics from history
	previous := r.history.Latest()
	if previous != nil {
		snapshot.Derived = ComputeDerived(snapshot, previous)
	}

	// Store in history
	r.history.Add(snapshot)

	// Format and log the report
	r.formatReport(snapshot)
}

// ============================================================================
// Internal Methods
// ============================================================================

// reportLoop runs the periodic reporting loop
func (r *Reporter) reportLoop() {
	defer r.wg.Done()

	ticker := time.NewTicker(r.config.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-r.ctx.Done():
			return
		case <-ticker.C:
			r.Report()
		}
	}
}

// formatReport logs a structured metrics report
func (r *Reporter) formatReport(snap *Snapshot) {
	// Main metrics event
	event := log.Info().
		Str("component", "metrics-report").
		Time("snapshot_time", snap.Timestamp).
		Dur("uptime", snap.Uptime)

	// Ingestion metrics
	event = event.
		Int64("ingestion_total", snap.Ingestion.EventsTotal).
		Int64("ingestion_accepted", snap.Ingestion.EventsAccepted).
		Int64("ingestion_rejected", snap.Ingestion.EventsRejected).
		Float64("ingestion_p50_ms", snap.Ingestion.RequestLatencyP50).
		Float64("ingestion_p95_ms", snap.Ingestion.RequestLatencyP95).
		Int("ingestion_active_requests", snap.Ingestion.ActiveRequests)

	// Broker metrics
	event = event.
		Int64("broker_routed", snap.Broker.EventsRouted).
		Int64("broker_dropped", snap.Broker.EventsDropped).
		Int("broker_active_streams", snap.Broker.ActiveStreams)

	// Processor metrics
	event = event.
		Int64("processor_processed", snap.Processor.EventsProcessed).
		Int64("processor_succeeded", snap.Processor.EventsSucceeded).
		Int64("processor_failed", snap.Processor.EventsFailed).
		Int64("processor_filtered", snap.Processor.EventsFiltered).
		Int("processor_active_workers", snap.Processor.ActiveWorkers)

	// Delivery metrics
	event = event.
		Int64("delivery_broadcast", snap.Delivery.EventsBroadcast).
		Int64("delivery_delivered", snap.Delivery.EventsDelivered).
		Int64("delivery_dropped", snap.Delivery.EventsDropped).
		Int("delivery_active_consumers", snap.Delivery.ActiveConsumers).
		Int("delivery_active_subscriptions", snap.Delivery.ActiveSubscriptions)

	// Derived metrics
	event = event.
		Float64("throughput_per_sec", snap.Derived.ThroughputPerSecond).
		Float64("pipeline_throughput", snap.Derived.PipelineThroughput).
		Float64("error_rate_pct", snap.Derived.ErrorRatePercent).
		Float64("drop_rate_pct", snap.Derived.DropRatePercent)

	// Optional: Stream details
	if r.config.IncludeStreams && len(snap.Broker.StreamDetails) > 0 {
		for _, s := range snap.Broker.StreamDetails {
			log.Debug().
				Str("component", "metrics-report").
				Str("stream_id", s.ID).
				Int64("event_count", s.EventCount).
				Int("buffer_length", s.BufferLength).
				Float64("buffer_util", s.BufferUtilization).
				Msg("Stream metrics")
		}
	}

	// Optional: System metrics
	if r.config.IncludeSystem {
		event = event.
			Int("goroutines", snap.System.Goroutines).
			Float64("memory_alloc_mb", snap.System.MemoryAllocMB).
			Float64("memory_sys_mb", snap.System.MemorySysMB).
			Uint32("gc_runs", snap.System.GCRuns).
			Int("cpu_count", snap.System.CPUCount)
	}

	event.Msg("Metrics report")
}

// ============================================================================
// Reporter Errors
// ============================================================================

type reporterError string

func (e reporterError) Error() string {
	return string(e)
}

const (
	errReporterAlreadyRunning = reporterError("reporter is already running")
	errReporterNotRunning     = reporterError("reporter is not running")
)
