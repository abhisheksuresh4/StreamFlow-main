// internal/metrics/reporter_test.go
package metrics

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

// ============================================================================
// Reporter Tests
// ============================================================================

func TestNewReporter(t *testing.T) {
	collector := NewCollector(&CollectorConfig{
		Prefix:          "test",
		Enabled:         true,
		CollectInterval: 1 * time.Second,
	})
	history := NewSnapshotHistory(10)

	t.Run("with config", func(t *testing.T) {
		config := &ReporterConfig{
			Enabled:          true,
			Interval:         15 * time.Second,
			IncludeStreams:   true,
			IncludeConsumers: true,
			IncludeSystem:    true,
		}
		reporter := NewReporter(collector, history, config)
		if reporter == nil {
			t.Fatal("expected reporter, got nil")
		}
		if reporter.config.Interval != 15*time.Second {
			t.Errorf("expected interval 15s, got %v", reporter.config.Interval)
		}
		if reporter.Name() != "MetricsReporter" {
			t.Errorf("expected name MetricsReporter, got %s", reporter.Name())
		}
	})

	t.Run("with nil config", func(t *testing.T) {
		reporter := NewReporter(collector, history, nil)
		if reporter == nil {
			t.Fatal("expected reporter, got nil")
		}
		if reporter.config.Interval != 30*time.Second {
			t.Errorf("expected default interval 30s, got %v", reporter.config.Interval)
		}
		if !reporter.config.IncludeSystem {
			t.Error("expected include_system to be true by default")
		}
	})
}

func TestReporterStartStop(t *testing.T) {
	collector := NewCollector(&CollectorConfig{
		Prefix:          "test",
		Enabled:         true,
		CollectInterval: 1 * time.Second,
	})
	history := NewSnapshotHistory(10)
	config := &ReporterConfig{
		Enabled:  true,
		Interval: 100 * time.Millisecond,
	}
	reporter := NewReporter(collector, history, config)

	// Should not be running initially
	if reporter.IsRunning() {
		t.Fatal("reporter should not be running initially")
	}

	// Start
	err := reporter.Start()
	if err != nil {
		t.Fatalf("unexpected error starting reporter: %v", err)
	}
	if !reporter.IsRunning() {
		t.Fatal("reporter should be running after Start()")
	}

	// Double start should return error
	err = reporter.Start()
	if err == nil {
		t.Fatal("expected error on double start")
	}

	// Stop
	reporter.Stop()
	if reporter.IsRunning() {
		t.Fatal("reporter should not be running after Stop()")
	}

	// Double stop should be safe
	reporter.Stop()
}

func TestReporterShutdown(t *testing.T) {
	collector := NewCollector(&CollectorConfig{
		Prefix:          "test",
		Enabled:         true,
		CollectInterval: 1 * time.Second,
	})
	history := NewSnapshotHistory(10)
	config := &ReporterConfig{
		Enabled:  true,
		Interval: 100 * time.Millisecond,
	}
	reporter := NewReporter(collector, history, config)

	err := reporter.Start()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err = reporter.Shutdown(ctx)
	if err != nil {
		t.Fatalf("unexpected error on shutdown: %v", err)
	}
	if reporter.IsRunning() {
		t.Fatal("reporter should not be running after Shutdown()")
	}
}

func TestReporterShutdownTimeout(t *testing.T) {
	collector := NewCollector(&CollectorConfig{
		Prefix:          "test",
		Enabled:         true,
		CollectInterval: 1 * time.Second,
	})
	history := NewSnapshotHistory(10)
	config := &ReporterConfig{
		Enabled:  true,
		Interval: 100 * time.Millisecond,
	}
	reporter := NewReporter(collector, history, config)

	// Test shutdown when not running (should not block)
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	err := reporter.Shutdown(ctx)
	if err != nil {
		t.Fatalf("unexpected error shutting down non-running reporter: %v", err)
	}
}

func TestReporterReport(t *testing.T) {
	collector := NewCollector(&CollectorConfig{
		Prefix:              "test",
		Enabled:             true,
		CollectInterval:     1 * time.Second,
		EnableSystemMetrics: true,
	})
	registry := collector.GetRegistry()
	history := NewSnapshotHistory(10)
	config := &ReporterConfig{
		Enabled:        true,
		Interval:       1 * time.Minute,
		IncludeStreams: true,
		IncludeSystem:  true,
	}
	reporter := NewReporter(collector, history, config)

	// Register some counters to populate data
	counter := registry.RegisterCounter("events_total", "Total events", nil)
	counter.Inc()
	counter.Inc()
	counter.Inc()

	// Capture log output
	var buf bytes.Buffer
	oldLogger := log.Logger
	log.Logger = zerolog.New(&buf).With().Timestamp().Logger()
	defer func() { log.Logger = oldLogger }()

	// Report should not panic
	reporter.Report()

	// Check history was populated
	latest := history.Latest()
	if latest == nil {
		t.Fatal("expected snapshot in history after Report()")
	}

	// Report again to get derived metrics
	counter.Inc()
	counter.Inc()
	reporter.Report()

	all := history.GetAll()
	if len(all) != 2 {
		t.Errorf("expected 2 snapshots in history, got %d", len(all))
	}

	// Check log output contains something
	output := buf.String()
	if output == "" {
		t.Error("expected log output from Report()")
	}
}

func TestReporterPeriodicReport(t *testing.T) {
	collector := NewCollector(&CollectorConfig{
		Prefix:          "test",
		Enabled:         true,
		CollectInterval: 50 * time.Millisecond,
	})
	history := NewSnapshotHistory(100)
	config := &ReporterConfig{
		Enabled:  true,
		Interval: 50 * time.Millisecond,
	}
	reporter := NewReporter(collector, history, config)

	// Suppress log output during periodic test
	var buf bytes.Buffer
	oldLogger := log.Logger
	log.Logger = zerolog.New(&buf)
	defer func() { log.Logger = oldLogger }()

	err := reporter.Start()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Wait for at least a couple of reports
	time.Sleep(200 * time.Millisecond)

	reporter.Stop()

	// Should have at least 2 snapshots
	all := history.GetAll()
	if len(all) < 2 {
		t.Errorf("expected at least 2 periodic snapshots, got %d", len(all))
	}
}

func TestReporterFormatReport(t *testing.T) {
	collector := NewCollector(&CollectorConfig{
		Prefix:          "test",
		Enabled:         true,
		CollectInterval: 1 * time.Second,
	})
	history := NewSnapshotHistory(10)

	t.Run("with all options enabled", func(t *testing.T) {
		config := &ReporterConfig{
			Enabled:          true,
			Interval:         1 * time.Minute,
			IncludeStreams:   true,
			IncludeConsumers: true,
			IncludeSystem:    true,
		}
		reporter := NewReporter(collector, history, config)

		var buf bytes.Buffer
		oldLogger := log.Logger
		log.Logger = zerolog.New(&buf).With().Timestamp().Logger()
		defer func() { log.Logger = oldLogger }()

		snap := &Snapshot{
			Timestamp: time.Now(),
			Uptime:    5 * time.Minute,
			Ingestion: IngestionSnapshot{
				EventsTotal:    1000,
				EventsAccepted: 950,
				EventsRejected: 50,
			},
			Broker: BrokerSnapshot{
				EventsRouted:  900,
				ActiveStreams: 3,
				StreamDetails: []StreamSnapshot{
					{ID: "stream-1", EventCount: 500, BufferLength: 10, BufferUtilization: 0.1},
					{ID: "stream-2", EventCount: 400, BufferLength: 5, BufferUtilization: 0.05},
				},
			},
			Processor: ProcessorSnapshot{
				EventsProcessed: 880,
				EventsSucceeded: 870,
				EventsFailed:    10,
			},
			Delivery: DeliverySnapshot{
				EventsBroadcast: 850,
				EventsDelivered: 840,
				ActiveConsumers: 5,
			},
			System: SystemSnapshot{
				Goroutines:    20,
				MemoryAllocMB: 15.5,
				MemorySysMB:   30.0,
				GCRuns:        42,
				CPUCount:      4,
			},
			Derived: DerivedSnapshot{
				ThroughputPerSecond: 100.5,
				ErrorRatePercent:    1.1,
			},
		}

		reporter.formatReport(snap)

		output := buf.String()
		if output == "" {
			t.Error("expected log output from formatReport")
		}
		// Check that key fields are logged
		if !bytes.Contains(buf.Bytes(), []byte("metrics-report")) {
			t.Error("expected 'metrics-report' in log output")
		}
		if !bytes.Contains(buf.Bytes(), []byte("Metrics report")) {
			t.Error("expected 'Metrics report' msg in log output")
		}
	})

	t.Run("with system metrics disabled", func(t *testing.T) {
		config := &ReporterConfig{
			Enabled:       true,
			Interval:      1 * time.Minute,
			IncludeSystem: false,
		}
		reporter := NewReporter(collector, history, config)

		var buf bytes.Buffer
		oldLogger := log.Logger
		log.Logger = zerolog.New(&buf).With().Timestamp().Logger()
		defer func() { log.Logger = oldLogger }()

		snap := &Snapshot{
			Timestamp: time.Now(),
			Uptime:    1 * time.Minute,
		}

		// Should not panic with system disabled
		reporter.formatReport(snap)

		output := buf.String()
		if output == "" {
			t.Error("expected log output")
		}
	})
}

func TestReporterErrors(t *testing.T) {
	if errReporterAlreadyRunning.Error() != "reporter is already running" {
		t.Errorf("unexpected error message: %s", errReporterAlreadyRunning.Error())
	}
	if errReporterNotRunning.Error() != "reporter is not running" {
		t.Errorf("unexpected error message: %s", errReporterNotRunning.Error())
	}
}
