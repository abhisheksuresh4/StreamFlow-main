// internal/metrics/collector_test.go
package metrics

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

// ============================================================================
// Mock MetricSource
// ============================================================================

type mockSource struct {
	name         string
	collectCount atomic.Int64
}

func (m *mockSource) CollectMetrics(registry *Registry) {
	m.collectCount.Add(1)
	registry.RegisterGauge("mock_value", "mock gauge", nil).Set(42)
}

func (m *mockSource) ComponentName() string {
	return m.name
}

// panicSource panics during collection
type panicSource struct{}

func (p *panicSource) CollectMetrics(registry *Registry) {
	panic("test panic")
}

func (p *panicSource) ComponentName() string {
	return "panic_source"
}

// ============================================================================
// Tests
// ============================================================================

func TestNewCollector(t *testing.T) {
	c := NewCollector(&CollectorConfig{
		Prefix:              "test",
		CollectInterval:     time.Second,
		EnableSystemMetrics: true,
	})
	if c == nil {
		t.Fatal("expected non-nil collector")
	}
	if c.IsRunning() {
		t.Error("collector should not be running initially")
	}
	if c.GetRegistry() == nil {
		t.Error("registry should be initialized")
	}
}

func TestCollector_Start(t *testing.T) {
	c := NewCollector(&CollectorConfig{
		Prefix:          "test",
		CollectInterval: 100 * time.Millisecond,
	})

	err := c.Start()
	if err != nil {
		t.Fatalf("unexpected start error: %v", err)
	}
	if !c.IsRunning() {
		t.Error("collector should be running after Start")
	}

	// Double start should error
	err = c.Start()
	if err != ErrCollectorAlreadyRunning {
		t.Errorf("expected ErrCollectorAlreadyRunning, got %v", err)
	}

	c.Stop(context.Background())
}

func TestCollector_Stop(t *testing.T) {
	c := NewCollector(&CollectorConfig{
		Prefix:          "test",
		CollectInterval: 100 * time.Millisecond,
	})

	c.Start()
	err := c.Stop(context.Background())
	if err != nil {
		t.Fatalf("unexpected stop error: %v", err)
	}
	if c.IsRunning() {
		t.Error("collector should not be running after Stop")
	}

	// Double stop should be no-op
	err = c.Stop(context.Background())
	if err != nil {
		t.Fatalf("unexpected error on double stop: %v", err)
	}
}

func TestCollector_RegisterSource(t *testing.T) {
	c := NewCollector(&CollectorConfig{Prefix: "test"})
	src := &mockSource{name: "test_src"}

	c.RegisterSource(src)

	c.Collect()

	if src.collectCount.Load() != 1 {
		t.Errorf("expected 1 collection, got %d", src.collectCount.Load())
	}
}

func TestCollector_Collect(t *testing.T) {
	c := NewCollector(&CollectorConfig{Prefix: "test"})
	src := &mockSource{name: "manual_src"}
	c.RegisterSource(src)

	c.Collect()
	c.Collect()

	if src.collectCount.Load() != 2 {
		t.Errorf("expected 2 collections, got %d", src.collectCount.Load())
	}
}

func TestCollector_PeriodicCollection(t *testing.T) {
	c := NewCollector(&CollectorConfig{
		Prefix:          "test",
		CollectInterval: 50 * time.Millisecond,
	})
	src := &mockSource{name: "periodic_src"}
	c.RegisterSource(src)

	c.Start()

	// Wait for at least 3 collection intervals
	time.Sleep(200 * time.Millisecond)

	c.Stop(context.Background())

	count := src.collectCount.Load()
	if count < 3 {
		t.Errorf("expected at least 3 periodic collections, got %d", count)
	}
}

func TestCollector_SystemMetrics(t *testing.T) {
	c := NewCollector(&CollectorConfig{
		Prefix:              "test",
		CollectInterval:     50 * time.Millisecond,
		EnableSystemMetrics: true,
	})

	c.Start()
	time.Sleep(100 * time.Millisecond)
	c.Stop(context.Background())

	// Check system metrics were collected
	if g, ok := c.GetRegistry().GetGauge("system_goroutines"); ok {
		if g.Value() == 0 {
			t.Error("expected non-zero goroutine count")
		}
	} else {
		t.Error("system_goroutines gauge not found")
	}

	if g, ok := c.GetRegistry().GetGauge("system_memory_alloc_bytes"); ok {
		if g.Value() == 0 {
			t.Error("expected non-zero memory alloc")
		}
	} else {
		t.Error("system_memory_alloc_bytes gauge not found")
	}

	if g, ok := c.GetRegistry().GetGauge("system_cpu_count"); ok {
		if g.Value() == 0 {
			t.Error("expected non-zero CPU count")
		}
	} else {
		t.Error("system_cpu_count gauge not found")
	}
}

func TestCollector_Uptime(t *testing.T) {
	c := NewCollector(&CollectorConfig{Prefix: "test"})
	c.Start()
	time.Sleep(50 * time.Millisecond)

	uptime := c.GetUptime()
	if uptime < 50*time.Millisecond {
		t.Errorf("expected uptime >= 50ms, got %v", uptime)
	}

	c.Stop(context.Background())
}

func TestCollector_MultipleSources(t *testing.T) {
	c := NewCollector(&CollectorConfig{Prefix: "test"})

	src1 := &mockSource{name: "src1"}
	src2 := &mockSource{name: "src2"}
	src3 := &mockSource{name: "src3"}

	c.RegisterSource(src1)
	c.RegisterSource(src2)
	c.RegisterSource(src3)

	c.Collect()

	if src1.collectCount.Load() != 1 {
		t.Error("src1 should have been collected once")
	}
	if src2.collectCount.Load() != 1 {
		t.Error("src2 should have been collected once")
	}
	if src3.collectCount.Load() != 1 {
		t.Error("src3 should have been collected once")
	}
}

func TestCollector_UnregisterSource(t *testing.T) {
	c := NewCollector(&CollectorConfig{Prefix: "test"})
	src := &mockSource{name: "removable"}
	c.RegisterSource(src)
	c.UnregisterSource("removable")

	c.Collect()

	if src.collectCount.Load() != 0 {
		t.Error("unregistered source should not be collected")
	}
}

func TestCollector_PanicRecovery(t *testing.T) {
	c := NewCollector(&CollectorConfig{Prefix: "test"})
	c.RegisterSource(&panicSource{})
	src := &mockSource{name: "after_panic"}
	c.RegisterSource(src)

	// Should not panic
	c.Collect()

	if src.collectCount.Load() != 1 {
		t.Error("source after panicking source should still be collected")
	}
}

func TestCollector_Name(t *testing.T) {
	c := NewCollector(&CollectorConfig{Prefix: "test"})
	if c.Name() != "MetricsCollector" {
		t.Errorf("expected 'MetricsCollector', got %q", c.Name())
	}
}

func TestCollector_Shutdown(t *testing.T) {
	c := NewCollector(&CollectorConfig{
		Prefix:          "test",
		CollectInterval: 50 * time.Millisecond,
	})
	c.Start()
	err := c.Shutdown(context.Background())
	if err != nil {
		t.Fatalf("unexpected shutdown error: %v", err)
	}
}
