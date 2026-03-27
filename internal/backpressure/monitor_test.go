// internal/backpressure/monitor_test.go
package backpressure

import (
	"context"
	"sync"
	"testing"
	"time"
)

// ============================================================================
// Mock Pressure Source
// ============================================================================

type mockPressureSource struct {
	name        string
	utilization float64
	mu          sync.RWMutex
}

func newMockSource(name string, utilization float64) *mockPressureSource {
	return &mockPressureSource{
		name:        name,
		utilization: utilization,
	}
}

func (m *mockPressureSource) GetPressure() PressureStatus {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return PressureStatus{
		Utilization:    m.utilization,
		Source:         m.name,
		BufferName:     m.name + "-buffer",
		BufferLength:   int(m.utilization * 100),
		BufferCapacity: 100,
		Timestamp:      time.Now(),
	}
}

func (m *mockPressureSource) SourceName() string {
	return m.name
}

func (m *mockPressureSource) setUtilization(u float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.utilization = u
}

// ============================================================================
// Tests
// ============================================================================

func TestNewMonitor(t *testing.T) {
	m := NewMonitor(&MonitorConfig{
		CheckInterval: 100 * time.Millisecond,
		Thresholds:    DefaultPressureThresholds(),
	})

	if m.name != "BackpressureMonitor" {
		t.Errorf("name = %q, want %q", m.name, "BackpressureMonitor")
	}
}

func TestMonitor_Start(t *testing.T) {
	m := NewMonitor(&MonitorConfig{
		CheckInterval: 50 * time.Millisecond,
	})

	err := m.Start()
	if err != nil {
		t.Errorf("Start() failed: %v", err)
	}

	// Second start should succeed (idempotent)
	err = m.Start()
	if err != nil {
		t.Errorf("Second Start() failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	m.Stop(ctx)
}

func TestMonitor_Stop(t *testing.T) {
	m := NewMonitor(&MonitorConfig{
		CheckInterval: 50 * time.Millisecond,
	})

	m.Start()

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	err := m.Stop(ctx)
	if err != nil {
		t.Errorf("Stop() failed: %v", err)
	}

	stats := m.GetStats()
	if stats.Running {
		t.Error("expected monitor to be stopped")
	}
}

func TestMonitor_RegisterSource(t *testing.T) {
	m := NewMonitor(&MonitorConfig{
		CheckInterval: 50 * time.Millisecond,
	})

	source := newMockSource("test", 0.5)
	m.RegisterSource(source)

	stats := m.GetStats()
	if stats.SourceCount != 1 {
		t.Errorf("SourceCount = %d, want 1", stats.SourceCount)
	}
}

func TestMonitor_CollectPressure(t *testing.T) {
	m := NewMonitor(&MonitorConfig{
		CheckInterval: 50 * time.Millisecond,
		Thresholds:    DefaultPressureThresholds(),
	})

	m.RegisterSource(newMockSource("low", 0.3))
	m.RegisterSource(newMockSource("high", 0.85))

	m.Start()
	time.Sleep(100 * time.Millisecond)

	pressure := m.GetCurrentPressure()

	if pressure.OverallLevel != PressureHigh {
		t.Errorf("OverallLevel = %v, want PressureHigh", pressure.OverallLevel)
	}

	if len(pressure.Components) != 2 {
		t.Errorf("Components count = %d, want 2", len(pressure.Components))
	}

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	m.Stop(ctx)
}

func TestMonitor_PressureChange(t *testing.T) {
	m := NewMonitor(&MonitorConfig{
		CheckInterval: 50 * time.Millisecond,
		Thresholds:    DefaultPressureThresholds(),
	})

	source := newMockSource("test", 0.3)
	m.RegisterSource(source)

	var changedPressure SystemPressure
	var mu sync.Mutex
	changeCount := 0

	m.OnPressureChange(func(sp SystemPressure) {
		mu.Lock()
		changedPressure = sp
		changeCount++
		mu.Unlock()
	})

	m.Start()
	time.Sleep(100 * time.Millisecond)

	// Change to high pressure
	source.setUtilization(0.85)
	time.Sleep(100 * time.Millisecond)

	mu.Lock()
	if changeCount == 0 {
		t.Error("expected pressure change callback to be called")
	}
	if changedPressure.OverallLevel != PressureHigh {
		t.Errorf("expected PressureHigh in callback, got %v", changedPressure.OverallLevel)
	}
	mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	m.Stop(ctx)
}

func TestMonitor_PressureChangeCallback(t *testing.T) {
	m := NewMonitor(&MonitorConfig{
		CheckInterval: 50 * time.Millisecond,
		Thresholds:    DefaultPressureThresholds(),
	})

	called := false
	var mu sync.Mutex

	m.OnPressureChange(func(sp SystemPressure) {
		mu.Lock()
		called = true
		mu.Unlock()
	})

	// Start with no sources (PressureNone), then add a high-pressure source
	m.Start()
	time.Sleep(80 * time.Millisecond)

	m.RegisterSource(newMockSource("high", 0.90))
	time.Sleep(100 * time.Millisecond)

	mu.Lock()
	if !called {
		t.Error("expected pressure change callback")
	}
	mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	m.Stop(ctx)
}

func TestMonitor_Alert(t *testing.T) {
	m := NewMonitor(&MonitorConfig{
		CheckInterval:   50 * time.Millisecond,
		Thresholds:      DefaultPressureThresholds(),
		AlertOnHigh:     true,
		AlertOnCritical: true,
		AlertCooldown:   10 * time.Millisecond,
	})

	source := newMockSource("test", 0.85) // High pressure
	m.RegisterSource(source)

	alertCount := 0
	var mu sync.Mutex

	m.OnAlert(func(ps PressureStatus) {
		mu.Lock()
		alertCount++
		mu.Unlock()
	})

	m.Start()
	time.Sleep(150 * time.Millisecond)

	mu.Lock()
	if alertCount == 0 {
		t.Error("expected at least one alert")
	}
	mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	m.Stop(ctx)
}

func TestMonitor_AlertCooldown(t *testing.T) {
	m := NewMonitor(&MonitorConfig{
		CheckInterval: 30 * time.Millisecond,
		Thresholds:    DefaultPressureThresholds(),
		AlertOnHigh:   true,
		AlertCooldown: 500 * time.Millisecond, // Long cooldown
	})

	source := newMockSource("test", 0.85)
	m.RegisterSource(source)

	alertCount := 0
	var mu sync.Mutex

	m.OnAlert(func(ps PressureStatus) {
		mu.Lock()
		alertCount++
		mu.Unlock()
	})

	m.Start()
	time.Sleep(200 * time.Millisecond)

	mu.Lock()
	// Should have at most 1 alert due to long cooldown
	if alertCount > 1 {
		t.Errorf("expected at most 1 alert due to cooldown, got %d", alertCount)
	}
	mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	m.Stop(ctx)
}

func TestMonitor_MultipleSources(t *testing.T) {
	m := NewMonitor(&MonitorConfig{
		CheckInterval: 50 * time.Millisecond,
		Thresholds:    DefaultPressureThresholds(),
	})

	m.RegisterSource(newMockSource("low", 0.20))
	m.RegisterSource(newMockSource("medium", 0.75))
	m.RegisterSource(newMockSource("high", 0.85))

	m.Start()
	time.Sleep(100 * time.Millisecond)

	pressure := m.GetCurrentPressure()
	if pressure.OverallLevel != PressureHigh {
		t.Errorf("OverallLevel = %v, want PressureHigh (worst)", pressure.OverallLevel)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	m.Stop(ctx)
}

func TestMonitor_WorstComponent(t *testing.T) {
	m := NewMonitor(&MonitorConfig{
		CheckInterval: 50 * time.Millisecond,
		Thresholds:    DefaultPressureThresholds(),
	})

	m.RegisterSource(newMockSource("low", 0.20))
	m.RegisterSource(newMockSource("critical", 0.95))

	m.Start()
	time.Sleep(100 * time.Millisecond)

	pressure := m.GetCurrentPressure()
	name, status := pressure.WorstComponent()

	if name != "critical" {
		t.Errorf("worst component = %q, want %q", name, "critical")
	}
	if status.Level != PressureCritical {
		t.Errorf("worst level = %v, want PressureCritical", status.Level)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	m.Stop(ctx)
}

func TestMonitor_IsHealthy(t *testing.T) {
	m := NewMonitor(&MonitorConfig{
		CheckInterval: 50 * time.Millisecond,
		Thresholds:    DefaultPressureThresholds(),
	})

	m.RegisterSource(newMockSource("ok", 0.30))
	m.Start()
	time.Sleep(100 * time.Millisecond)

	if !m.IsHealthy() {
		t.Error("expected healthy with low utilization")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	m.Stop(ctx)
}

func TestMonitor_Stats(t *testing.T) {
	m := NewMonitor(&MonitorConfig{
		CheckInterval: 50 * time.Millisecond,
	})

	m.RegisterSource(newMockSource("test", 0.30))
	m.Start()
	time.Sleep(150 * time.Millisecond)

	stats := m.GetStats()
	if stats.ChecksPerformed == 0 {
		t.Error("expected checks to be performed")
	}
	if stats.SourceCount != 1 {
		t.Errorf("SourceCount = %d, want 1", stats.SourceCount)
	}
	if !stats.Running {
		t.Error("expected running to be true")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	m.Stop(ctx)
}

func TestMonitor_UnregisterSource(t *testing.T) {
	m := NewMonitor(&MonitorConfig{
		CheckInterval: 50 * time.Millisecond,
	})

	m.RegisterSource(newMockSource("a", 0.30))
	m.RegisterSource(newMockSource("b", 0.50))

	m.UnregisterSource("a")

	stats := m.GetStats()
	if stats.SourceCount != 1 {
		t.Errorf("SourceCount = %d, want 1 after unregister", stats.SourceCount)
	}
}
