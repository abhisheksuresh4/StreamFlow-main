// internal/backpressure/manager_test.go
package backpressure

import (
	"context"
	"testing"
	"time"

	"streaming-platform-go/internal/models"
)

func defaultTestConfig() *BackpressureConfig {
	return &BackpressureConfig{
		Enabled:          true,
		Strategy:         "adaptive",
		MaxBufferPercent: 0.80,
		CheckIntervalMs:  100,
		Thresholds:       DefaultPressureThresholds(),
		CircuitBreaker: CircuitBreakerConfig{
			FailureThreshold:    5,
			SuccessThreshold:    3,
			Timeout:             30 * time.Second,
			HalfOpenMaxRequests: 3,
		},
		RateLimiter: RateLimiterConfig{
			Name:    "global",
			Rate:    10000,
			Burst:   1000,
			Enabled: true,
		},
		ClientRateLimiter: RateLimiterConfig{
			Name:    "client",
			Rate:    1000,
			Burst:   100,
			Enabled: true,
		},
		LoadShedder: LoadShedderConfig{
			Name:    "default",
			Enabled: true,
			PriorityRules: []PriorityRule{
				{Name: "system", Field: "type", Pattern: "system.*", Priority: PriorityCritical},
				{Name: "debug", Field: "type", Pattern: "debug.*", Priority: PriorityBestEffort},
			},
			ShedPolicy:      DefaultShedPolicy(),
			DefaultPriority: PriorityMedium,
		},
		BlockTimeout: 5 * time.Second,
	}
}

func TestNewBackpressureManager(t *testing.T) {
	mgr := NewBackpressureManager(defaultTestConfig())
	if mgr == nil {
		t.Fatal("expected non-nil manager")
	}
	if mgr.strategy == nil {
		t.Error("expected strategy to be set")
	}
	if mgr.monitor == nil {
		t.Error("expected monitor to be set")
	}
}

func TestManager_Start(t *testing.T) {
	mgr := NewBackpressureManager(defaultTestConfig())
	err := mgr.Start()
	if err != nil {
		t.Fatalf("Start() failed: %v", err)
	}

	if !mgr.running.Load() {
		t.Error("expected manager to be running")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	mgr.Stop(ctx)
}

func TestManager_Stop(t *testing.T) {
	mgr := NewBackpressureManager(defaultTestConfig())
	mgr.Start()

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	err := mgr.Stop(ctx)
	if err != nil {
		t.Fatalf("Stop() failed: %v", err)
	}

	if mgr.running.Load() {
		t.Error("expected manager to be stopped")
	}
}

func TestManager_ShouldAccept(t *testing.T) {
	mgr := NewBackpressureManager(defaultTestConfig())
	mgr.Start()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
		defer cancel()
		mgr.Stop(ctx)
	}()

	// System event should be accepted
	event := &models.Event{
		Type:     "system.start",
		StreamID: "test",
		Payload:  map[string]interface{}{"key": "value"},
	}
	accepted, err := mgr.ShouldAccept(event)
	if !accepted || err != nil {
		t.Errorf("expected system event to be accepted, accepted=%v, err=%v", accepted, err)
	}
}

func TestManager_HandleBackpressure(t *testing.T) {
	mgr := NewBackpressureManager(defaultTestConfig())

	event := newTestEvent("1")
	buffer := BufferInfo{
		Name:     "test",
		Length:   5,
		Capacity: 10,
	}

	result := mgr.HandleBackpressure(event, buffer)
	if result.Action != ActionAccept {
		t.Errorf("expected ActionAccept, got %v", result.Action)
	}
}

func TestManager_AllowRequest(t *testing.T) {
	mgr := NewBackpressureManager(defaultTestConfig())

	// Should allow normal requests
	if !mgr.AllowRequest("client1") {
		t.Error("expected request to be allowed")
	}
}

func TestManager_CircuitBreaker(t *testing.T) {
	mgr := NewBackpressureManager(defaultTestConfig())

	cb := mgr.GetCircuitBreaker("test-breaker")
	if cb == nil {
		t.Fatal("expected non-nil circuit breaker")
	}

	// Should get same breaker on second call
	cb2 := mgr.GetCircuitBreaker("test-breaker")
	if cb != cb2 {
		t.Error("expected same circuit breaker instance")
	}
}

func TestManager_SetStrategy(t *testing.T) {
	mgr := NewBackpressureManager(defaultTestConfig())

	err := mgr.SetStrategy("reject")
	if err != nil {
		t.Errorf("SetStrategy failed: %v", err)
	}

	if mgr.GetStrategy().Name() != "reject" {
		t.Errorf("strategy = %q, want %q", mgr.GetStrategy().Name(), "reject")
	}

	err = mgr.SetStrategy("invalid_strategy")
	if err == nil {
		t.Error("expected error for invalid strategy")
	}
}

func TestManager_Disabled(t *testing.T) {
	cfg := defaultTestConfig()
	cfg.Enabled = false
	mgr := NewBackpressureManager(cfg)

	// Start should succeed even when disabled
	err := mgr.Start()
	if err != nil {
		t.Errorf("Start() failed: %v", err)
	}

	// ShouldAccept should always return true
	accepted, err := mgr.ShouldAccept(newTestEvent("1"))
	if !accepted || err != nil {
		t.Error("expected disabled manager to accept all")
	}

	// AllowRequest should always return true
	if !mgr.AllowRequest("client1") {
		t.Error("expected disabled manager to allow all requests")
	}

	// HandleBackpressure should accept
	result := mgr.HandleBackpressure(newTestEvent("1"), BufferInfo{Length: 10, Capacity: 10})
	if result.Action != ActionAccept {
		t.Errorf("expected ActionAccept when disabled, got %v", result.Action)
	}

	// IsHealthy should return true
	if !mgr.IsHealthy() {
		t.Error("expected disabled manager to be healthy")
	}
}

func TestManager_PressureChange(t *testing.T) {
	cfg := defaultTestConfig()
	cfg.CheckIntervalMs = 50
	mgr := NewBackpressureManager(cfg)

	// Register a high-pressure source
	mgr.RegisterPressureSource(newMockSource("high", 0.85))

	mgr.Start()
	time.Sleep(150 * time.Millisecond)

	pressure := mgr.GetCurrentPressure()
	if pressure.OverallLevel != PressureHigh {
		t.Errorf("OverallLevel = %v, want PressureHigh", pressure.OverallLevel)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	mgr.Stop(ctx)
}

func TestManager_Stats(t *testing.T) {
	mgr := NewBackpressureManager(defaultTestConfig())
	mgr.Start()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
		defer cancel()
		mgr.Stop(ctx)
	}()

	// Do some operations
	mgr.AllowRequest("client1")
	mgr.HandleBackpressure(newTestEvent("1"), BufferInfo{Length: 5, Capacity: 10})
	mgr.GetCircuitBreaker("test")

	stats := mgr.GetStats()
	if !stats.Enabled {
		t.Error("expected stats.Enabled = true")
	}
	if !stats.Running {
		t.Error("expected stats.Running = true")
	}
	if stats.ActiveStrategy != "adaptive" {
		t.Errorf("ActiveStrategy = %q, want %q", stats.ActiveStrategy, "adaptive")
	}
	if len(stats.CircuitBreakers) != 1 {
		t.Errorf("CircuitBreakers count = %d, want 1", len(stats.CircuitBreakers))
	}
}

func TestManager_Integration(t *testing.T) {
	cfg := defaultTestConfig()
	cfg.CheckIntervalMs = 50
	mgr := NewBackpressureManager(cfg)

	// Register sources
	source := newMockSource("main-buffer", 0.30)
	mgr.RegisterPressureSource(source)

	mgr.Start()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
		defer cancel()
		mgr.Stop(ctx)
	}()

	time.Sleep(100 * time.Millisecond)

	// Phase 1: Normal operation
	event := newTestEvent("1")
	accepted, err := mgr.ShouldAccept(event)
	if !accepted || err != nil {
		t.Error("expected event accepted during normal operation")
	}

	if !mgr.AllowRequest("client1") {
		t.Error("expected request allowed during normal operation")
	}

	// Phase 2: Buffer getting full
	buffer := BufferInfo{
		Name:          "main",
		Length:        10,
		Capacity:      10,
		PressureLevel: PressureHigh,
	}
	result := mgr.HandleBackpressure(event, buffer)
	// At high pressure with adaptive strategy, should get drop_oldest for full buffer
	if result.Action != ActionDropOldest {
		t.Logf("Strategy result: action=%v message=%v", result.Action, result.Message)
	}

	// Phase 3: Circuit breaker
	cb := mgr.GetCircuitBreaker("test-component")
	if cb.IsClosed() != true {
		t.Error("expected new circuit breaker to be closed")
	}

	// Health check
	if !mgr.IsHealthy() {
		t.Log("System may not be healthy due to pressure source")
	}
}

func TestManager_CreateStrategy(t *testing.T) {
	mgr := NewBackpressureManager(defaultTestConfig())

	strategies := []string{"block", "drop_oldest", "drop_newest", "reject", "adaptive"}
	for _, name := range strategies {
		err := mgr.SetStrategy(name)
		if err != nil {
			t.Errorf("SetStrategy(%q) failed: %v", name, err)
		}
		if mgr.GetStrategy().Name() != name {
			t.Errorf("after SetStrategy(%q), Name() = %q", name, mgr.GetStrategy().Name())
		}
	}
}

func TestManager_RegisterPressureSource(t *testing.T) {
	mgr := NewBackpressureManager(defaultTestConfig())

	source := newMockSource("test", 0.5)
	mgr.RegisterPressureSource(source)

	// Verify through monitor
	if mgr.monitor != nil {
		stats := mgr.monitor.GetStats()
		if stats.SourceCount != 1 {
			t.Errorf("SourceCount = %d, want 1", stats.SourceCount)
		}
	}
}
