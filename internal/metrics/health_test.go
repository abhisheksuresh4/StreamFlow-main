// internal/metrics/health_test.go
package metrics

import (
	"context"
	"testing"
	"time"
)

// ============================================================================
// Mock Health Checks
// ============================================================================

type alwaysHealthyCheck struct{ name string }

func (h *alwaysHealthyCheck) Name() string { return h.name }
func (h *alwaysHealthyCheck) Check(ctx context.Context) HealthResult {
	return HealthResult{Status: HealthStatusHealthy, Message: "all good"}
}

type alwaysDegradedCheck struct{ name string }

func (d *alwaysDegradedCheck) Name() string { return d.name }
func (d *alwaysDegradedCheck) Check(ctx context.Context) HealthResult {
	return HealthResult{Status: HealthStatusDegraded, Message: "somewhat degraded"}
}

type alwaysUnhealthyCheck struct{ name string }

func (u *alwaysUnhealthyCheck) Name() string { return u.name }
func (u *alwaysUnhealthyCheck) Check(ctx context.Context) HealthResult {
	return HealthResult{Status: HealthStatusUnhealthy, Message: "not working"}
}

type slowCheck struct{ name string }

func (s *slowCheck) Name() string { return s.name }
func (s *slowCheck) Check(ctx context.Context) HealthResult {
	select {
	case <-time.After(10 * time.Second):
		return HealthResult{Status: HealthStatusHealthy}
	case <-ctx.Done():
		return HealthResult{Status: HealthStatusUnknown, Message: "cancelled"}
	}
}

// ============================================================================
// Tests
// ============================================================================

func TestNewHealthChecker(t *testing.T) {
	hc := NewHealthChecker(5 * time.Second)
	if hc == nil {
		t.Fatal("expected non-nil health checker")
	}
}

func TestNewHealthChecker_DefaultTimeout(t *testing.T) {
	hc := NewHealthChecker(0)
	if hc.timeout != 5*time.Second {
		t.Errorf("expected default timeout 5s, got %v", hc.timeout)
	}
}

func TestHealthChecker_Register(t *testing.T) {
	hc := NewHealthChecker(time.Second)
	hc.Register(&alwaysHealthyCheck{name: "test"})

	result, err := hc.CheckOne(context.Background(), "test")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.Status != HealthStatusHealthy {
		t.Errorf("expected healthy, got %s", result.Status)
	}
}

func TestHealthChecker_Unregister(t *testing.T) {
	hc := NewHealthChecker(time.Second)
	hc.Register(&alwaysHealthyCheck{name: "test"})
	hc.Unregister("test")

	_, err := hc.CheckOne(context.Background(), "test")
	if err != ErrHealthCheckNotFound {
		t.Errorf("expected ErrHealthCheckNotFound, got %v", err)
	}
}

func TestHealthChecker_CheckAll(t *testing.T) {
	hc := NewHealthChecker(time.Second)
	hc.Register(&alwaysHealthyCheck{name: "comp1"})
	hc.Register(&alwaysHealthyCheck{name: "comp2"})

	health := hc.CheckAll(context.Background())
	if health.Status != HealthStatusHealthy {
		t.Errorf("expected healthy, got %s", health.Status)
	}
	if len(health.Components) != 2 {
		t.Errorf("expected 2 components, got %d", len(health.Components))
	}
}

func TestHealthChecker_CheckOne(t *testing.T) {
	hc := NewHealthChecker(time.Second)
	hc.Register(&alwaysHealthyCheck{name: "test"})

	result, err := hc.CheckOne(context.Background(), "test")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.Status != HealthStatusHealthy {
		t.Errorf("expected healthy, got %s", result.Status)
	}
}

func TestHealthChecker_CheckOne_NotFound(t *testing.T) {
	hc := NewHealthChecker(time.Second)
	_, err := hc.CheckOne(context.Background(), "nonexistent")
	if err != ErrHealthCheckNotFound {
		t.Errorf("expected ErrHealthCheckNotFound, got %v", err)
	}
}

func TestHealthChecker_Healthy(t *testing.T) {
	hc := NewHealthChecker(time.Second)
	hc.Register(&alwaysHealthyCheck{name: "a"})
	hc.Register(&alwaysHealthyCheck{name: "b"})

	health := hc.CheckAll(context.Background())
	if health.Status != HealthStatusHealthy {
		t.Errorf("expected overall healthy, got %s", health.Status)
	}
}

func TestHealthChecker_Degraded(t *testing.T) {
	hc := NewHealthChecker(time.Second)
	hc.Register(&alwaysHealthyCheck{name: "a"})
	hc.Register(&alwaysDegradedCheck{name: "b"})

	health := hc.CheckAll(context.Background())
	if health.Status != HealthStatusDegraded {
		t.Errorf("expected overall degraded, got %s", health.Status)
	}
}

func TestHealthChecker_Unhealthy(t *testing.T) {
	hc := NewHealthChecker(time.Second)
	hc.Register(&alwaysHealthyCheck{name: "a"})
	hc.Register(&alwaysUnhealthyCheck{name: "b"})

	health := hc.CheckAll(context.Background())
	if health.Status != HealthStatusUnhealthy {
		t.Errorf("expected overall unhealthy, got %s", health.Status)
	}
}

func TestHealthChecker_Timeout(t *testing.T) {
	hc := NewHealthChecker(100 * time.Millisecond) // Short timeout
	hc.Register(&slowCheck{name: "slow"})

	health := hc.CheckAll(context.Background())
	result := health.Components["slow"]

	if result.Status != HealthStatusUnknown {
		t.Errorf("expected unknown (timeout), got %s", result.Status)
	}
}

func TestHealthChecker_IsHealthy(t *testing.T) {
	hc := NewHealthChecker(time.Second)
	hc.Register(&alwaysHealthyCheck{name: "a"})

	if !hc.IsHealthy(context.Background()) {
		t.Error("expected IsHealthy to return true")
	}

	hc.Register(&alwaysUnhealthyCheck{name: "b"})
	if hc.IsHealthy(context.Background()) {
		t.Error("expected IsHealthy to return false with unhealthy component")
	}
}

func TestHealthChecker_IsReady(t *testing.T) {
	hc := NewHealthChecker(time.Second)
	hc.Register(&alwaysHealthyCheck{name: "a"})

	if !hc.IsReady(context.Background()) {
		t.Error("expected IsReady true")
	}

	hc.Register(&alwaysDegradedCheck{name: "b"})
	if !hc.IsReady(context.Background()) {
		t.Error("expected IsReady true even with degraded")
	}

	hc.Register(&alwaysUnhealthyCheck{name: "c"})
	if hc.IsReady(context.Background()) {
		t.Error("expected IsReady false with unhealthy")
	}
}

func TestHealthChecker_IsLive(t *testing.T) {
	hc := NewHealthChecker(time.Second)
	if !hc.IsLive(context.Background()) {
		t.Error("expected IsLive to return true")
	}
}

// ============================================================================
// Built-in Health Check Tests
// ============================================================================

func TestMemoryHealthCheck(t *testing.T) {
	check := &MemoryHealthCheck{ThresholdMB: 10000} // Very high threshold
	result := check.Check(context.Background())

	if result.Status != HealthStatusHealthy {
		t.Errorf("expected healthy with high threshold, got %s: %s", result.Status, result.Message)
	}

	if check.Name() != "memory" {
		t.Errorf("expected name 'memory', got %q", check.Name())
	}
}

func TestGoroutineHealthCheck(t *testing.T) {
	check := &GoroutineHealthCheck{Threshold: 100000} // Very high threshold
	result := check.Check(context.Background())

	if result.Status != HealthStatusHealthy {
		t.Errorf("expected healthy with high threshold, got %s", result.Status)
	}

	if check.Name() != "goroutines" {
		t.Errorf("expected name 'goroutines', got %q", check.Name())
	}
}

func TestComponentHealthCheck_Running(t *testing.T) {
	check := &ComponentHealthCheck{
		ComponentName: "broker",
		IsRunning:     func() bool { return true },
		GetDetails: func() map[string]interface{} {
			return map[string]interface{}{"streams": 5}
		},
	}

	result := check.Check(context.Background())
	if result.Status != HealthStatusHealthy {
		t.Errorf("expected healthy, got %s", result.Status)
	}
}

func TestComponentHealthCheck_NotRunning(t *testing.T) {
	check := &ComponentHealthCheck{
		ComponentName: "broker",
		IsRunning:     func() bool { return false },
	}

	result := check.Check(context.Background())
	if result.Status != HealthStatusUnhealthy {
		t.Errorf("expected unhealthy, got %s", result.Status)
	}
}

func TestEventChannelHealthCheck(t *testing.T) {
	check := &EventChannelHealthCheck{
		Channel: &ChanWrapper{
			LenFn: func() int { return 10 },
			CapFn: func() int { return 1000 },
		},
		Threshold: 0.95,
	}

	result := check.Check(context.Background())
	if result.Status != HealthStatusHealthy {
		t.Errorf("expected healthy with low utilization, got %s", result.Status)
	}

	if check.Name() != "event_channel" {
		t.Errorf("expected name 'event_channel', got %q", check.Name())
	}
}

func TestEventChannelHealthCheck_NearFull(t *testing.T) {
	check := &EventChannelHealthCheck{
		Channel: &ChanWrapper{
			LenFn: func() int { return 960 },
			CapFn: func() int { return 1000 },
		},
	}

	result := check.Check(context.Background())
	if result.Status != HealthStatusUnhealthy {
		t.Errorf("expected unhealthy at 96%% utilization, got %s", result.Status)
	}
}

func TestEventChannelHealthCheck_NilChannel(t *testing.T) {
	check := &EventChannelHealthCheck{}
	result := check.Check(context.Background())
	if result.Status != HealthStatusUnknown {
		t.Errorf("expected unknown for nil channel, got %s", result.Status)
	}
}
