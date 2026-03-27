package shutdown_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"streaming-platform-go/internal/shutdown"
)

func newRegistry(components ...shutdown.ComponentInfo) *shutdown.ComponentRegistry {
	r := shutdown.NewComponentRegistry()
	for _, c := range components {
		r.Register(c)
	}
	return r
}

func fastCfg() *shutdown.CoordinatorConfig {
	return &shutdown.CoordinatorConfig{
		TotalTimeout:     5 * time.Second,
		ComponentTimeout: 1 * time.Second,
		DrainTimeout:     1 * time.Second,
		ForceExitTimeout: 1 * time.Second,
		LogProgress:      false,
	}
}

func TestNewCoordinator(t *testing.T) {
	r := shutdown.NewComponentRegistry()
	c := shutdown.NewCoordinator(r, fastCfg(), nil)
	if c == nil {
		t.Fatal("expected non-nil coordinator")
	}
}

func TestCoordinator_AllSuccess(t *testing.T) {
	a := &mockComponent{name: "A", running: true}
	b := &mockComponent{name: "B", running: true}
	r := newRegistry(
		shutdown.ComponentInfo{Component: a, Priority: 1},
		shutdown.ComponentInfo{Component: b, Priority: 2},
	)
	c := shutdown.NewCoordinator(r, fastCfg(), nil)
	report := c.Shutdown(context.Background())
	if !report.Success {
		t.Errorf("expected success, got errors: %d", report.ErrorCount)
	}
	if report.ComponentsShutdown != 2 {
		t.Errorf("expected 2 shutdown, got %d", report.ComponentsShutdown)
	}
}

func TestCoordinator_SkipNotRunning(t *testing.T) {
	mc := &mockComponent{name: "stopped", running: false}
	r := newRegistry(shutdown.ComponentInfo{Component: mc, Priority: 1})
	c := shutdown.NewCoordinator(r, fastCfg(), nil)
	report := c.Shutdown(context.Background())
	if report.ComponentsSkipped != 1 {
		t.Errorf("expected 1 skipped, got %d", report.ComponentsSkipped)
	}
}

func TestCoordinator_ShutdownOrder(t *testing.T) {
	var order []string
	makeC := func(name string, priority int) shutdown.ComponentInfo {
		return shutdown.ComponentInfo{
			Component: &mockComponent{
				name:    name,
				running: true,
				shutdownFn: func(_ context.Context) error {
					order = append(order, name)
					return nil
				},
			},
			Priority: priority,
		}
	}
	r := newRegistry(makeC("C", 3), makeC("A", 1), makeC("B", 2))
	c := shutdown.NewCoordinator(r, fastCfg(), nil)
	c.Shutdown(context.Background())
	if len(order) != 3 || order[0] != "A" || order[1] != "B" || order[2] != "C" {
		t.Errorf("wrong shutdown order: %v", order)
	}
}

func TestCoordinator_NonCriticalFailure(t *testing.T) {
	bad := &mockComponent{
		name:    "flaky",
		running: true,
		shutdownFn: func(_ context.Context) error {
			return errors.New("flaky error")
		},
	}
	good := &mockComponent{name: "good", running: true}
	r := newRegistry(
		shutdown.ComponentInfo{Component: bad, Priority: 1, Critical: false},
		shutdown.ComponentInfo{Component: good, Priority: 2},
	)
	c := shutdown.NewCoordinator(r, fastCfg(), nil)
	report := c.Shutdown(context.Background())
	// good should still get shut down despite bad failing
	if good.IsRunning() {
		t.Error("good component should have been shut down")
	}
	if report.Success {
		t.Error("expected success=false due to non-critical failure")
	}
	if report.ComponentsFailed != 1 {
		t.Errorf("expected 1 failed, got %d", report.ComponentsFailed)
	}
}

func TestCoordinator_ComponentTimeout(t *testing.T) {
	slow := &mockComponent{
		name:    "slow",
		running: true,
		shutdownFn: func(ctx context.Context) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(5 * time.Second):
				return nil
			}
		},
	}
	r := newRegistry(shutdown.ComponentInfo{
		Component: slow,
		Priority:  1,
		Timeout:   50 * time.Millisecond,
	})
	c := shutdown.NewCoordinator(r, fastCfg(), nil)
	report := c.Shutdown(context.Background())
	if report.ComponentsTimedOut != 1 {
		t.Errorf("expected 1 timed out, got %d", report.ComponentsTimedOut)
	}
}

func TestCoordinator_ShutdownOnce(t *testing.T) {
	mc := &mockComponent{name: "X", running: true}
	r := newRegistry(shutdown.ComponentInfo{Component: mc, Priority: 1})
	c := shutdown.NewCoordinator(r, fastCfg(), nil)

	report1 := c.Shutdown(context.Background())
	report2 := c.Shutdown(context.Background())
	// Both should return the same cached report
	if report1.StartTime != report2.StartTime {
		t.Error("expected second Shutdown to return cached report")
	}
}

func TestCoordinator_Report(t *testing.T) {
	r := shutdown.NewComponentRegistry()
	c := shutdown.NewCoordinator(r, fastCfg(), nil)
	c.Shutdown(context.Background())
	rpt := c.GetReport()
	if rpt.StartTime.IsZero() {
		t.Error("expected non-zero start time")
	}
}

func TestCoordinator_PartialFailure(t *testing.T) {
	good := &mockComponent{name: "ok", running: true}
	bad := &mockComponent{
		name:       "bad",
		running:    true,
		shutdownFn: func(_ context.Context) error { return errors.New("oops") },
	}
	r := newRegistry(
		shutdown.ComponentInfo{Component: good, Priority: 1},
		shutdown.ComponentInfo{Component: bad, Priority: 2},
	)
	c := shutdown.NewCoordinator(r, fastCfg(), nil)
	report := c.Shutdown(context.Background())
	if report.ComponentsShutdown != 1 {
		t.Errorf("expected 1 successful, got %d", report.ComponentsShutdown)
	}
	if report.ComponentsFailed != 1 {
		t.Errorf("expected 1 failed, got %d", report.ComponentsFailed)
	}
}

func TestCoordinator_TotalTimeout(t *testing.T) {
	cfg := &shutdown.CoordinatorConfig{
		TotalTimeout:     100 * time.Millisecond,
		ComponentTimeout: 1 * time.Second,
		LogProgress:      false,
	}
	slow := &mockComponent{
		name:    "slow",
		running: true,
		shutdownFn: func(ctx context.Context) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(5 * time.Second):
				return nil
			}
		},
	}
	r := newRegistry(shutdown.ComponentInfo{Component: slow, Priority: 1})
	c := shutdown.NewCoordinator(r, cfg, nil)
	start := time.Now()
	c.Shutdown(context.Background())
	if time.Since(start) > 3*time.Second {
		t.Error("expected total timeout to bound shutdown duration")
	}
}
