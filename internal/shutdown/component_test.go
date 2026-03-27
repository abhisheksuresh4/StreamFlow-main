package shutdown_test

import (
	"context"
	"testing"
	"time"

	"streaming-platform-go/internal/shutdown"
)

// mockComponent is a controllable test double for the Component interface.
type mockComponent struct {
	name       string
	running    bool
	shutdownFn func(ctx context.Context) error
}

func (m *mockComponent) Name() string    { return m.name }
func (m *mockComponent) IsRunning() bool { return m.running }
func (m *mockComponent) Shutdown(ctx context.Context) error {
	m.running = false
	if m.shutdownFn != nil {
		return m.shutdownFn(ctx)
	}
	return nil
}

func TestNewComponentRegistry(t *testing.T) {
	r := shutdown.NewComponentRegistry()
	if r == nil {
		t.Fatal("expected non-nil registry")
	}
	if r.Count() != 0 {
		t.Errorf("expected 0 components, got %d", r.Count())
	}
}

func TestRegistry_Register(t *testing.T) {
	r := shutdown.NewComponentRegistry()
	r.Register(shutdown.ComponentInfo{
		Component: &mockComponent{name: "alpha", running: true},
		Priority:  1,
	})
	if r.Count() != 1 {
		t.Errorf("expected 1 component, got %d", r.Count())
	}
}

func TestRegistry_GetAll(t *testing.T) {
	r := shutdown.NewComponentRegistry()
	r.Register(shutdown.ComponentInfo{Component: &mockComponent{name: "a"}, Priority: 2})
	r.Register(shutdown.ComponentInfo{Component: &mockComponent{name: "b"}, Priority: 1})

	all := r.GetAll()
	if len(all) != 2 {
		t.Fatalf("expected 2, got %d", len(all))
	}
}

func TestRegistry_GetByName(t *testing.T) {
	r := shutdown.NewComponentRegistry()
	r.Register(shutdown.ComponentInfo{Component: &mockComponent{name: "broker"}, Priority: 1})

	info, ok := r.GetByName("broker")
	if !ok {
		t.Fatal("expected to find 'broker'")
	}
	if info.Component.Name() != "broker" {
		t.Errorf("unexpected name: %s", info.Component.Name())
	}

	_, ok = r.GetByName("missing")
	if ok {
		t.Error("expected not found for 'missing'")
	}
}

func TestRegistry_GetShutdownOrder(t *testing.T) {
	r := shutdown.NewComponentRegistry()
	r.Register(shutdown.ComponentInfo{Component: &mockComponent{name: "c"}, Priority: 3})
	r.Register(shutdown.ComponentInfo{Component: &mockComponent{name: "a"}, Priority: 1})
	r.Register(shutdown.ComponentInfo{Component: &mockComponent{name: "b"}, Priority: 2})

	ordered := r.GetShutdownOrder()
	names := make([]string, len(ordered))
	for i, o := range ordered {
		names[i] = o.Component.Name()
	}
	if names[0] != "a" || names[1] != "b" || names[2] != "c" {
		t.Errorf("wrong order: %v", names)
	}
}

func TestRegistry_DuplicateName(t *testing.T) {
	r := shutdown.NewComponentRegistry()
	r.Register(shutdown.ComponentInfo{Component: &mockComponent{name: "dup"}, Priority: 1})
	r.Register(shutdown.ComponentInfo{Component: &mockComponent{name: "dup"}, Priority: 2})
	if r.Count() != 2 {
		t.Errorf("expected 2, got %d", r.Count())
	}
}

func TestComponentInfo_Timeout(t *testing.T) {
	info := shutdown.ComponentInfo{
		Component: &mockComponent{name: "x"},
		Priority:  1,
		Timeout:   5 * time.Second,
		Critical:  true,
	}
	if info.Timeout != 5*time.Second {
		t.Errorf("unexpected timeout: %v", info.Timeout)
	}
	if !info.Critical {
		t.Error("expected critical=true")
	}
}
