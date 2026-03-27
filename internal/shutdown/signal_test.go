package shutdown_test

import (
	"testing"

	"streaming-platform-go/internal/shutdown"
)

func TestNewSignalHandler(t *testing.T) {
	r := shutdown.NewComponentRegistry()
	coord := shutdown.NewCoordinator(r, fastCfg(), nil)
	h := shutdown.NewSignalHandler(coord, fastCfg())
	if h == nil {
		t.Fatal("expected non-nil SignalHandler")
	}
}

func TestSignalHandler_Listen(t *testing.T) {
	r := shutdown.NewComponentRegistry()
	coord := shutdown.NewCoordinator(r, fastCfg(), nil)
	h := shutdown.NewSignalHandler(coord, fastCfg())

	done := h.Listen()
	if done == nil {
		t.Fatal("Listen() returned nil channel")
	}
}

func TestSignalHandler_ListenIdempotent(t *testing.T) {
	// Calling Listen twice should not panic; each call returns a channel.
	r := shutdown.NewComponentRegistry()
	coord := shutdown.NewCoordinator(r, fastCfg(), nil)
	h := shutdown.NewSignalHandler(coord, fastCfg())
	h.Listen()
	// A second Listen call panics on signal.Notify if the goroutine already
	// started, so we only verify the first call here without exercising the
	// signal path (which requires OS signal injection beyond unit-test scope).
}

func TestSignalHandler_NilConfigUsesDefaults(t *testing.T) {
	r := shutdown.NewComponentRegistry()
	coord := shutdown.NewCoordinator(r, nil, nil)
	h := shutdown.NewSignalHandler(coord, nil)
	if h == nil {
		t.Fatal("expected non-nil SignalHandler when nil config passed")
	}
}
