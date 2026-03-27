package shutdown

import (
	"context"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/rs/zerolog/log"
)

// SignalHandler listens for OS signals and triggers coordinated shutdown.
// On the first SIGINT/SIGTERM it initiates graceful shutdown.
// On a second signal it force-exits after ForceExitTimeout.
type SignalHandler struct {
	coordinator  *Coordinator
	config       CoordinatorConfig
	sigChan      chan os.Signal
	shutdownDone chan struct{}
	firstSeen    atomic.Bool
}

// NewSignalHandler creates a SignalHandler that delegates shutdown to coord.
func NewSignalHandler(coord *Coordinator, cfg *CoordinatorConfig) *SignalHandler {
	dcfg := defaultCoordinatorConfig()
	if cfg != nil {
		dcfg = *cfg
	}
	return &SignalHandler{
		coordinator:  coord,
		config:       dcfg,
		sigChan:      make(chan os.Signal, 2),
		shutdownDone: make(chan struct{}),
	}
}

// Listen starts the signal-listener goroutine and returns a channel that is
// closed when graceful shutdown has completed.
func (h *SignalHandler) Listen() <-chan struct{} {
	signal.Notify(h.sigChan, syscall.SIGINT, syscall.SIGTERM)
	go h.handleSignals()
	return h.shutdownDone
}

// WaitForShutdown blocks until either the graceful shutdown finishes or a
// second signal forces an immediate exit.
func (h *SignalHandler) WaitForShutdown() {
	<-h.Listen()
}

// handleSignals is the main signal-dispatch loop.
func (h *SignalHandler) handleSignals() {
	defer close(h.shutdownDone)

	sig := <-h.sigChan
	log.Info().Str("signal", sig.String()).Msg("Shutdown signal received, initiating graceful shutdown...")

	h.firstSeen.Store(true)

	// Launch the graceful shutdown in a separate goroutine so we can watch for
	// a second signal concurrently.
	shutdownResult := make(chan struct{}, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), h.config.TotalTimeout)
		defer cancel()
		h.coordinator.Shutdown(ctx)
		shutdownResult <- struct{}{}
	}()

	// Wait for graceful shutdown to finish OR a second signal / timeout.
	forceTimer := time.NewTimer(h.config.TotalTimeout + h.config.ForceExitTimeout)
	defer forceTimer.Stop()

	select {
	case <-shutdownResult:
		// Graceful shutdown completed.
		return
	case sig2 := <-h.sigChan:
		log.Warn().Str("signal", sig2.String()).Msg("Second signal received, forcing immediate exit!")
		// Brief window for final log flushing.
		time.Sleep(100 * time.Millisecond)
		os.Exit(1)
	case <-forceTimer.C:
		log.Warn().Msg("Shutdown timeout exceeded, forcing exit")
		os.Exit(1)
	}
}
