package shutdown

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/rs/zerolog/log"
)

// CoordinatorConfig controls the overall shutdown budget and per-component defaults.
type CoordinatorConfig struct {
	// TotalTimeout is the wall-clock budget for the entire shutdown sequence.
	TotalTimeout time.Duration
	// ComponentTimeout is the default per-component shutdown budget when
	// ComponentInfo.Timeout is zero.
	ComponentTimeout time.Duration
	// DrainTimeout is passed to the DrainManager when draining channels.
	DrainTimeout time.Duration
	// ForceExitTimeout is how long to wait after a second signal before os.Exit.
	ForceExitTimeout time.Duration
	// LogProgress emits a log line before and after every component shutdown.
	LogProgress bool
}

func defaultCoordinatorConfig() CoordinatorConfig {
	return CoordinatorConfig{
		TotalTimeout:     30 * time.Second,
		ComponentTimeout: 10 * time.Second,
		DrainTimeout:     15 * time.Second,
		ForceExitTimeout: 5 * time.Second,
		LogProgress:      true,
	}
}

// ShutdownResult records the outcome of shutting down a single component.
type ShutdownResult struct {
	ComponentName string
	Duration      time.Duration
	Error         error
	// Success is true when the component stopped without error and within timeout.
	Success bool
	// Skipped is true when the component was not running at shutdown time.
	Skipped bool
	// TimedOut is true when the per-component deadline was exceeded.
	TimedOut bool
}

// ShutdownReport is the full post-mortem summary returned by Coordinator.Shutdown.
type ShutdownReport struct {
	StartTime          time.Time
	EndTime            time.Time
	TotalDuration      time.Duration
	Results            []ShutdownResult
	DrainResults       []DrainResult
	Success            bool
	ErrorCount         int
	ComponentsShutdown int
	ComponentsSkipped  int
	ComponentsTimedOut int
	ComponentsFailed   int
	// ProgressPct is 0-100 and is updated during shutdown (useful for probes).
	ProgressPct int
}

// Coordinator orchestrates ordered, timeout-bounded shutdown across all
// registered components in dependency-correct order.
type Coordinator struct {
	registry     *ComponentRegistry
	config       CoordinatorConfig
	drainManager *DrainManager
	errHandler   *ErrorHandler
	shutdownOnce sync.Once
	report       ShutdownReport
	mu           sync.Mutex
}

// NewCoordinator creates a Coordinator.  Pass nil cfg and/or nil drainManager
// to use safe defaults.
func NewCoordinator(registry *ComponentRegistry, cfg *CoordinatorConfig, drainManager *DrainManager) *Coordinator {
	dcfg := defaultCoordinatorConfig()
	if cfg != nil {
		dcfg = *cfg
	}
	if drainManager == nil {
		drainManager = NewDrainManager(nil)
	}
	c := &Coordinator{
		registry:     registry,
		config:       dcfg,
		drainManager: drainManager,
		errHandler:   NewErrorHandler(),
	}
	c.errHandler.OnError(func(e ShutdownError) {
		switch e.Severity {
		case SeverityFatal, SeverityError:
			log.Error().
				Str("component", e.Component).
				Str("operation", e.Operation).
				Str("severity", e.Severity.String()).
				Err(e.Err).
				Msg("Shutdown error")
		case SeverityWarning:
			log.Warn().
				Str("component", e.Component).
				Str("operation", e.Operation).
				Err(e.Err).
				Msg("Shutdown warning")
		}
	})
	return c
}

// RegisterComponent is a convenience method that adds a component to the
// underlying registry after construction.
func (c *Coordinator) RegisterComponent(info ComponentInfo) {
	c.registry.Register(info)
}

// Shutdown executes the full ordered shutdown sequence exactly once.
// Subsequent calls return the cached report immediately.
func (c *Coordinator) Shutdown(ctx context.Context) ShutdownReport {
	c.shutdownOnce.Do(func() {
		c.report = c.run(ctx)
	})
	return c.report
}

// GetReport returns the most recent shutdown report.
func (c *Coordinator) GetReport() ShutdownReport {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.report
}

// run performs the actual ordered shutdown and returns the final report.
func (c *Coordinator) run(parentCtx context.Context) ShutdownReport {
	start := time.Now()
	log.Info().Msg("Initiating graceful shutdown...")

	totalCtx, totalCancel := context.WithTimeout(parentCtx, c.config.TotalTimeout)
	defer totalCancel()

	ordered := c.registry.GetShutdownOrder()
	results := make([]ShutdownResult, 0, len(ordered))

	for i, info := range ordered {
		// Update progress percentage visible during shutdown
		c.mu.Lock()
		c.report.ProgressPct = (i * 100) / len(ordered)
		c.mu.Unlock()

		select {
		case <-totalCtx.Done():
			// Total budget exhausted – mark remaining as timed-out
			results = append(results, ShutdownResult{
				ComponentName: info.Component.Name(),
				TimedOut:      true,
				Error:         errors.New("total shutdown timeout exceeded"),
			})
			continue
		default:
		}

		result := c.shutdownComponent(totalCtx, info)
		results = append(results, result)
		c.logResult(result)
	}

	// Drain buffered channels after components are stopped
	drainResults := c.drainManager.DrainAll(totalCtx)

	end := time.Now()
	report := c.buildReport(start, end, results, drainResults)
	c.logReport(report)

	c.mu.Lock()
	c.report = report
	c.mu.Unlock()

	return report
}

// shutdownComponent stops one component, enforcing its individual timeout.
func (c *Coordinator) shutdownComponent(parent context.Context, info ComponentInfo) ShutdownResult {
	name := info.Component.Name()

	if !info.Component.IsRunning() {
		if c.config.LogProgress {
			log.Info().Str("component", name).Msg("Component already stopped, skipping")
		}
		return ShutdownResult{ComponentName: name, Skipped: true, Success: true}
	}

	timeout := c.config.ComponentTimeout
	if info.Timeout > 0 {
		timeout = info.Timeout
	}

	if c.config.LogProgress {
		log.Info().
			Str("component", name).
			Int("priority", info.Priority).
			Dur("timeout", timeout).
			Msg("Shutting down component")
	}

	compCtx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()

	t := time.Now()
	err := info.Component.Shutdown(compCtx)
	dur := time.Since(t)

	result := ShutdownResult{
		ComponentName: name,
		Duration:      dur,
		Error:         err,
	}

	timedOut := errors.Is(err, context.DeadlineExceeded)
	result.TimedOut = timedOut
	result.Success = err == nil

	if err != nil {
		sev := ClassifyComponentError(err, info.Critical, timedOut)
		c.errHandler.Record(ShutdownError{
			Component: name,
			Operation: "Shutdown",
			Err:       err,
			Severity:  sev,
		})
	}
	return result
}

// buildReport aggregates results into the final ShutdownReport.
func (c *Coordinator) buildReport(start, end time.Time, results []ShutdownResult, drainResults []DrainResult) ShutdownReport {
	report := ShutdownReport{
		StartTime:     start,
		EndTime:       end,
		TotalDuration: end.Sub(start),
		Results:       results,
		DrainResults:  drainResults,
		ProgressPct:   100,
	}
	for _, r := range results {
		switch {
		case r.Skipped:
			report.ComponentsSkipped++
		case r.TimedOut:
			report.ComponentsTimedOut++
			report.ErrorCount++
		case r.Error != nil:
			report.ComponentsFailed++
			report.ErrorCount++
		default:
			report.ComponentsShutdown++
		}
	}
	report.Success = report.ErrorCount == 0
	return report
}

// logResult logs the outcome of shutting down a single component.
func (c *Coordinator) logResult(r ShutdownResult) {
	if !c.config.LogProgress {
		return
	}
	switch {
	case r.Skipped:
		// already logged in shutdownComponent
	case r.TimedOut:
		log.Warn().
			Str("component", r.ComponentName).
			Dur("duration", r.Duration).
			Msg("Component shutdown timed out")
	case r.Error != nil:
		log.Error().
			Str("component", r.ComponentName).
			Dur("duration", r.Duration).
			Err(r.Error).
			Msg("Component shutdown failed")
	default:
		log.Info().
			Str("component", r.ComponentName).
			Dur("duration", r.Duration).
			Msg("Component shutdown complete")
	}
}

// logReport prints the human-readable shutdown summary.
func (c *Coordinator) logReport(r ShutdownReport) {
	status := "SUCCESS"
	if !r.Success {
		if r.ComponentsFailed > 0 {
			status = "COMPLETED WITH ERRORS"
		} else {
			status = "COMPLETED WITH WARNINGS"
		}
	}

	log.Info().Msg("═══════════════════════════════════════════════════")
	if r.Success {
		log.Info().Msg("          SHUTDOWN REPORT")
	} else {
		log.Warn().Msg("          SHUTDOWN REPORT (WITH ERRORS)")
	}
	log.Info().Msg("═══════════════════════════════════════════════════")
	log.Info().Dur("total", r.TotalDuration).Msg("Total Duration")
	log.Info().
		Int("shutdown", r.ComponentsShutdown).
		Int("skipped", r.ComponentsSkipped).
		Int("failed", r.ComponentsFailed).
		Int("timed_out", r.ComponentsTimedOut).
		Msg("Components")

	if len(r.DrainResults) > 0 {
		totalDrained := 0
		for _, dr := range r.DrainResults {
			totalDrained += dr.ItemsDrained
		}
		log.Info().
			Int("channels", len(r.DrainResults)).
			Int("events", totalDrained).
			Msg("Channels Drained")
	}

	if !r.Success {
		errs := c.errHandler.GetBySeverity(SeverityError)
		errs = append(errs, c.errHandler.GetBySeverity(SeverityFatal)...)
		errs = append(errs, c.errHandler.GetBySeverity(SeverityWarning)...)
		if len(errs) > 0 {
			log.Warn().Msg("Errors:")
			for _, e := range errs {
				log.Warn().Msg(fmt.Sprintf("  - %s: %v", e.Component, e.Err))
			}
		}
	}

	log.Info().Str("status", status).Msg("Status")
	log.Info().Msg("═══════════════════════════════════════════════════")
}
