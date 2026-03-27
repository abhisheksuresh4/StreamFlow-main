// internal/metrics/health.go
package metrics

import (
	"context"
	"runtime"
	"sync"
	"time"
)

// ============================================================================
// Health Status Types
// ============================================================================

// HealthStatus represents the health state of a component
type HealthStatus string

const (
	HealthStatusHealthy   HealthStatus = "healthy"
	HealthStatusDegraded  HealthStatus = "degraded"
	HealthStatusUnhealthy HealthStatus = "unhealthy"
	HealthStatusUnknown   HealthStatus = "unknown"
)

// ============================================================================
// Health Check Interface
// ============================================================================

// HealthCheck is implemented by objects that can perform health checks
type HealthCheck interface {
	Check(ctx context.Context) HealthResult
	Name() string
}

// HealthResult holds the result of a single health check
type HealthResult struct {
	Status    HealthStatus           `json:"status"`
	Message   string                 `json:"message"`
	Duration  time.Duration          `json:"duration_ms"`
	Timestamp time.Time              `json:"timestamp"`
	Details   map[string]interface{} `json:"details,omitempty"`
}

// SystemHealth holds the overall system health
type SystemHealth struct {
	Status     HealthStatus            `json:"status"`
	Components map[string]HealthResult `json:"components"`
	Timestamp  time.Time               `json:"timestamp"`
	Version    string                  `json:"version"`
	Uptime     time.Duration           `json:"uptime"`
}

// ============================================================================
// HealthChecker
// ============================================================================

// HealthChecker manages and runs health checks
type HealthChecker struct {
	checks  map[string]HealthCheck
	mu      sync.RWMutex
	timeout time.Duration
}

// NewHealthChecker creates a new health checker
func NewHealthChecker(timeout time.Duration) *HealthChecker {
	if timeout == 0 {
		timeout = 5 * time.Second
	}
	return &HealthChecker{
		checks:  make(map[string]HealthCheck),
		timeout: timeout,
	}
}

// Register adds a health check
func (hc *HealthChecker) Register(check HealthCheck) {
	hc.mu.Lock()
	defer hc.mu.Unlock()
	hc.checks[check.Name()] = check
}

// Unregister removes a health check
func (hc *HealthChecker) Unregister(name string) {
	hc.mu.Lock()
	defer hc.mu.Unlock()
	delete(hc.checks, name)
}

// CheckAll runs all registered health checks
func (hc *HealthChecker) CheckAll(ctx context.Context) SystemHealth {
	hc.mu.RLock()
	checks := make(map[string]HealthCheck, len(hc.checks))
	for k, v := range hc.checks {
		checks[k] = v
	}
	hc.mu.RUnlock()

	health := SystemHealth{
		Status:     HealthStatusHealthy,
		Components: make(map[string]HealthResult),
		Timestamp:  time.Now(),
		Version:    "1.0.0",
	}

	for name, check := range checks {
		result := hc.runCheck(ctx, check)
		health.Components[name] = result

		// Update overall status (worst case wins)
		if result.Status == HealthStatusUnhealthy {
			health.Status = HealthStatusUnhealthy
		} else if result.Status == HealthStatusDegraded && health.Status != HealthStatusUnhealthy {
			health.Status = HealthStatusDegraded
		} else if result.Status == HealthStatusUnknown && health.Status == HealthStatusHealthy {
			health.Status = HealthStatusUnknown
		}
	}

	return health
}

// CheckOne runs a specific health check by name
func (hc *HealthChecker) CheckOne(ctx context.Context, name string) (HealthResult, error) {
	hc.mu.RLock()
	check, ok := hc.checks[name]
	hc.mu.RUnlock()

	if !ok {
		return HealthResult{
			Status:    HealthStatusUnknown,
			Message:   "health check not found: " + name,
			Timestamp: time.Now(),
		}, ErrHealthCheckNotFound
	}

	return hc.runCheck(ctx, check), nil
}

// IsHealthy returns true if all checks pass
func (hc *HealthChecker) IsHealthy(ctx context.Context) bool {
	health := hc.CheckAll(ctx)
	return health.Status == HealthStatusHealthy
}

// IsReady returns true if the system is ready to serve requests
func (hc *HealthChecker) IsReady(ctx context.Context) bool {
	health := hc.CheckAll(ctx)
	return health.Status != HealthStatusUnhealthy
}

// IsLive returns true if the system is alive (not completely broken)
func (hc *HealthChecker) IsLive(ctx context.Context) bool {
	// Liveness just checks goroutine count is reasonable
	return runtime.NumGoroutine() < 100000
}

// runCheck executes a single health check with timeout
func (hc *HealthChecker) runCheck(ctx context.Context, check HealthCheck) HealthResult {
	checkCtx, cancel := context.WithTimeout(ctx, hc.timeout)
	defer cancel()

	start := time.Now()
	resultCh := make(chan HealthResult, 1)

	go func() {
		resultCh <- check.Check(checkCtx)
	}()

	select {
	case result := <-resultCh:
		result.Duration = time.Since(start)
		result.Timestamp = time.Now()
		return result
	case <-checkCtx.Done():
		return HealthResult{
			Status:    HealthStatusUnknown,
			Message:   "health check timed out",
			Duration:  time.Since(start),
			Timestamp: time.Now(),
		}
	}
}

// ============================================================================
// Health Check Errors
// ============================================================================

var (
	ErrHealthCheckNotFound = errorString("health check not found")
	ErrHealthCheckFailed   = errorString("health check failed")
	ErrHealthCheckTimeout  = errorString("health check timed out")
)

// ============================================================================
// Built-in Health Checks
// ============================================================================

// MemoryHealthCheck checks system memory usage
type MemoryHealthCheck struct {
	ThresholdMB float64
}

func (m *MemoryHealthCheck) Name() string { return "memory" }

func (m *MemoryHealthCheck) Check(ctx context.Context) HealthResult {
	var memStats runtime.MemStats
	runtime.ReadMemStats(&memStats)

	allocMB := float64(memStats.Alloc) / (1024 * 1024)
	pct := allocMB / m.ThresholdMB * 100

	details := map[string]interface{}{
		"alloc_mb":     allocMB,
		"threshold_mb": m.ThresholdMB,
		"usage_pct":    pct,
	}

	if pct > 90 {
		return HealthResult{
			Status:  HealthStatusUnhealthy,
			Message: "memory usage critical",
			Details: details,
		}
	}
	if pct > 80 {
		return HealthResult{
			Status:  HealthStatusDegraded,
			Message: "memory usage elevated",
			Details: details,
		}
	}
	return HealthResult{
		Status:  HealthStatusHealthy,
		Message: "memory usage normal",
		Details: details,
	}
}

// GoroutineHealthCheck checks the number of goroutines
type GoroutineHealthCheck struct {
	Threshold int
}

func (g *GoroutineHealthCheck) Name() string { return "goroutines" }

func (g *GoroutineHealthCheck) Check(ctx context.Context) HealthResult {
	count := runtime.NumGoroutine()
	pct := float64(count) / float64(g.Threshold) * 100

	details := map[string]interface{}{
		"count":     count,
		"threshold": g.Threshold,
		"usage_pct": pct,
	}

	if pct > 90 {
		return HealthResult{
			Status:  HealthStatusUnhealthy,
			Message: "too many goroutines",
			Details: details,
		}
	}
	if pct > 75 {
		return HealthResult{
			Status:  HealthStatusDegraded,
			Message: "goroutine count elevated",
			Details: details,
		}
	}
	return HealthResult{
		Status:  HealthStatusHealthy,
		Message: "goroutine count normal",
		Details: details,
	}
}

// ComponentHealthCheck checks if a named component is running
type ComponentHealthCheck struct {
	ComponentName string
	IsRunning     func() bool
	GetDetails    func() map[string]interface{}
}

func (c *ComponentHealthCheck) Name() string { return c.ComponentName }

func (c *ComponentHealthCheck) Check(ctx context.Context) HealthResult {
	details := make(map[string]interface{})
	if c.GetDetails != nil {
		details = c.GetDetails()
	}

	if !c.IsRunning() {
		return HealthResult{
			Status:  HealthStatusUnhealthy,
			Message: c.ComponentName + " is not running",
			Details: details,
		}
	}

	return HealthResult{
		Status:  HealthStatusHealthy,
		Message: c.ComponentName + " is running",
		Details: details,
	}
}

// EventChannelHealthCheck checks main event channel utilization
type EventChannelHealthCheck struct {
	Channel interface {
		Len() int
		Cap() int
	}
	Threshold float64 // 0-1, e.g. 0.95
}

// chanWrapper wraps a channel to implement Len() and Cap()
type ChanWrapper struct {
	LenFn func() int
	CapFn func() int
}

func (cw *ChanWrapper) Len() int { return cw.LenFn() }
func (cw *ChanWrapper) Cap() int { return cw.CapFn() }

func (e *EventChannelHealthCheck) Name() string { return "event_channel" }

func (e *EventChannelHealthCheck) Check(ctx context.Context) HealthResult {
	if e.Channel == nil {
		return HealthResult{
			Status:  HealthStatusUnknown,
			Message: "event channel not configured",
		}
	}

	length := e.Channel.Len()
	capacity := e.Channel.Cap()
	utilization := 0.0
	if capacity > 0 {
		utilization = float64(length) / float64(capacity)
	}

	details := map[string]interface{}{
		"length":      length,
		"capacity":    capacity,
		"utilization": utilization,
	}

	if utilization > 0.95 {
		return HealthResult{
			Status:  HealthStatusUnhealthy,
			Message: "event channel nearly full",
			Details: details,
		}
	}
	if utilization > 0.80 {
		return HealthResult{
			Status:  HealthStatusDegraded,
			Message: "event channel busy",
			Details: details,
		}
	}
	return HealthResult{
		Status:  HealthStatusHealthy,
		Message: "event channel healthy",
		Details: details,
	}
}
