// internal/backpressure/manager.go
package backpressure

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"streaming-platform-go/internal/models"

	"github.com/rs/zerolog/log"
)

// ============================================================================
// Manager Errors
// ============================================================================

var (
	ErrInvalidStrategy = errors.New("invalid strategy name")
)

// ============================================================================
// Backpressure Config
// ============================================================================

// BackpressureConfig holds all backpressure configuration
type BackpressureConfig struct {
	Enabled           bool
	Strategy          string
	MaxBufferPercent  float64
	CheckIntervalMs   int
	Thresholds        PressureThresholds
	CircuitBreaker    CircuitBreakerConfig
	RateLimiter       RateLimiterConfig
	ClientRateLimiter RateLimiterConfig
	LoadShedder       LoadShedderConfig
	BlockTimeout      time.Duration
}

// ============================================================================
// Backpressure Stats
// ============================================================================

// BackpressureStats holds comprehensive statistics
type BackpressureStats struct {
	Enabled         bool
	Running         bool
	ActiveStrategy  string
	CurrentPressure SystemPressure
	StrategyStats   StrategyStats
	CircuitBreakers map[string]CircuitBreakerStats
	RateLimiter     RateLimiterStats
	LoadShedder     LoadShedderStats
}

// ============================================================================
// Backpressure Manager
// ============================================================================

// BackpressureManager coordinates all backpressure components
type BackpressureManager struct {
	config            *BackpressureConfig
	monitor           *Monitor
	strategy          Strategy
	circuitBreakers   map[string]*CircuitBreaker
	rateLimiter       *RateLimiter
	clientRateLimiter *ClientRateLimiter
	loadShedder       *LoadShedder
	ctx               context.Context
	cancel            context.CancelFunc
	wg                sync.WaitGroup
	running           atomic.Bool
	mu                sync.RWMutex
}

// NewBackpressureManager creates a new backpressure manager
func NewBackpressureManager(config *BackpressureConfig) *BackpressureManager {
	ctx, cancel := context.WithCancel(context.Background())

	mgr := &BackpressureManager{
		config:          config,
		circuitBreakers: make(map[string]*CircuitBreaker),
		ctx:             ctx,
		cancel:          cancel,
	}

	if !config.Enabled {
		return mgr
	}

	// Create strategy
	strategy, err := mgr.createStrategy(config.Strategy)
	if err != nil {
		log.Warn().Err(err).Str("strategy", config.Strategy).Msg("Invalid strategy, using adaptive")
		strategy = NewAdaptiveStrategy(config.BlockTimeout)
	}
	mgr.strategy = strategy

	// Create monitor
	mgr.monitor = NewMonitor(&MonitorConfig{
		CheckInterval:   time.Duration(config.CheckIntervalMs) * time.Millisecond,
		Thresholds:      config.Thresholds,
		AlertOnHigh:     true,
		AlertOnCritical: true,
		AlertCooldown:   30 * time.Second,
	})

	// Create rate limiter
	if config.RateLimiter.Enabled {
		mgr.rateLimiter = NewRateLimiter(config.RateLimiter)
	}

	// Create client rate limiter
	if config.ClientRateLimiter.Enabled {
		mgr.clientRateLimiter = NewClientRateLimiter(
			config.ClientRateLimiter,
			10000,
			60*time.Second,
		)
	}

	// Create load shedder
	if config.LoadShedder.Enabled {
		mgr.loadShedder = NewLoadShedder(config.LoadShedder)
	}

	return mgr
}

// Start starts the backpressure manager and all sub-components
func (m *BackpressureManager) Start() error {
	if !m.config.Enabled {
		log.Info().Msg("Backpressure manager disabled")
		return nil
	}

	if m.running.Load() {
		return nil
	}

	// Set up monitor callbacks
	m.monitor.OnPressureChange(m.onPressureChange)
	m.monitor.OnAlert(m.onAlert)

	// Start monitor
	if err := m.monitor.Start(); err != nil {
		return err
	}

	m.running.Store(true)

	log.Info().
		Str("strategy", m.strategy.Name()).
		Bool("rate_limiter", m.rateLimiter != nil).
		Bool("client_rate_limiter", m.clientRateLimiter != nil).
		Bool("load_shedder", m.loadShedder != nil).
		Msg("Backpressure manager started")

	return nil
}

// Stop gracefully stops the backpressure manager
func (m *BackpressureManager) Stop(ctx context.Context) error {
	if !m.running.CompareAndSwap(true, false) {
		return nil
	}

	m.cancel()

	if m.monitor != nil {
		if err := m.monitor.Stop(ctx); err != nil {
			log.Error().Err(err).Msg("Error stopping backpressure monitor")
		}
	}

	m.wg.Wait()
	log.Info().Msg("Backpressure manager stopped")
	return nil
}

// Shutdown implements the component interface
func (m *BackpressureManager) Shutdown(ctx context.Context) error {
	return m.Stop(ctx)
}

// Name returns the component name
func (m *BackpressureManager) Name() string {
	return "BackpressureManager"
}

// IsRunning returns true if the manager is currently running
func (m *BackpressureManager) IsRunning() bool {
	return m.running.Load()
}

// ShouldAccept checks if an event should be accepted (rate limiting + load shedding)
func (m *BackpressureManager) ShouldAccept(event *models.Event) (bool, error) {
	if !m.config.Enabled {
		return true, nil
	}

	// Check load shedder
	if m.loadShedder != nil {
		pressure := PressureNone
		if m.monitor != nil {
			pressure = m.monitor.GetCurrentPressure().OverallLevel
		}
		if !m.loadShedder.ShouldAccept(event, pressure) {
			return false, models.ErrSystemOverloaded
		}
	}

	return true, nil
}

// HandleBackpressure applies the active strategy to handle buffer pressure
func (m *BackpressureManager) HandleBackpressure(event *models.Event, buffer BufferInfo) StrategyResult {
	if !m.config.Enabled || m.strategy == nil {
		return StrategyResult{
			Action:  ActionAccept,
			Event:   event,
			Message: "backpressure disabled",
		}
	}

	return m.strategy.Apply(m.ctx, event, buffer)
}

// AllowRequest checks rate limiting for a client
func (m *BackpressureManager) AllowRequest(clientID string) bool {
	if !m.config.Enabled {
		return true
	}

	// Check global rate limiter
	if m.rateLimiter != nil && !m.rateLimiter.Allow() {
		return false
	}

	// Check per-client rate limiter
	if m.clientRateLimiter != nil && !m.clientRateLimiter.Allow(clientID) {
		return false
	}

	return true
}

// GetCircuitBreaker gets or creates a circuit breaker by name
func (m *BackpressureManager) GetCircuitBreaker(name string) *CircuitBreaker {
	m.mu.RLock()
	cb, ok := m.circuitBreakers[name]
	m.mu.RUnlock()

	if ok {
		return cb
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	// Double-check
	if cb, ok := m.circuitBreakers[name]; ok {
		return cb
	}

	cb = NewCircuitBreaker(CircuitBreakerConfig{
		Name:                name,
		FailureThreshold:    m.config.CircuitBreaker.FailureThreshold,
		SuccessThreshold:    m.config.CircuitBreaker.SuccessThreshold,
		Timeout:             m.config.CircuitBreaker.Timeout,
		HalfOpenMaxRequests: m.config.CircuitBreaker.HalfOpenMaxRequests,
		OnStateChange: func(cbName string, from, to CircuitState) {
			log.Info().
				Str("circuit_breaker", cbName).
				Str("from", from.String()).
				Str("to", to.String()).
				Msg("Circuit breaker state changed")
		},
	})
	m.circuitBreakers[name] = cb
	return cb
}

// RegisterPressureSource registers a source with the monitor
func (m *BackpressureManager) RegisterPressureSource(source PressureSource) {
	if m.monitor != nil {
		m.monitor.RegisterSource(source)
	}
}

// GetCurrentPressure returns the current system pressure
func (m *BackpressureManager) GetCurrentPressure() SystemPressure {
	if m.monitor == nil {
		return SystemPressure{
			Components: make(map[string]PressureStatus),
			Timestamp:  time.Now(),
		}
	}
	return m.monitor.GetCurrentPressure()
}

// GetStrategy returns the active strategy
func (m *BackpressureManager) GetStrategy() Strategy {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.strategy
}

// SetStrategy changes the active backpressure strategy
func (m *BackpressureManager) SetStrategy(name string) error {
	strategy, err := m.createStrategy(name)
	if err != nil {
		return err
	}

	m.mu.Lock()
	m.strategy = strategy
	m.mu.Unlock()

	log.Info().Str("strategy", name).Msg("Backpressure strategy changed")
	return nil
}

// IsHealthy returns the system health status
func (m *BackpressureManager) IsHealthy() bool {
	if !m.config.Enabled {
		return true
	}
	if m.monitor == nil {
		return true
	}
	return m.monitor.IsHealthy()
}

// GetStats returns comprehensive backpressure statistics
func (m *BackpressureManager) GetStats() BackpressureStats {
	stats := BackpressureStats{
		Enabled: m.config.Enabled,
		Running: m.running.Load(),
	}

	if !m.config.Enabled {
		return stats
	}

	m.mu.RLock()
	if m.strategy != nil {
		stats.ActiveStrategy = m.strategy.Name()
		stats.StrategyStats = m.strategy.GetStats()
	}

	cbStats := make(map[string]CircuitBreakerStats, len(m.circuitBreakers))
	for name, cb := range m.circuitBreakers {
		cbStats[name] = cb.GetStats()
	}
	stats.CircuitBreakers = cbStats
	m.mu.RUnlock()

	if m.monitor != nil {
		stats.CurrentPressure = m.monitor.GetCurrentPressure()
	}

	if m.rateLimiter != nil {
		stats.RateLimiter = m.rateLimiter.GetStats()
	}

	if m.loadShedder != nil {
		stats.LoadShedder = m.loadShedder.GetStats()
	}

	return stats
}

// ============================================================================
// Private Methods
// ============================================================================

func (m *BackpressureManager) onPressureChange(pressure SystemPressure) {
	log.Info().
		Str("level", pressure.OverallLevel.String()).
		Int("components", len(pressure.Components)).
		Msg("Backpressure: system pressure changed")
}

func (m *BackpressureManager) onAlert(status PressureStatus) {
	log.Warn().
		Str("source", status.Source).
		Str("level", status.Level.String()).
		Float64("utilization", status.Utilization).
		Msg("Backpressure ALERT: component under pressure")
}

func (m *BackpressureManager) createStrategy(name string) (Strategy, error) {
	switch name {
	case "block":
		timeout := m.config.BlockTimeout
		if timeout <= 0 {
			timeout = 5 * time.Second
		}
		return NewBlockStrategy(timeout), nil
	case "drop_oldest":
		return NewDropOldestStrategy(), nil
	case "drop_newest":
		return NewDropNewestStrategy(), nil
	case "reject":
		return NewRejectStrategy(), nil
	case "adaptive":
		return NewAdaptiveStrategy(m.config.BlockTimeout), nil
	default:
		return nil, ErrInvalidStrategy
	}
}
