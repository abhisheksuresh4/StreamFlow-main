// internal/backpressure/monitor.go
package backpressure

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog/log"
)

// ============================================================================
// Errors
// ============================================================================

var (
	ErrMonitorNotRunning       = errors.New("monitor is not running")
	ErrSourceAlreadyRegistered = errors.New("source already registered")
	ErrSourceNotFound          = errors.New("source not found")
)

// ============================================================================
// Pressure Source Interface
// ============================================================================

// PressureSource is implemented by components that report their pressure status
type PressureSource interface {
	GetPressure() PressureStatus
	SourceName() string
}

// ============================================================================
// Monitor Config
// ============================================================================

// MonitorConfig holds configuration for the pressure monitor
type MonitorConfig struct {
	CheckInterval   time.Duration
	Thresholds      PressureThresholds
	AlertOnHigh     bool
	AlertOnCritical bool
	AlertCooldown   time.Duration
}

// ============================================================================
// Monitor Stats
// ============================================================================

// MonitorStats holds statistics for the monitor
type MonitorStats struct {
	ChecksPerformed int64
	AlertsFired     int64
	SourceCount     int
	LastCheckTime   time.Time
	Running         bool
}

// ============================================================================
// Monitor
// ============================================================================

// Monitor continuously monitors all buffer levels and system pressure
type Monitor struct {
	name             string
	sources          []PressureSource
	thresholds       PressureThresholds
	config           *MonitorConfig
	currentPressure  SystemPressure
	lastAlertTime    time.Time
	onPressureChange func(SystemPressure)
	onAlert          func(PressureStatus)
	ctx              context.Context
	cancel           context.CancelFunc
	wg               sync.WaitGroup
	running          atomic.Bool
	mu               sync.RWMutex

	// Stats
	checksPerformed atomic.Int64
	alertsFired     atomic.Int64
}

// NewMonitor creates a new pressure monitor
func NewMonitor(config *MonitorConfig) *Monitor {
	if config.CheckInterval <= 0 {
		config.CheckInterval = 1 * time.Second
	}
	if config.AlertCooldown <= 0 {
		config.AlertCooldown = 30 * time.Second
	}
	if config.Thresholds == (PressureThresholds{}) {
		config.Thresholds = DefaultPressureThresholds()
	}

	ctx, cancel := context.WithCancel(context.Background())

	return &Monitor{
		name:       "BackpressureMonitor",
		sources:    make([]PressureSource, 0),
		thresholds: config.Thresholds,
		config:     config,
		currentPressure: SystemPressure{
			Components: make(map[string]PressureStatus),
		},
		ctx:    ctx,
		cancel: cancel,
	}
}

// Start begins the monitoring loop
func (m *Monitor) Start() error {
	if m.running.Load() {
		return nil
	}

	m.running.Store(true)
	m.wg.Add(1)
	go m.monitorLoop()

	log.Info().
		Dur("check_interval", m.config.CheckInterval).
		Int("sources", len(m.sources)).
		Msg("Backpressure monitor started")

	return nil
}

// Stop stops the monitoring loop
func (m *Monitor) Stop(ctx context.Context) error {
	if !m.running.CompareAndSwap(true, false) {
		return nil
	}

	m.cancel()

	done := make(chan struct{})
	go func() {
		m.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		log.Info().Msg("Backpressure monitor stopped")
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Shutdown implements the component interface
func (m *Monitor) Shutdown(ctx context.Context) error {
	return m.Stop(ctx)
}

// Name returns the component name
func (m *Monitor) Name() string {
	return m.name
}

// RegisterSource adds a pressure source to monitor
func (m *Monitor) RegisterSource(source PressureSource) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sources = append(m.sources, source)

	log.Debug().
		Str("source", source.SourceName()).
		Msg("Registered pressure source")
}

// UnregisterSource removes a pressure source
func (m *Monitor) UnregisterSource(name string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	for i, s := range m.sources {
		if s.SourceName() == name {
			m.sources = append(m.sources[:i], m.sources[i+1:]...)
			return
		}
	}
}

// OnPressureChange sets the callback for pressure level changes
func (m *Monitor) OnPressureChange(fn func(SystemPressure)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onPressureChange = fn
}

// OnAlert sets the callback for alerts
func (m *Monitor) OnAlert(fn func(PressureStatus)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onAlert = fn
}

// GetCurrentPressure returns the latest pressure reading
func (m *Monitor) GetCurrentPressure() SystemPressure {
	m.mu.RLock()
	defer m.mu.RUnlock()

	// Deep copy components
	components := make(map[string]PressureStatus, len(m.currentPressure.Components))
	for k, v := range m.currentPressure.Components {
		components[k] = v
	}

	strategies := make([]string, len(m.currentPressure.ActiveStrategies))
	copy(strategies, m.currentPressure.ActiveStrategies)

	return SystemPressure{
		OverallLevel:     m.currentPressure.OverallLevel,
		Components:       components,
		Timestamp:        m.currentPressure.Timestamp,
		ActiveStrategies: strategies,
		EventsDropped:    m.currentPressure.EventsDropped,
		EventsRejected:   m.currentPressure.EventsRejected,
	}
}

// IsHealthy returns true if the system is healthy
func (m *Monitor) IsHealthy() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.currentPressure.IsHealthy()
}

// GetStats returns monitor statistics
func (m *Monitor) GetStats() MonitorStats {
	m.mu.RLock()
	sourceCount := len(m.sources)
	m.mu.RUnlock()

	return MonitorStats{
		ChecksPerformed: m.checksPerformed.Load(),
		AlertsFired:     m.alertsFired.Load(),
		SourceCount:     sourceCount,
		Running:         m.running.Load(),
	}
}

// ============================================================================
// Private Methods
// ============================================================================

func (m *Monitor) monitorLoop() {
	defer m.wg.Done()

	ticker := time.NewTicker(m.config.CheckInterval)
	defer ticker.Stop()

	// Initial check
	m.performCheck()

	for {
		select {
		case <-m.ctx.Done():
			return
		case <-ticker.C:
			m.performCheck()
		}
	}
}

func (m *Monitor) performCheck() {
	m.checksPerformed.Add(1)

	pressure := m.collectPressure()

	m.mu.Lock()
	previousLevel := m.currentPressure.OverallLevel
	m.currentPressure = pressure
	m.mu.Unlock()

	// Check for level change
	if pressure.OverallLevel != previousLevel {
		log.Info().
			Str("from", previousLevel.String()).
			Str("to", pressure.OverallLevel.String()).
			Msg("System pressure level changed")

		m.mu.RLock()
		callback := m.onPressureChange
		m.mu.RUnlock()

		if callback != nil {
			callback(pressure)
		}
	}

	// Check alerts
	m.checkAlerts(pressure)
}

func (m *Monitor) collectPressure() SystemPressure {
	m.mu.RLock()
	sources := make([]PressureSource, len(m.sources))
	copy(sources, m.sources)
	thresholds := m.thresholds
	m.mu.RUnlock()

	components := make(map[string]PressureStatus, len(sources))
	var overallLevel PressureLevel

	for _, source := range sources {
		status := source.GetPressure()
		status.Level = DeterminePressureLevel(status.Utilization, thresholds)
		components[source.SourceName()] = status

		if status.Level.IsAbove(overallLevel) {
			overallLevel = status.Level
		}
	}

	return SystemPressure{
		OverallLevel: overallLevel,
		Components:   components,
		Timestamp:    time.Now(),
	}
}

func (m *Monitor) checkAlerts(pressure SystemPressure) {
	m.mu.RLock()
	alertCallback := m.onAlert
	alertCooldown := m.config.AlertCooldown
	alertOnHigh := m.config.AlertOnHigh
	alertOnCritical := m.config.AlertOnCritical
	lastAlertTime := m.lastAlertTime
	m.mu.RUnlock()

	if alertCallback == nil {
		return
	}

	shouldAlert := false
	if alertOnCritical && pressure.OverallLevel >= PressureCritical {
		shouldAlert = true
	}
	if alertOnHigh && pressure.OverallLevel >= PressureHigh {
		shouldAlert = true
	}

	if !shouldAlert {
		return
	}

	// Check cooldown
	if time.Since(lastAlertTime) < alertCooldown {
		return
	}

	_, worstStatus := pressure.WorstComponent()
	alertCallback(worstStatus)

	m.mu.Lock()
	m.lastAlertTime = time.Now()
	m.mu.Unlock()

	m.alertsFired.Add(1)
}
