// internal/analytics/engine.go
package analytics

import (
	"context"
	"streaming-platform-go/internal/metrics"
	"streaming-platform-go/internal/models"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog/log"
)

// EngineConfig configures the analytics engine.
type EngineConfig struct {
	Enabled            bool          `yaml:"enabled"`
	StoreConfig        StoreConfig   `yaml:"store"`
	ExpirationInterval time.Duration `yaml:"expiration_interval"`
	Rules              []Rule        `yaml:"-"`
}

// EngineStats holds engine runtime statistics.
type EngineStats struct {
	Running         bool       `json:"running"`
	Enabled         bool       `json:"enabled"`
	InputChannels   int        `json:"input_channels"`
	EventsReceived  int64      `json:"events_received"`
	EventsProcessed int64      `json:"events_processed"`
	StoreStats      StoreStats `json:"store_stats"`
}

// Engine is the central analytics engine.
type Engine struct {
	store      *Store
	config     *EngineConfig
	inputChans map[string]<-chan *models.Event
	ctx        context.Context
	cancel     context.CancelFunc
	wg         sync.WaitGroup
	running    atomic.Bool
	mu         sync.RWMutex

	eventsReceived  int64
	eventsProcessed int64
}

// NewEngine creates a new analytics engine.
func NewEngine(config *EngineConfig) *Engine {
	if config.ExpirationInterval <= 0 {
		config.ExpirationInterval = 10 * time.Second
	}

	store := NewStore(&config.StoreConfig)

	return &Engine{
		store:      store,
		config:     config,
		inputChans: make(map[string]<-chan *models.Event),
	}
}

// Start starts the analytics engine.
func (e *Engine) Start() error {
	if !e.config.Enabled {
		log.Info().Msg("Analytics engine is disabled")
		return nil
	}

	if e.running.Load() {
		return nil
	}

	e.ctx, e.cancel = context.WithCancel(context.Background())
	e.running.Store(true)

	// Add pre-configured rules
	for i := range e.config.Rules {
		if err := e.store.AddRule(&e.config.Rules[i]); err != nil {
			log.Warn().Err(err).Str("rule", e.config.Rules[i].Name).Msg("Failed to add pre-configured rule")
		}
	}

	// Start consuming from all registered input channels
	e.mu.RLock()
	for streamID, ch := range e.inputChans {
		e.wg.Add(1)
		go e.consumeStream(streamID, ch)
	}
	e.mu.RUnlock()

	// Start expiration loop
	e.wg.Add(1)
	go e.expirationLoop()

	log.Info().
		Int("rules", len(e.config.Rules)).
		Int("input_channels", len(e.inputChans)).
		Msg("Analytics engine started")

	return nil
}

// Stop gracefully stops the engine.
func (e *Engine) Stop(ctx context.Context) error {
	if !e.running.Load() {
		return nil
	}

	e.running.Store(false)
	if e.cancel != nil {
		e.cancel()
	}

	done := make(chan struct{})
	go func() {
		e.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		log.Info().Msg("Analytics engine stopped")
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Shutdown implements component Shutdown interface.
func (e *Engine) Shutdown(ctx context.Context) error {
	return e.Stop(ctx)
}

// Name returns the engine name.
func (e *Engine) Name() string {
	return "AnalyticsEngine"
}

// AddInputChannel adds an event source channel for a stream.
func (e *Engine) AddInputChannel(streamID string, ch <-chan *models.Event) {
	e.mu.Lock()
	e.inputChans[streamID] = ch
	e.mu.Unlock()

	if e.running.Load() {
		e.wg.Add(1)
		go e.consumeStream(streamID, ch)
	}
}

// RemoveInputChannel removes an event source channel.
func (e *Engine) RemoveInputChannel(streamID string) {
	e.mu.Lock()
	delete(e.inputChans, streamID)
	e.mu.Unlock()
}

// AddRule adds an analytics rule to the engine.
func (e *Engine) AddRule(rule *Rule) error {
	return e.store.AddRule(rule)
}

// RemoveRule removes an analytics rule.
func (e *Engine) RemoveRule(name string) error {
	return e.store.RemoveRule(name)
}

// GetStore returns the analytics store.
func (e *Engine) GetStore() *Store {
	return e.store
}

// IsRunning returns whether the engine is running.
func (e *Engine) IsRunning() bool {
	return e.running.Load()
}

// GetStats returns engine statistics.
func (e *Engine) GetStats() EngineStats {
	e.mu.RLock()
	inputCount := len(e.inputChans)
	e.mu.RUnlock()

	return EngineStats{
		Running:         e.running.Load(),
		Enabled:         e.config.Enabled,
		InputChannels:   inputCount,
		EventsReceived:  atomic.LoadInt64(&e.eventsReceived),
		EventsProcessed: atomic.LoadInt64(&e.eventsProcessed),
		StoreStats:      e.store.GetStats(),
	}
}

// CollectMetrics implements the MetricSource interface.
func (e *Engine) CollectMetrics(registry *metrics.Registry) {
	stats := e.GetStats()
	registry.RegisterGauge("analytics_running", "Analytics engine running state", nil).
		Set(boolToFloat(stats.Running))
	registry.RegisterGauge("analytics_events_received", "Total events received by analytics", nil).
		Set(float64(stats.EventsReceived))
	registry.RegisterGauge("analytics_events_processed", "Total events processed by analytics", nil).
		Set(float64(stats.EventsProcessed))
	registry.RegisterGauge("analytics_rules", "Number of active analytics rules", nil).
		Set(float64(stats.StoreStats.RuleCount))
	registry.RegisterGauge("analytics_windows", "Number of active analytics windows", nil).
		Set(float64(stats.StoreStats.WindowCount))
	registry.RegisterGauge("analytics_groups", "Number of active analytics groups", nil).
		Set(float64(stats.StoreStats.GroupsActive))
}

// ComponentName returns the component name for metrics.
func (e *Engine) ComponentName() string {
	return "analytics"
}

func (e *Engine) consumeStream(streamID string, ch <-chan *models.Event) {
	defer e.wg.Done()

	log.Debug().Str("stream", streamID).Msg("Analytics engine consuming stream")

	for {
		select {
		case <-e.ctx.Done():
			return
		case event, ok := <-ch:
			if !ok {
				log.Debug().Str("stream", streamID).Msg("Analytics input channel closed")
				return
			}
			atomic.AddInt64(&e.eventsReceived, 1)
			e.store.ProcessEvent(event)
			atomic.AddInt64(&e.eventsProcessed, 1)
		}
	}
}

func (e *Engine) expirationLoop() {
	defer e.wg.Done()

	ticker := time.NewTicker(e.config.ExpirationInterval)
	defer ticker.Stop()

	for {
		select {
		case <-e.ctx.Done():
			return
		case <-ticker.C:
			e.store.ExpireOldData(time.Now())
		}
	}
}

func boolToFloat(b bool) float64 {
	if b {
		return 1.0
	}
	return 0.0
}
