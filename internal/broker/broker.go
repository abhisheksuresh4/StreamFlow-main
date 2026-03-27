// internal/broker/broker.go
package broker

import (
	"context"
	"sync"
	"sync/atomic"

	"streaming-platform-go/internal/config"
	"streaming-platform-go/internal/metrics"
	"streaming-platform-go/internal/models"

	"github.com/rs/zerolog/log"
)

// Broker coordinates stream management and event routing
type Broker struct {
	config        *config.BrokerConfig
	streamManager *StreamManager
	router        *Router
	inputChan     <-chan *models.Event

	// State
	running atomic.Bool
	mu      sync.Mutex
}

// NewBroker creates a new broker instance
func NewBroker(cfg *config.BrokerConfig, inputChan <-chan *models.Event) *Broker {
	streamManager := NewStreamManager(cfg)

	return &Broker{
		config:        cfg,
		streamManager: streamManager,
		inputChan:     inputChan,
	}
}

// Start initializes and starts the broker
func (b *Broker) Start() error {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.running.Load() {
		return models.ErrBrokerAlreadyRunning
	}

	// Create default stream if configured
	if b.config.DefaultStreamID != "" && b.config.AutoCreate {
		if _, err := b.streamManager.CreateStream(b.config.DefaultStreamID); err != nil {
			log.Error().Err(err).Str("stream_id", b.config.DefaultStreamID).Msg("Failed to create default stream")
		}
	}

	// Create and start router
	b.router = NewRouter(
		b.streamManager,
		b.inputChan,
		b.config.DefaultStreamID,
		b.config.AutoCreate,
	)

	go b.router.Start()

	b.running.Store(true)

	log.Info().
		Int("buffer_size", b.config.BufferSize).
		Int("max_streams", b.config.MaxStreams).
		Bool("auto_create", b.config.AutoCreate).
		Str("default_stream", b.config.DefaultStreamID).
		Msg("Broker started")

	return nil
}

// Stop gracefully stops the broker
func (b *Broker) Stop(ctx context.Context) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	if !b.running.Load() {
		return nil
	}

	log.Info().Msg("Stopping broker...")

	// Stop router first
	if b.router != nil {
		b.router.Stop()
	}

	// Close all streams
	b.streamManager.CloseAllStreams()

	b.running.Store(false)

	log.Info().
		Int64("total_routed", b.router.GetRoutedCount()).
		Int64("total_dropped", b.router.GetDroppedCount()).
		Msg("Broker stopped")

	return nil
}

// Shutdown implements graceful shutdown with context
func (b *Broker) Shutdown(ctx context.Context) error {
	done := make(chan error, 1)

	go func() {
		done <- b.Stop(ctx)
	}()

	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Name returns the component name for shutdown coordination
func (b *Broker) Name() string {
	return "StreamBroker"
}

// CreateStream creates a new stream
func (b *Broker) CreateStream(streamID string) (*models.Stream, error) {
	return b.streamManager.CreateStream(streamID)
}

// GetStream retrieves a stream by ID
func (b *Broker) GetStream(streamID string) (*models.Stream, error) {
	return b.streamManager.GetStream(streamID)
}

// DeleteStream removes a stream
func (b *Broker) DeleteStream(streamID string) error {
	return b.streamManager.DeleteStream(streamID)
}

// StreamExists checks if a stream exists
func (b *Broker) StreamExists(streamID string) bool {
	return b.streamManager.StreamExists(streamID)
}

// GetStreamCount returns the number of active streams
func (b *Broker) GetStreamCount() int {
	return b.streamManager.GetStreamCount()
}

// GetAllStreams returns all active streams
func (b *Broker) GetAllStreams() []*models.Stream {
	return b.streamManager.GetAllStreams()
}

// IsRunning returns whether the broker is currently running
func (b *Broker) IsRunning() bool {
	return b.running.Load()
}

// GetStats returns comprehensive broker statistics
func (b *Broker) GetStats() map[string]interface{} {
	stats := map[string]interface{}{
		"running":      b.running.Load(),
		"buffer_size":  b.config.BufferSize,
		"max_streams":  b.config.MaxStreams,
		"auto_create":  b.config.AutoCreate,
		"stream_count": b.streamManager.GetStreamCount(),
	}

	if b.router != nil {
		stats["routed_count"] = b.router.GetRoutedCount()
		stats["dropped_count"] = b.router.GetDroppedCount()
	}

	return stats
}

// ============================================================================
// MetricSource Implementation (Phase 6)
// ============================================================================

// CollectMetrics implements metrics.MetricSource
func (b *Broker) CollectMetrics(registry *metrics.Registry) {
	// Routed and dropped event counters
	if b.router != nil {
		registry.RegisterGauge("broker_events_routed", "Total events routed by broker", nil).
			Set(float64(b.router.GetRoutedCount()))
		registry.RegisterGauge("broker_events_dropped", "Total events dropped by broker", nil).
			Set(float64(b.router.GetDroppedCount()))
	}

	// Stream count
	registry.RegisterGauge("broker_active_streams", "Number of active streams", nil).
		Set(float64(b.streamManager.GetStreamCount()))

	// Per-stream metrics
	streams := b.streamManager.GetAllStreams()
	for _, s := range streams {
		stats := s.Stats()
		labels := map[string]string{"stream_id": s.ID}

		registry.RegisterGauge("broker_stream_event_count", "Events in stream", labels).
			Set(float64(stats.EventCount))
		registry.RegisterGauge("broker_stream_buffer_length", "Current buffer length", labels).
			Set(float64(stats.BufferLength))
		registry.RegisterGauge("broker_stream_buffer_utilization", "Buffer utilization ratio", labels).
			Set(stats.BufferUtilization)
	}
}

// ComponentName implements metrics.MetricSource
func (b *Broker) ComponentName() string {
	return "StreamBroker"
}
