// internal/delivery/broadcaster.go
package delivery

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"streaming-platform-go/internal/config"
	"streaming-platform-go/internal/metrics"
	"streaming-platform-go/internal/models"

	"github.com/rs/zerolog/log"
)

// ============================================================================
// Phase 5: Broadcaster (Fan-Out Event Delivery)
// ============================================================================

// Broadcaster consumes events from Phase 4 output channels and fan-outs
// to subscribed consumers
type Broadcaster struct {
	manager       *ConsumerManager
	subscriptions *SubscriptionManager
	inputChans    map[string]<-chan *models.Event
	config        *config.BroadcasterConfig
	ctx           context.Context
	cancel        context.CancelFunc
	wg            sync.WaitGroup
	mu            sync.RWMutex
	running       atomic.Bool
	stats         BroadcasterStats
}

// BroadcasterStats holds broadcaster statistics
type BroadcasterStats struct {
	EventsBroadcast int64                            `json:"events_broadcast"`
	EventsDelivered int64                            `json:"events_delivered"`
	EventsDropped   int64                            `json:"events_dropped"`
	EventsFailed    int64                            `json:"events_failed"`
	ActiveStreams   int                              `json:"active_streams"`
	StreamStats     map[string]*StreamBroadcastStats `json:"stream_stats"`
}

// StreamBroadcastStats holds per-stream broadcast statistics
type StreamBroadcastStats struct {
	StreamID         string `json:"stream_id"`
	EventsBroadcast  int64  `json:"events_broadcast"`
	ConsumersReached int64  `json:"consumers_reached"`
	DeliveriesFailed int64  `json:"deliveries_failed"`
}

// NewBroadcaster creates a new broadcaster
func NewBroadcaster(manager *ConsumerManager, subs *SubscriptionManager, cfg *config.BroadcasterConfig) *Broadcaster {
	ctx, cancel := context.WithCancel(context.Background())

	return &Broadcaster{
		manager:       manager,
		subscriptions: subs,
		inputChans:    make(map[string]<-chan *models.Event),
		config:        cfg,
		ctx:           ctx,
		cancel:        cancel,
		stats: BroadcasterStats{
			StreamStats: make(map[string]*StreamBroadcastStats),
		},
	}
}

// AddStream adds a stream's output channel for broadcasting
func (b *Broadcaster) AddStream(streamID string, inputChan <-chan *models.Event) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.inputChans[streamID] = inputChan
	b.stats.StreamStats[streamID] = &StreamBroadcastStats{
		StreamID: streamID,
	}

	// If already running, start goroutine for this stream
	if b.running.Load() {
		b.wg.Add(1)
		go b.broadcastStream(streamID, inputChan)
	}

	log.Info().
		Str("stream_id", streamID).
		Msg("Stream added to broadcaster")
}

// RemoveStream stops broadcasting a stream
func (b *Broadcaster) RemoveStream(streamID string) {
	b.mu.Lock()
	defer b.mu.Unlock()

	delete(b.inputChans, streamID)

	log.Info().
		Str("stream_id", streamID).
		Msg("Stream removed from broadcaster")
}

// Start starts all broadcast goroutines
func (b *Broadcaster) Start() error {
	if b.running.Load() {
		return models.ErrBroadcasterAlreadyRunning
	}

	b.running.Store(true)

	b.mu.RLock()
	for streamID, inputChan := range b.inputChans {
		b.wg.Add(1)
		go b.broadcastStream(streamID, inputChan)
	}
	b.mu.RUnlock()

	// Start stats logging goroutine
	go b.logStats()

	log.Info().
		Int("streams", len(b.inputChans)).
		Msg("Broadcaster started")

	return nil
}

// Stop gracefully stops the broadcaster
func (b *Broadcaster) Stop(ctx context.Context) error {
	if !b.running.CompareAndSwap(true, false) {
		return nil
	}

	b.cancel()
	b.wg.Wait()

	log.Info().Msg("Broadcaster stopped")
	return nil
}

// Shutdown implements the component interface
func (b *Broadcaster) Shutdown(ctx context.Context) error {
	return b.Stop(ctx)
}

// Name returns the component name
func (b *Broadcaster) Name() string {
	return "Broadcaster"
}

// IsRunning checks if the broadcaster is running
func (b *Broadcaster) IsRunning() bool {
	return b.running.Load()
}

// GetStats returns broadcaster statistics
func (b *Broadcaster) GetStats() BroadcasterStats {
	b.mu.RLock()
	defer b.mu.RUnlock()

	streamStats := make(map[string]*StreamBroadcastStats)
	for k, v := range b.stats.StreamStats {
		streamStats[k] = &StreamBroadcastStats{
			StreamID:         v.StreamID,
			EventsBroadcast:  atomic.LoadInt64(&v.EventsBroadcast),
			ConsumersReached: atomic.LoadInt64(&v.ConsumersReached),
			DeliveriesFailed: atomic.LoadInt64(&v.DeliveriesFailed),
		}
	}

	return BroadcasterStats{
		EventsBroadcast: atomic.LoadInt64(&b.stats.EventsBroadcast),
		EventsDelivered: atomic.LoadInt64(&b.stats.EventsDelivered),
		EventsDropped:   atomic.LoadInt64(&b.stats.EventsDropped),
		EventsFailed:    atomic.LoadInt64(&b.stats.EventsFailed),
		ActiveStreams:   len(b.inputChans),
		StreamStats:     streamStats,
	}
}

// ============================================================================
// Private Methods
// ============================================================================

// broadcastStream is a per-stream goroutine that reads events and fan-outs
func (b *Broadcaster) broadcastStream(streamID string, inputChan <-chan *models.Event) {
	defer b.wg.Done()

	log.Debug().
		Str("stream_id", streamID).
		Msg("Broadcast goroutine started for stream")

	for {
		select {
		case <-b.ctx.Done():
			log.Debug().
				Str("stream_id", streamID).
				Msg("Broadcast goroutine stopped for stream")
			return

		case event, ok := <-inputChan:
			if !ok {
				log.Info().
					Str("stream_id", streamID).
					Msg("Input channel closed for stream")
				return
			}

			b.broadcastEvent(streamID, event)
		}
	}
}

// broadcastEvent broadcasts a single event to all subscribed consumers
func (b *Broadcaster) broadcastEvent(streamID string, event *models.Event) {
	atomic.AddInt64(&b.stats.EventsBroadcast, 1)

	b.mu.RLock()
	streamStat := b.stats.StreamStats[streamID]
	b.mu.RUnlock()

	if streamStat != nil {
		atomic.AddInt64(&streamStat.EventsBroadcast, 1)
	}

	// Get all consumers subscribed to this stream (includes wildcard + pattern)
	consumerIDs := b.subscriptions.GetConsumersForStream(streamID)
	if len(consumerIDs) == 0 {
		return
	}

	// Prepare the message once
	msg := NewEventMessage(event)
	data, err := Serialize(msg)
	if err != nil {
		log.Error().Err(err).Msg("Failed to serialize event for broadcast")
		atomic.AddInt64(&b.stats.EventsFailed, 1)
		return
	}

	// Deliver to each consumer
	for _, consumerID := range consumerIDs {
		consumer, err := b.manager.Get(consumerID)
		if err != nil {
			continue // Consumer disconnected
		}

		if err := b.deliverToConsumer(consumer, data); err != nil {
			atomic.AddInt64(&b.stats.EventsFailed, 1)
			if streamStat != nil {
				atomic.AddInt64(&streamStat.DeliveriesFailed, 1)
			}
		} else {
			atomic.AddInt64(&b.stats.EventsDelivered, 1)
			if streamStat != nil {
				atomic.AddInt64(&streamStat.ConsumersReached, 1)
			}
		}
	}
}

// deliverToConsumer delivers serialized event data to a single consumer
func (b *Broadcaster) deliverToConsumer(consumer *Consumer, data []byte) error {
	if consumer.IsClosed() {
		return models.ErrConsumerClosed
	}

	// Non-blocking send
	err := consumer.Send(data)
	if err == nil {
		return nil
	}

	// Buffer full handling
	if err == models.ErrConsumerBufferFull {
		if b.config.DropOnFull {
			atomic.AddInt64(&b.stats.EventsDropped, 1)
			return err
		}

		// Retry with timeout
		timeout := time.Duration(b.config.DeliveryTimeout) * time.Second
		retryDelay := time.Duration(b.config.RetryDelay) * time.Second

		for attempt := 0; attempt < b.config.MaxRetries; attempt++ {
			select {
			case <-b.ctx.Done():
				return models.ErrDeliveryTimeout
			case <-time.After(retryDelay):
				if err := consumer.Send(data); err == nil {
					return nil
				}
			case <-time.After(timeout):
				atomic.AddInt64(&b.stats.EventsDropped, 1)
				return models.ErrDeliveryTimeout
			}
		}

		atomic.AddInt64(&b.stats.EventsDropped, 1)
		return models.ErrDeliveryFailed
	}

	return err
}

// logStats periodically logs broadcaster statistics
func (b *Broadcaster) logStats() {
	interval := time.Duration(b.config.StatsInterval) * time.Second
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-b.ctx.Done():
			return
		case <-ticker.C:
			if !b.running.Load() {
				return
			}
			stats := b.GetStats()
			log.Info().
				Int64("events_broadcast", stats.EventsBroadcast).
				Int64("events_delivered", stats.EventsDelivered).
				Int64("events_dropped", stats.EventsDropped).
				Int64("events_failed", stats.EventsFailed).
				Int("active_streams", stats.ActiveStreams).
				Msg("Broadcaster statistics")
		}
	}
}

// ============================================================================
// MetricSource Implementation (Phase 6)
// ============================================================================

// CollectMetrics implements metrics.MetricSource
func (b *Broadcaster) CollectMetrics(registry *metrics.Registry) {
	stats := b.GetStats()

	registry.RegisterGauge("broadcaster_events_broadcast", "Total events broadcast", nil).
		Set(float64(stats.EventsBroadcast))
	registry.RegisterGauge("broadcaster_events_delivered", "Total events delivered to consumers", nil).
		Set(float64(stats.EventsDelivered))
	registry.RegisterGauge("broadcaster_events_dropped", "Events dropped during delivery", nil).
		Set(float64(stats.EventsDropped))
	registry.RegisterGauge("broadcaster_events_failed", "Events that failed delivery", nil).
		Set(float64(stats.EventsFailed))
	registry.RegisterGauge("broadcaster_active_streams", "Number of active broadcast streams", nil).
		Set(float64(stats.ActiveStreams))
}

// ComponentName implements metrics.MetricSource
func (b *Broadcaster) ComponentName() string {
	return "Broadcaster"
}
