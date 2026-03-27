// internal/delivery/manager.go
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
// Phase 5: Consumer Manager (Central Registry)
// ============================================================================

// ConsumerManager manages all connected consumers
type ConsumerManager struct {
	consumers     map[string]*Consumer
	subscriptions *SubscriptionManager
	config        *config.ConsumerManagerConfig
	mu            sync.RWMutex
	ctx           context.Context
	cancel        context.CancelFunc
	running       atomic.Bool
	stats         ManagerStats
}

// ManagerStats holds manager-level statistics
type ManagerStats struct {
	ActiveConsumers     int   `json:"active_consumers"`
	TotalConnections    int64 `json:"total_connections"`
	TotalDisconnections int64 `json:"total_disconnections"`
	StaleDisconnections int64 `json:"stale_disconnections"`
	RejectedConnections int64 `json:"rejected_connections"`
}

// NewConsumerManager creates a new consumer manager
func NewConsumerManager(cfg *config.ConsumerManagerConfig, subs *SubscriptionManager) *ConsumerManager {
	ctx, cancel := context.WithCancel(context.Background())

	return &ConsumerManager{
		consumers:     make(map[string]*Consumer),
		subscriptions: subs,
		config:        cfg,
		ctx:           ctx,
		cancel:        cancel,
	}
}

// Start starts the consumer manager and cleanup routine
func (cm *ConsumerManager) Start() error {
	if cm.running.Load() {
		return nil
	}

	cm.running.Store(true)

	// Start stale consumer cleanup routine
	go cm.cleanupStaleConsumers()

	log.Info().
		Int("max_consumers", cm.config.MaxConsumers).
		Msg("ConsumerManager started")

	return nil
}

// Stop gracefully stops the consumer manager
func (cm *ConsumerManager) Stop(ctx context.Context) error {
	if !cm.running.CompareAndSwap(true, false) {
		return nil
	}

	cm.cancel()
	cm.disconnectAll()

	log.Info().Msg("ConsumerManager stopped")
	return nil
}

// Shutdown implements the component interface
func (cm *ConsumerManager) Shutdown(ctx context.Context) error {
	return cm.Stop(ctx)
}

// Name returns the component name
func (cm *ConsumerManager) Name() string {
	return "ConsumerManager"
}

// Register adds a consumer to the registry
func (cm *ConsumerManager) Register(consumer *Consumer) error {
	if !cm.running.Load() {
		return models.ErrShuttingDown
	}

	cm.mu.Lock()
	defer cm.mu.Unlock()

	// Check max consumers limit
	if len(cm.consumers) >= cm.config.MaxConsumers {
		atomic.AddInt64(&cm.stats.RejectedConnections, 1)
		return models.ErrMaxConsumersReached
	}

	// Check for duplicate
	if _, exists := cm.consumers[consumer.ID]; exists {
		return models.ErrConsumerAlreadyExists
	}

	cm.consumers[consumer.ID] = consumer
	atomic.AddInt64(&cm.stats.TotalConnections, 1)

	log.Info().
		Str("consumer_id", consumer.ID).
		Int("active_consumers", len(cm.consumers)).
		Msg("Consumer registered")

	return nil
}

// Unregister removes a consumer from the registry
func (cm *ConsumerManager) Unregister(consumerID string) error {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	if _, exists := cm.consumers[consumerID]; !exists {
		return models.ErrConsumerNotFound
	}

	delete(cm.consumers, consumerID)
	cm.subscriptions.UnsubscribeAll(consumerID)
	atomic.AddInt64(&cm.stats.TotalDisconnections, 1)

	log.Info().
		Str("consumer_id", consumerID).
		Int("active_consumers", len(cm.consumers)).
		Msg("Consumer unregistered")

	return nil
}

// Get returns a consumer by ID
func (cm *ConsumerManager) Get(consumerID string) (*Consumer, error) {
	cm.mu.RLock()
	defer cm.mu.RUnlock()

	consumer, exists := cm.consumers[consumerID]
	if !exists {
		return nil, models.ErrConsumerNotFound
	}
	return consumer, nil
}

// GetAll returns all connected consumers
func (cm *ConsumerManager) GetAll() []*Consumer {
	cm.mu.RLock()
	defer cm.mu.RUnlock()

	consumers := make([]*Consumer, 0, len(cm.consumers))
	for _, c := range cm.consumers {
		consumers = append(consumers, c)
	}
	return consumers
}

// GetByStream returns all consumers subscribed to a stream
func (cm *ConsumerManager) GetByStream(streamID string) []*Consumer {
	consumerIDs := cm.subscriptions.GetConsumersForStream(streamID)

	cm.mu.RLock()
	defer cm.mu.RUnlock()

	consumers := make([]*Consumer, 0, len(consumerIDs))
	for _, id := range consumerIDs {
		if c, exists := cm.consumers[id]; exists {
			consumers = append(consumers, c)
		}
	}
	return consumers
}

// Count returns the number of active consumers
func (cm *ConsumerManager) Count() int {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	return len(cm.consumers)
}

// IsRunning checks if the manager is running
func (cm *ConsumerManager) IsRunning() bool {
	return cm.running.Load()
}

// GetSubscriptionManager returns the subscription manager
func (cm *ConsumerManager) GetSubscriptionManager() *SubscriptionManager {
	return cm.subscriptions
}

// GetStats returns manager statistics
func (cm *ConsumerManager) GetStats() ManagerStats {
	cm.mu.RLock()
	activeCount := len(cm.consumers)
	cm.mu.RUnlock()

	return ManagerStats{
		ActiveConsumers:     activeCount,
		TotalConnections:    atomic.LoadInt64(&cm.stats.TotalConnections),
		TotalDisconnections: atomic.LoadInt64(&cm.stats.TotalDisconnections),
		StaleDisconnections: atomic.LoadInt64(&cm.stats.StaleDisconnections),
		RejectedConnections: atomic.LoadInt64(&cm.stats.RejectedConnections),
	}
}

// ============================================================================
// Private Methods
// ============================================================================

// cleanupStaleConsumers periodically checks for and removes stale consumers
func (cm *ConsumerManager) cleanupStaleConsumers() {
	interval := time.Duration(cm.config.CleanupInterval) * time.Second
	staleTimeout := time.Duration(cm.config.StaleTimeout) * time.Second
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-cm.ctx.Done():
			return
		case <-ticker.C:
			cm.mu.RLock()
			var staleIDs []string
			for id, consumer := range cm.consumers {
				if consumer.IsStale(staleTimeout) {
					staleIDs = append(staleIDs, id)
				}
			}
			cm.mu.RUnlock()

			for _, id := range staleIDs {
				log.Warn().
					Str("consumer_id", id).
					Msg("Disconnecting stale consumer")

				cm.mu.RLock()
				consumer, exists := cm.consumers[id]
				cm.mu.RUnlock()

				if exists {
					consumer.Stop()
					cm.Unregister(id)
					atomic.AddInt64(&cm.stats.StaleDisconnections, 1)
				}
			}
		}
	}
}

// disconnectAll disconnects all consumers (used during shutdown)
func (cm *ConsumerManager) disconnectAll() {
	cm.mu.Lock()
	consumers := make([]*Consumer, 0, len(cm.consumers))
	for _, c := range cm.consumers {
		consumers = append(consumers, c)
	}
	cm.mu.Unlock()

	for _, c := range consumers {
		c.Stop()
		cm.Unregister(c.ID)
	}
}

// onConsumerDisconnect handles cleanup when a consumer disconnects
func (cm *ConsumerManager) onConsumerDisconnect(consumerID string) {
	cm.Unregister(consumerID)
}

// ============================================================================
// MetricSource Implementation (Phase 6)
// ============================================================================

// CollectMetrics implements metrics.MetricSource
func (cm *ConsumerManager) CollectMetrics(registry *metrics.Registry) {
	stats := cm.GetStats()

	registry.RegisterGauge("delivery_active_consumers", "Active consumer connections", nil).
		Set(float64(stats.ActiveConsumers))
	registry.RegisterGauge("delivery_total_connections", "Total connections since start", nil).
		Set(float64(stats.TotalConnections))
	registry.RegisterGauge("delivery_total_disconnections", "Total disconnections since start", nil).
		Set(float64(stats.TotalDisconnections))
	registry.RegisterGauge("delivery_stale_disconnections", "Stale consumer disconnections", nil).
		Set(float64(stats.StaleDisconnections))
	registry.RegisterGauge("delivery_rejected_connections", "Rejected connections", nil).
		Set(float64(stats.RejectedConnections))

	// Subscription count
	registry.RegisterGauge("delivery_active_subscriptions", "Active subscriptions", nil).
		Set(float64(cm.subscriptions.GetSubscriptionCount()))
}

// ComponentName implements metrics.MetricSource
func (cm *ConsumerManager) ComponentName() string {
	return "ConsumerManager"
}
