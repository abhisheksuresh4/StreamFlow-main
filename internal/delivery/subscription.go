// internal/delivery/subscription.go
package delivery

import (
	"strings"
	"sync"
	"sync/atomic"
)

// ============================================================================
// Phase 5: Subscription Management
// ============================================================================

// SubscriptionManager manages bidirectional mapping between consumers and streams
type SubscriptionManager struct {
	streamToConsumers map[string]map[string]bool // Stream ID → set of consumer IDs
	consumerToStreams map[string]map[string]bool // Consumer ID → set of stream IDs
	mu                sync.RWMutex
	stats             SubscriptionStats
}

// SubscriptionStats tracks subscription metrics
type SubscriptionStats struct {
	TotalSubscriptions int64 `json:"total_subscriptions"`
	SubscribeCount     int64 `json:"subscribe_count"`
	UnsubscribeCount   int64 `json:"unsubscribe_count"`
}

// NewSubscriptionManager creates a new subscription manager
func NewSubscriptionManager() *SubscriptionManager {
	return &SubscriptionManager{
		streamToConsumers: make(map[string]map[string]bool),
		consumerToStreams: make(map[string]map[string]bool),
	}
}

// Subscribe adds a subscription for a consumer to a stream
func (sm *SubscriptionManager) Subscribe(consumerID, streamID string) error {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	// Initialize maps if needed
	if sm.streamToConsumers[streamID] == nil {
		sm.streamToConsumers[streamID] = make(map[string]bool)
	}
	if sm.consumerToStreams[consumerID] == nil {
		sm.consumerToStreams[consumerID] = make(map[string]bool)
	}

	// Check for duplicate (idempotent)
	if sm.streamToConsumers[streamID][consumerID] {
		return nil
	}

	sm.streamToConsumers[streamID][consumerID] = true
	sm.consumerToStreams[consumerID][streamID] = true

	atomic.AddInt64(&sm.stats.TotalSubscriptions, 1)
	atomic.AddInt64(&sm.stats.SubscribeCount, 1)

	return nil
}

// Unsubscribe removes a subscription for a consumer from a stream
func (sm *SubscriptionManager) Unsubscribe(consumerID, streamID string) error {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	// Check if subscription exists
	if sm.streamToConsumers[streamID] == nil || !sm.streamToConsumers[streamID][consumerID] {
		return nil // Idempotent - not an error
	}

	delete(sm.streamToConsumers[streamID], consumerID)
	if len(sm.streamToConsumers[streamID]) == 0 {
		delete(sm.streamToConsumers, streamID)
	}

	if sm.consumerToStreams[consumerID] != nil {
		delete(sm.consumerToStreams[consumerID], streamID)
		if len(sm.consumerToStreams[consumerID]) == 0 {
			delete(sm.consumerToStreams, consumerID)
		}
	}

	atomic.AddInt64(&sm.stats.TotalSubscriptions, -1)
	atomic.AddInt64(&sm.stats.UnsubscribeCount, 1)

	return nil
}

// UnsubscribeAll removes all subscriptions for a consumer
func (sm *SubscriptionManager) UnsubscribeAll(consumerID string) {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	streams, exists := sm.consumerToStreams[consumerID]
	if !exists {
		return
	}

	for streamID := range streams {
		if sm.streamToConsumers[streamID] != nil {
			delete(sm.streamToConsumers[streamID], consumerID)
			if len(sm.streamToConsumers[streamID]) == 0 {
				delete(sm.streamToConsumers, streamID)
			}
		}
		atomic.AddInt64(&sm.stats.TotalSubscriptions, -1)
		atomic.AddInt64(&sm.stats.UnsubscribeCount, 1)
	}

	delete(sm.consumerToStreams, consumerID)
}

// GetConsumersForStream returns all consumer IDs subscribed to a stream,
// including wildcard and pattern subscribers
func (sm *SubscriptionManager) GetConsumersForStream(streamID string) []string {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	consumerSet := make(map[string]bool)

	// 1. Direct subscribers
	if consumers, ok := sm.streamToConsumers[streamID]; ok {
		for cID := range consumers {
			consumerSet[cID] = true
		}
	}

	// 2. Wildcard (*) subscribers
	if consumers, ok := sm.streamToConsumers["*"]; ok {
		for cID := range consumers {
			consumerSet[cID] = true
		}
	}

	// 3. Pattern subscribers (e.g., "user.*" matches "user.signup")
	for pattern, consumers := range sm.streamToConsumers {
		if pattern == "*" || pattern == streamID {
			continue
		}
		if matchesPattern(pattern, streamID) {
			for cID := range consumers {
				consumerSet[cID] = true
			}
		}
	}

	// Convert set to slice
	result := make([]string, 0, len(consumerSet))
	for cID := range consumerSet {
		result = append(result, cID)
	}
	return result
}

// GetStreamsForConsumer returns all stream IDs a consumer is subscribed to
func (sm *SubscriptionManager) GetStreamsForConsumer(consumerID string) []string {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	streams, exists := sm.consumerToStreams[consumerID]
	if !exists {
		return nil
	}

	result := make([]string, 0, len(streams))
	for streamID := range streams {
		result = append(result, streamID)
	}
	return result
}

// IsSubscribed checks if a consumer is subscribed to a specific stream
func (sm *SubscriptionManager) IsSubscribed(consumerID, streamID string) bool {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	if sm.consumerToStreams[consumerID] == nil {
		return false
	}

	// Check direct subscription
	if sm.consumerToStreams[consumerID][streamID] {
		return true
	}

	// Check wildcard
	if sm.consumerToStreams[consumerID]["*"] {
		return true
	}

	// Check pattern match
	for pattern := range sm.consumerToStreams[consumerID] {
		if matchesPattern(pattern, streamID) {
			return true
		}
	}

	return false
}

// HasSubscribers checks if a stream has any subscribers
func (sm *SubscriptionManager) HasSubscribers(streamID string) bool {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	// Direct subscribers
	if consumers, ok := sm.streamToConsumers[streamID]; ok && len(consumers) > 0 {
		return true
	}

	// Wildcard subscribers
	if consumers, ok := sm.streamToConsumers["*"]; ok && len(consumers) > 0 {
		return true
	}

	return false
}

// MatchesWildcard checks if a consumer has a wildcard (*) subscription
func (sm *SubscriptionManager) MatchesWildcard(consumerID string) bool {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	if sm.consumerToStreams[consumerID] == nil {
		return false
	}
	return sm.consumerToStreams[consumerID]["*"]
}

// GetSubscriptionCount returns the total number of active subscriptions
func (sm *SubscriptionManager) GetSubscriptionCount() int {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	count := 0
	for _, consumers := range sm.streamToConsumers {
		count += len(consumers)
	}
	return count
}

// GetConsumerCount returns the number of consumers with subscriptions
func (sm *SubscriptionManager) GetConsumerCount() int {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	return len(sm.consumerToStreams)
}

// GetStreamCount returns the number of streams with subscribers
func (sm *SubscriptionManager) GetStreamCount() int {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	return len(sm.streamToConsumers)
}

// GetStats returns subscription statistics
func (sm *SubscriptionManager) GetStats() SubscriptionStats {
	return SubscriptionStats{
		TotalSubscriptions: atomic.LoadInt64(&sm.stats.TotalSubscriptions),
		SubscribeCount:     atomic.LoadInt64(&sm.stats.SubscribeCount),
		UnsubscribeCount:   atomic.LoadInt64(&sm.stats.UnsubscribeCount),
	}
}

// matchesPattern checks if a pattern matches a stream ID
// Supports "prefix.*" style patterns
func matchesPattern(pattern, streamID string) bool {
	if !strings.Contains(pattern, "*") {
		return pattern == streamID
	}

	// Handle "prefix.*" patterns
	if strings.HasSuffix(pattern, ".*") {
		prefix := strings.TrimSuffix(pattern, ".*")
		return strings.HasPrefix(streamID, prefix+".")
	}

	// Handle "prefix*" patterns
	if strings.HasSuffix(pattern, "*") {
		prefix := strings.TrimSuffix(pattern, "*")
		return strings.HasPrefix(streamID, prefix)
	}

	return false
}
