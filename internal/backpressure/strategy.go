// internal/backpressure/strategy.go
package backpressure

import (
	"context"
	"sync"
	"time"

	"streaming-platform-go/internal/models"
)

// ============================================================================
// Strategy Action Types
// ============================================================================

// StrategyAction describes what action was taken by a strategy
type StrategyAction int

const (
	ActionAccept          StrategyAction = iota // Event accepted normally
	ActionAcceptAfterWait                       // Event accepted after blocking
	ActionDropOldest                            // Oldest event dropped, new accepted
	ActionDropNewest                            // New event dropped
	ActionReject                                // Event rejected (return error)
	ActionThrottle                              // Event delayed
	ActionShed                                  // Event shed (load shedding)
)

func (sa StrategyAction) String() string {
	switch sa {
	case ActionAccept:
		return "accept"
	case ActionAcceptAfterWait:
		return "accept_after_wait"
	case ActionDropOldest:
		return "drop_oldest"
	case ActionDropNewest:
		return "drop_newest"
	case ActionReject:
		return "reject"
	case ActionThrottle:
		return "throttle"
	case ActionShed:
		return "shed"
	default:
		return "unknown"
	}
}

// ============================================================================
// Buffer Info
// ============================================================================

// BufferInfo describes the state of a buffer for strategy decisions
type BufferInfo struct {
	Name          string
	Length        int
	Capacity      int
	Utilization   float64
	PressureLevel PressureLevel
}

// ============================================================================
// Strategy Result
// ============================================================================

// StrategyResult describes the outcome of applying a strategy
type StrategyResult struct {
	Action       StrategyAction
	Event        *models.Event
	DroppedEvent *models.Event
	Error        error
	Message      string
}

// ============================================================================
// Strategy Stats
// ============================================================================

// StrategyStats holds statistics for a strategy
type StrategyStats struct {
	Name            string
	Activations     int64
	EventsAccepted  int64
	EventsDropped   int64
	EventsRejected  int64
	EventsThrottled int64
	TotalWaitTime   time.Duration
	LastActivated   time.Time
}

// ============================================================================
// Strategy Interface
// ============================================================================

// Strategy defines the interface for backpressure strategies
type Strategy interface {
	Name() string
	Apply(ctx context.Context, event *models.Event, buffer BufferInfo) StrategyResult
	CanHandle(level PressureLevel) bool
	Priority() int
	GetStats() StrategyStats
	Reset()
}

// ============================================================================
// BlockStrategy - Wait until space is available
// ============================================================================

// BlockStrategy blocks until space becomes available or timeout expires
type BlockStrategy struct {
	maxWait time.Duration
	stats   StrategyStats
	mu      sync.RWMutex
}

// NewBlockStrategy creates a new block strategy with the given max wait time
func NewBlockStrategy(maxWait time.Duration) *BlockStrategy {
	return &BlockStrategy{
		maxWait: maxWait,
		stats:   StrategyStats{Name: "block"},
	}
}

func (s *BlockStrategy) Name() string { return "block" }

func (s *BlockStrategy) Apply(ctx context.Context, event *models.Event, buffer BufferInfo) StrategyResult {
	s.mu.Lock()
	s.stats.Activations++
	s.stats.LastActivated = time.Now()
	s.mu.Unlock()

	// If buffer is not full, accept immediately
	if buffer.Length < buffer.Capacity {
		s.mu.Lock()
		s.stats.EventsAccepted++
		s.mu.Unlock()
		return StrategyResult{
			Action:  ActionAccept,
			Event:   event,
			Message: "accepted immediately",
		}
	}

	// Block with timeout
	start := time.Now()
	timer := time.NewTimer(s.maxWait)
	defer timer.Stop()

	select {
	case <-timer.C:
		s.mu.Lock()
		s.stats.EventsRejected++
		s.stats.TotalWaitTime += time.Since(start)
		s.mu.Unlock()
		return StrategyResult{
			Action:  ActionReject,
			Event:   event,
			Error:   models.ErrSystemOverloaded,
			Message: "block timeout exceeded",
		}
	case <-ctx.Done():
		s.mu.Lock()
		s.stats.EventsRejected++
		s.stats.TotalWaitTime += time.Since(start)
		s.mu.Unlock()
		return StrategyResult{
			Action:  ActionReject,
			Event:   event,
			Error:   ctx.Err(),
			Message: "context cancelled while blocking",
		}
	}
}

func (s *BlockStrategy) CanHandle(level PressureLevel) bool { return true }
func (s *BlockStrategy) Priority() int                      { return 10 }

func (s *BlockStrategy) GetStats() StrategyStats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.stats
}

func (s *BlockStrategy) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stats = StrategyStats{Name: "block"}
}

// ============================================================================
// DropOldestStrategy - Remove oldest event to make room
// ============================================================================

// DropOldestStrategy drops the oldest event in the buffer when full
type DropOldestStrategy struct {
	stats StrategyStats
	mu    sync.RWMutex
}

// NewDropOldestStrategy creates a new drop-oldest strategy
func NewDropOldestStrategy() *DropOldestStrategy {
	return &DropOldestStrategy{
		stats: StrategyStats{Name: "drop_oldest"},
	}
}

func (s *DropOldestStrategy) Name() string { return "drop_oldest" }

func (s *DropOldestStrategy) Apply(ctx context.Context, event *models.Event, buffer BufferInfo) StrategyResult {
	s.mu.Lock()
	s.stats.Activations++
	s.stats.LastActivated = time.Now()
	s.mu.Unlock()

	// If buffer is not full, accept immediately
	if buffer.Length < buffer.Capacity {
		s.mu.Lock()
		s.stats.EventsAccepted++
		s.mu.Unlock()
		return StrategyResult{
			Action:  ActionAccept,
			Event:   event,
			Message: "accepted immediately",
		}
	}

	// Buffer is full - signal drop oldest
	s.mu.Lock()
	s.stats.EventsDropped++
	s.stats.EventsAccepted++
	s.mu.Unlock()
	return StrategyResult{
		Action:  ActionDropOldest,
		Event:   event,
		Message: "drop oldest to make room",
	}
}

func (s *DropOldestStrategy) CanHandle(level PressureLevel) bool { return true }
func (s *DropOldestStrategy) Priority() int                      { return 20 }

func (s *DropOldestStrategy) GetStats() StrategyStats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.stats
}

func (s *DropOldestStrategy) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stats = StrategyStats{Name: "drop_oldest"}
}

// ============================================================================
// DropNewestStrategy - Discard the incoming event
// ============================================================================

// DropNewestStrategy discards the new incoming event when the buffer is full
type DropNewestStrategy struct {
	stats StrategyStats
	mu    sync.RWMutex
}

// NewDropNewestStrategy creates a new drop-newest strategy
func NewDropNewestStrategy() *DropNewestStrategy {
	return &DropNewestStrategy{
		stats: StrategyStats{Name: "drop_newest"},
	}
}

func (s *DropNewestStrategy) Name() string { return "drop_newest" }

func (s *DropNewestStrategy) Apply(ctx context.Context, event *models.Event, buffer BufferInfo) StrategyResult {
	s.mu.Lock()
	s.stats.Activations++
	s.stats.LastActivated = time.Now()
	s.mu.Unlock()

	// If buffer is not full, accept immediately
	if buffer.Length < buffer.Capacity {
		s.mu.Lock()
		s.stats.EventsAccepted++
		s.mu.Unlock()
		return StrategyResult{
			Action:  ActionAccept,
			Event:   event,
			Message: "accepted immediately",
		}
	}

	// Buffer is full - drop the new event
	s.mu.Lock()
	s.stats.EventsDropped++
	s.mu.Unlock()
	return StrategyResult{
		Action:       ActionDropNewest,
		Event:        nil,
		DroppedEvent: event,
		Message:      "incoming event dropped due to full buffer",
	}
}

func (s *DropNewestStrategy) CanHandle(level PressureLevel) bool { return true }
func (s *DropNewestStrategy) Priority() int                      { return 20 }

func (s *DropNewestStrategy) GetStats() StrategyStats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.stats
}

func (s *DropNewestStrategy) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stats = StrategyStats{Name: "drop_newest"}
}

// ============================================================================
// RejectStrategy - Return error to sender
// ============================================================================

// RejectStrategy immediately rejects events when the buffer is full
type RejectStrategy struct {
	stats StrategyStats
	mu    sync.RWMutex
}

// NewRejectStrategy creates a new reject strategy
func NewRejectStrategy() *RejectStrategy {
	return &RejectStrategy{
		stats: StrategyStats{Name: "reject"},
	}
}

func (s *RejectStrategy) Name() string { return "reject" }

func (s *RejectStrategy) Apply(ctx context.Context, event *models.Event, buffer BufferInfo) StrategyResult {
	s.mu.Lock()
	s.stats.Activations++
	s.stats.LastActivated = time.Now()
	s.mu.Unlock()

	// If buffer is not full, accept immediately
	if buffer.Length < buffer.Capacity {
		s.mu.Lock()
		s.stats.EventsAccepted++
		s.mu.Unlock()
		return StrategyResult{
			Action:  ActionAccept,
			Event:   event,
			Message: "accepted immediately",
		}
	}

	// Reject
	s.mu.Lock()
	s.stats.EventsRejected++
	s.mu.Unlock()
	return StrategyResult{
		Action:  ActionReject,
		Event:   event,
		Error:   models.ErrSystemOverloaded,
		Message: "rejected due to full buffer",
	}
}

func (s *RejectStrategy) CanHandle(level PressureLevel) bool { return true }
func (s *RejectStrategy) Priority() int                      { return 30 }

func (s *RejectStrategy) GetStats() StrategyStats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.stats
}

func (s *RejectStrategy) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stats = StrategyStats{Name: "reject"}
}

// ============================================================================
// AdaptiveStrategy - Delegates based on pressure level
// ============================================================================

// AdaptiveStrategy selects a sub-strategy based on the current pressure level
type AdaptiveStrategy struct {
	strategies map[PressureLevel]Strategy
	stats      StrategyStats
	mu         sync.RWMutex
}

// NewAdaptiveStrategy creates a new adaptive strategy with default sub-strategies
func NewAdaptiveStrategy(blockTimeout time.Duration) *AdaptiveStrategy {
	return &AdaptiveStrategy{
		strategies: map[PressureLevel]Strategy{
			PressureNone:     NewDropNewestStrategy(),
			PressureLow:      NewDropNewestStrategy(),
			PressureMedium:   NewDropNewestStrategy(),
			PressureHigh:     NewDropOldestStrategy(),
			PressureCritical: NewRejectStrategy(),
		},
		stats: StrategyStats{Name: "adaptive"},
	}
}

func (s *AdaptiveStrategy) Name() string { return "adaptive" }

func (s *AdaptiveStrategy) Apply(ctx context.Context, event *models.Event, buffer BufferInfo) StrategyResult {
	s.mu.Lock()
	s.stats.Activations++
	s.stats.LastActivated = time.Now()
	s.mu.Unlock()

	// Accept if no pressure
	if buffer.Length < buffer.Capacity {
		s.mu.Lock()
		s.stats.EventsAccepted++
		s.mu.Unlock()
		return StrategyResult{
			Action:  ActionAccept,
			Event:   event,
			Message: "accepted immediately",
		}
	}

	// Delegate to the appropriate sub-strategy
	s.mu.RLock()
	strategy, ok := s.strategies[buffer.PressureLevel]
	s.mu.RUnlock()

	if !ok {
		strategy = s.strategies[PressureCritical]
	}

	result := strategy.Apply(ctx, event, buffer)

	// Update our stats based on the result
	s.mu.Lock()
	switch result.Action {
	case ActionAccept, ActionAcceptAfterWait:
		s.stats.EventsAccepted++
	case ActionDropOldest, ActionDropNewest, ActionShed:
		s.stats.EventsDropped++
	case ActionReject:
		s.stats.EventsRejected++
	case ActionThrottle:
		s.stats.EventsThrottled++
	}
	s.mu.Unlock()

	return result
}

func (s *AdaptiveStrategy) CanHandle(level PressureLevel) bool { return true }
func (s *AdaptiveStrategy) Priority() int                      { return 0 }

func (s *AdaptiveStrategy) GetStats() StrategyStats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.stats
}

func (s *AdaptiveStrategy) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stats = StrategyStats{Name: "adaptive"}
	for _, strategy := range s.strategies {
		strategy.Reset()
	}
}
