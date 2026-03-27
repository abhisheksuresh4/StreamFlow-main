package shutdown

import (
	"context"
	"sync"
	"time"

	"github.com/rs/zerolog/log"
)

// DrainConfig controls drain timing and logging behaviour.
type DrainConfig struct {
	// Timeout is the maximum time to wait for a single channel to drain naturally.
	Timeout time.Duration
	// PollInterval is how often to re-check the channel length during draining.
	PollInterval time.Duration
	// LogProgress emits log lines while waiting.
	LogProgress bool
}

func defaultDrainConfig() DrainConfig {
	return DrainConfig{
		Timeout:      15 * time.Second,
		PollInterval: 100 * time.Millisecond,
		LogProgress:  true,
	}
}

// DrainableChannel describes a buffered channel that can be monitored and
// drained before the system shuts down.  Using functional callbacks keeps the
// drain manager decoupled from concrete channel types.
type DrainableChannel struct {
	// Name is used in logs and reports.
	Name string
	// Len returns the number of items currently sitting in the channel buffer.
	Len func() int
	// OnDrain is called once per drain cycle; pass nil to skip active draining
	// and rely solely on producers/consumers to empty the channel naturally.
	OnDrain func()
}

// DrainResult records the outcome for one channel.
type DrainResult struct {
	ChannelName    string
	ItemsDrained   int
	ItemsRemaining int
	Duration       time.Duration
	TimedOut       bool
}

// DrainManager registers channels and drains them all before shutdown completes.
type DrainManager struct {
	channels []DrainableChannel
	config   DrainConfig
	mu       sync.Mutex
}

// NewDrainManager creates a DrainManager.  Pass nil cfg to use sensible defaults.
func NewDrainManager(cfg *DrainConfig) *DrainManager {
	dcfg := defaultDrainConfig()
	if cfg != nil {
		dcfg = *cfg
	}
	return &DrainManager{config: dcfg}
}

// Register adds a DrainableChannel to the manager.
func (dm *DrainManager) Register(ch DrainableChannel) {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	dm.channels = append(dm.channels, ch)
}

// DrainAll waits for every registered channel to empty (or timeout).
// Results are returned in registration order.
func (dm *DrainManager) DrainAll(ctx context.Context) []DrainResult {
	dm.mu.Lock()
	channels := make([]DrainableChannel, len(dm.channels))
	copy(channels, dm.channels)
	dm.mu.Unlock()

	results := make([]DrainResult, 0, len(channels))
	for _, ch := range channels {
		results = append(results, dm.DrainOne(ctx, ch))
	}
	return results
}

// DrainOne drains a single channel and returns the result.
func (dm *DrainManager) DrainOne(ctx context.Context, ch DrainableChannel) DrainResult {
	start := time.Now()
	initial := ch.Len()
	if initial == 0 {
		return DrainResult{ChannelName: ch.Name}
	}

	if dm.config.LogProgress {
		log.Info().
			Str("channel", ch.Name).
			Int("remaining", initial).
			Msg("Draining channel")
	}

	result := dm.WaitUntilEmpty(ctx, ch)
	result.ItemsDrained = initial - result.ItemsRemaining
	result.Duration = time.Since(start)

	if dm.config.LogProgress {
		if result.TimedOut {
			log.Warn().
				Str("channel", ch.Name).
				Int("drained", result.ItemsDrained).
				Int("remaining", result.ItemsRemaining).
				Dur("duration", result.Duration).
				Msg("Channel drain timed out")
		} else {
			log.Info().
				Str("channel", ch.Name).
				Int("drained", result.ItemsDrained).
				Dur("duration", result.Duration).
				Msg("Channel drained")
		}
	}
	return result
}

// WaitUntilEmpty polls the channel until it is empty or the context is cancelled.
func (dm *DrainManager) WaitUntilEmpty(ctx context.Context, ch DrainableChannel) DrainResult {
	deadline := time.Now().Add(dm.config.Timeout)
	ticker := time.NewTicker(dm.config.PollInterval)
	defer ticker.Stop()

	drainCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()

	for {
		if ch.OnDrain != nil {
			ch.OnDrain()
		}
		remaining := ch.Len()
		if remaining == 0 {
			return DrainResult{ChannelName: ch.Name}
		}
		select {
		case <-drainCtx.Done():
			return DrainResult{
				ChannelName:    ch.Name,
				ItemsRemaining: remaining,
				TimedOut:       true,
			}
		case <-ticker.C:
		}
	}
}
