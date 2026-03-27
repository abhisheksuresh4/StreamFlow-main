//go:build load

package scenarios

import "time"

// BurstLoadConfig defines a burst traffic scenario.
type BurstLoadConfig struct {
	Name        string
	TotalEvents int
	Workers     int
	Streams     []string
	Timeout     time.Duration

	// Assertions
	MinCleanHandledRatio float64 // min fraction of events accepted+rejected (not errors)
	MaxConnectionErrors  float64 // max fraction of connection errors
}

// DefaultBurstLoad returns the standard burst scenario.
func DefaultBurstLoad() BurstLoadConfig {
	return BurstLoadConfig{
		Name:                 "burst-load",
		TotalEvents:          5000,
		Workers:              100,
		Streams:              []string{"burst-a", "burst-b", "burst-c", "burst-d", "burst-e"},
		Timeout:              10 * time.Second,
		MinCleanHandledRatio: 0.50,
		MaxConnectionErrors:  0.01,
	}
}

// HeavyBurstLoad is a larger burst for stress testing.
func HeavyBurstLoad() BurstLoadConfig {
	return BurstLoadConfig{
		Name:                 "burst-load-heavy",
		TotalEvents:          50000,
		Workers:              200,
		Streams:              []string{"hb-a", "hb-b", "hb-c", "hb-d", "hb-e"},
		Timeout:              30 * time.Second,
		MinCleanHandledRatio: 0.30,
		MaxConnectionErrors:  0.05,
	}
}
