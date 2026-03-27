//go:build load

package scenarios

import "time"

// SustainedLoadConfig defines a sustained throughput load scenario.
type SustainedLoadConfig struct {
	Name            string
	Duration        time.Duration
	TargetRPS       int
	Workers         int
	Streams         []string
	PayloadSizeHint int

	// Assertions
	MinThroughputRatio float64       // min fraction of target RPS
	MaxP95Latency      time.Duration // max p95 latency
	MaxErrorRate       float64       // max error fraction
}

// DefaultSustainedLoad returns the standard sustained load scenario.
func DefaultSustainedLoad() SustainedLoadConfig {
	return SustainedLoadConfig{
		Name:               "sustained-load",
		Duration:           10 * time.Second,
		TargetRPS:          1000,
		Workers:            20,
		Streams:            []string{"load-a", "load-b", "load-c", "load-d", "load-e"},
		PayloadSizeHint:    500,
		MinThroughputRatio: 0.80,
		MaxP95Latency:      100 * time.Millisecond,
		MaxErrorRate:       0.01,
	}
}

// HighThroughputSustainedLoad is an aggressive sustained load for beefy hardware.
func HighThroughputSustainedLoad() SustainedLoadConfig {
	return SustainedLoadConfig{
		Name:               "sustained-load-high",
		Duration:           60 * time.Second,
		TargetRPS:          10000,
		Workers:            50,
		Streams:            []string{"ht-a", "ht-b", "ht-c", "ht-d", "ht-e", "ht-f", "ht-g", "ht-h", "ht-i", "ht-j"},
		PayloadSizeHint:    500,
		MinThroughputRatio: 0.95,
		MaxP95Latency:      20 * time.Millisecond,
		MaxErrorRate:       0.001,
	}
}
