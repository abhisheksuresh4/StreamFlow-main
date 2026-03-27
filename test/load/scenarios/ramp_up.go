//go:build load

package scenarios

import "time"

// RampUpConfig defines a gradual ramp-up scenario.
type RampUpConfig struct {
	Name          string
	TotalDuration time.Duration
	Steps         []RampStep
	Streams       []string

	// Assertions
	MaxErrorRate  float64
	MaxP95Latency time.Duration
}

// RampStep defines a single step in a ramp-up sequence.
type RampStep struct {
	Duration  time.Duration
	TargetRPS int
	Workers   int
}

// DefaultRampUp ramps from 100 to 2000 events/sec over 30 seconds.
func DefaultRampUp() RampUpConfig {
	return RampUpConfig{
		Name:          "ramp-up",
		TotalDuration: 30 * time.Second,
		Streams:       []string{"ramp-a", "ramp-b", "ramp-c"},
		Steps: []RampStep{
			{Duration: 10 * time.Second, TargetRPS: 100, Workers: 5},
			{Duration: 10 * time.Second, TargetRPS: 500, Workers: 15},
			{Duration: 10 * time.Second, TargetRPS: 2000, Workers: 40},
		},
		MaxErrorRate:  0.02,
		MaxP95Latency: 50 * time.Millisecond,
	}
}
