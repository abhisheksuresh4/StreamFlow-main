//go:build load

package scenarios

import "time"

// StressConfig defines a stress-to-failure scenario.
type StressConfig struct {
	Name     string
	MaxRPS   int
	StepSize int
	StepHold time.Duration
	Workers  int
	Streams  []string

	// The test increases RPS by StepSize every StepHold until errors exceed
	// FailureThreshold, then reports the sustainable limit.
	FailureThreshold float64 // error rate that defines "failure"
}

// DefaultStress ramps from 500 to 20,000 events/sec until failure.
func DefaultStress() StressConfig {
	return StressConfig{
		Name:             "stress-to-failure",
		MaxRPS:           20000,
		StepSize:         500,
		StepHold:         5 * time.Second,
		Workers:          100,
		Streams:          []string{"stress-a", "stress-b", "stress-c", "stress-d", "stress-e"},
		FailureThreshold: 0.05, // 5% error rate = failure point
	}
}
