// internal/backpressure/pressure.go
package backpressure

import (
	"fmt"
	"time"
)

// ============================================================================
// Pressure Level Types
// ============================================================================

// PressureLevel represents the current system pressure level
type PressureLevel int

const (
	// PressureNone indicates normal operation (0-50% utilization)
	PressureNone PressureLevel = iota
	// PressureLow indicates slightly elevated pressure (50-70%)
	PressureLow
	// PressureMedium indicates noticeable pressure (70-80%)
	PressureMedium
	// PressureHigh indicates high pressure requiring action (80-90%)
	PressureHigh
	// PressureCritical indicates critical pressure requiring aggressive action (90-100%)
	PressureCritical
)

// String returns the string representation of the pressure level
func (pl PressureLevel) String() string {
	switch pl {
	case PressureNone:
		return "none"
	case PressureLow:
		return "low"
	case PressureMedium:
		return "medium"
	case PressureHigh:
		return "high"
	case PressureCritical:
		return "critical"
	default:
		return fmt.Sprintf("unknown(%d)", int(pl))
	}
}

// IsAbove returns true if this level is above the other level
func (pl PressureLevel) IsAbove(other PressureLevel) bool {
	return pl > other
}

// IsBelow returns true if this level is below the other level
func (pl PressureLevel) IsBelow(other PressureLevel) bool {
	return pl < other
}

// ============================================================================
// Pressure Thresholds
// ============================================================================

// PressureThresholds defines the utilization thresholds for each pressure level
type PressureThresholds struct {
	Low      float64
	Medium   float64
	High     float64
	Critical float64
}

// NewPressureThresholds creates thresholds with the given values
func NewPressureThresholds(low, medium, high, critical float64) PressureThresholds {
	return PressureThresholds{
		Low:      low,
		Medium:   medium,
		High:     high,
		Critical: critical,
	}
}

// DefaultPressureThresholds returns the default pressure thresholds
func DefaultPressureThresholds() PressureThresholds {
	return PressureThresholds{
		Low:      0.50,
		Medium:   0.70,
		High:     0.80,
		Critical: 0.90,
	}
}

// DeterminePressureLevel calculates the pressure level from utilization and thresholds
func DeterminePressureLevel(utilization float64, thresholds PressureThresholds) PressureLevel {
	switch {
	case utilization >= thresholds.Critical:
		return PressureCritical
	case utilization >= thresholds.High:
		return PressureHigh
	case utilization >= thresholds.Medium:
		return PressureMedium
	case utilization >= thresholds.Low:
		return PressureLow
	default:
		return PressureNone
	}
}

// ============================================================================
// Pressure Status (per-component)
// ============================================================================

// PressureStatus represents the pressure status of a single component/buffer
type PressureStatus struct {
	Level          PressureLevel
	Utilization    float64
	Source         string
	BufferName     string
	BufferLength   int
	BufferCapacity int
	Timestamp      time.Time
}

// IsHealthy returns true if the pressure level is None or Low
func (ps PressureStatus) IsHealthy() bool {
	return ps.Level <= PressureLow
}

// NeedsAction returns true if the pressure level is High or Critical
func (ps PressureStatus) NeedsAction() bool {
	return ps.Level >= PressureHigh
}

// ============================================================================
// System Pressure (aggregate)
// ============================================================================

// SystemPressure represents the aggregate pressure across the whole system
type SystemPressure struct {
	OverallLevel     PressureLevel
	Components       map[string]PressureStatus
	Timestamp        time.Time
	ActiveStrategies []string
	EventsDropped    int64
	EventsRejected   int64
}

// IsHealthy returns true if the overall system pressure is None or Low
func (sp SystemPressure) IsHealthy() bool {
	return sp.OverallLevel <= PressureLow
}

// WorstComponent returns the name and status of the component with the highest pressure
func (sp SystemPressure) WorstComponent() (string, PressureStatus) {
	var worstName string
	var worstStatus PressureStatus

	for name, status := range sp.Components {
		if worstName == "" || status.Level.IsAbove(worstStatus.Level) ||
			(status.Level == worstStatus.Level && status.Utilization > worstStatus.Utilization) {
			worstName = name
			worstStatus = status
		}
	}

	return worstName, worstStatus
}
