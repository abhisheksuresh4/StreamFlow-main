// internal/backpressure/pressure_test.go
package backpressure

import (
	"testing"
	"time"
)

func TestDeterminePressureLevel_None(t *testing.T) {
	thresholds := DefaultPressureThresholds()

	tests := []struct {
		utilization float64
	}{
		{0.0},
		{0.10},
		{0.25},
		{0.49},
	}

	for _, tt := range tests {
		level := DeterminePressureLevel(tt.utilization, thresholds)
		if level != PressureNone {
			t.Errorf("DeterminePressureLevel(%v) = %v, want PressureNone", tt.utilization, level)
		}
	}
}

func TestDeterminePressureLevel_Low(t *testing.T) {
	thresholds := DefaultPressureThresholds()

	tests := []struct {
		utilization float64
	}{
		{0.50},
		{0.55},
		{0.69},
	}

	for _, tt := range tests {
		level := DeterminePressureLevel(tt.utilization, thresholds)
		if level != PressureLow {
			t.Errorf("DeterminePressureLevel(%v) = %v, want PressureLow", tt.utilization, level)
		}
	}
}

func TestDeterminePressureLevel_Medium(t *testing.T) {
	thresholds := DefaultPressureThresholds()

	tests := []struct {
		utilization float64
	}{
		{0.70},
		{0.75},
		{0.79},
	}

	for _, tt := range tests {
		level := DeterminePressureLevel(tt.utilization, thresholds)
		if level != PressureMedium {
			t.Errorf("DeterminePressureLevel(%v) = %v, want PressureMedium", tt.utilization, level)
		}
	}
}

func TestDeterminePressureLevel_High(t *testing.T) {
	thresholds := DefaultPressureThresholds()

	tests := []struct {
		utilization float64
	}{
		{0.80},
		{0.85},
		{0.89},
	}

	for _, tt := range tests {
		level := DeterminePressureLevel(tt.utilization, thresholds)
		if level != PressureHigh {
			t.Errorf("DeterminePressureLevel(%v) = %v, want PressureHigh", tt.utilization, level)
		}
	}
}

func TestDeterminePressureLevel_Critical(t *testing.T) {
	thresholds := DefaultPressureThresholds()

	tests := []struct {
		utilization float64
	}{
		{0.90},
		{0.95},
		{1.0},
	}

	for _, tt := range tests {
		level := DeterminePressureLevel(tt.utilization, thresholds)
		if level != PressureCritical {
			t.Errorf("DeterminePressureLevel(%v) = %v, want PressureCritical", tt.utilization, level)
		}
	}
}

func TestPressureLevel_String(t *testing.T) {
	tests := []struct {
		level    PressureLevel
		expected string
	}{
		{PressureNone, "none"},
		{PressureLow, "low"},
		{PressureMedium, "medium"},
		{PressureHigh, "high"},
		{PressureCritical, "critical"},
		{PressureLevel(99), "unknown(99)"},
	}

	for _, tt := range tests {
		if got := tt.level.String(); got != tt.expected {
			t.Errorf("PressureLevel(%d).String() = %q, want %q", int(tt.level), got, tt.expected)
		}
	}
}

func TestPressureLevel_Comparison(t *testing.T) {
	if !PressureCritical.IsAbove(PressureHigh) {
		t.Error("Critical should be above High")
	}
	if !PressureNone.IsBelow(PressureLow) {
		t.Error("None should be below Low")
	}
	if PressureMedium.IsAbove(PressureHigh) {
		t.Error("Medium should not be above High")
	}
	if PressureHigh.IsBelow(PressureMedium) {
		t.Error("High should not be below Medium")
	}
	if PressureHigh.IsAbove(PressureHigh) {
		t.Error("High should not be above itself")
	}
}

func TestPressureStatus_IsHealthy(t *testing.T) {
	healthy := PressureStatus{Level: PressureNone}
	if !healthy.IsHealthy() {
		t.Error("PressureNone should be healthy")
	}

	low := PressureStatus{Level: PressureLow}
	if !low.IsHealthy() {
		t.Error("PressureLow should be healthy")
	}

	medium := PressureStatus{Level: PressureMedium}
	if medium.IsHealthy() {
		t.Error("PressureMedium should not be healthy")
	}

	critical := PressureStatus{Level: PressureCritical}
	if critical.IsHealthy() {
		t.Error("PressureCritical should not be healthy")
	}
}

func TestPressureStatus_NeedsAction(t *testing.T) {
	none := PressureStatus{Level: PressureNone}
	if none.NeedsAction() {
		t.Error("PressureNone should not need action")
	}

	medium := PressureStatus{Level: PressureMedium}
	if medium.NeedsAction() {
		t.Error("PressureMedium should not need action")
	}

	high := PressureStatus{Level: PressureHigh}
	if !high.NeedsAction() {
		t.Error("PressureHigh should need action")
	}

	critical := PressureStatus{Level: PressureCritical}
	if !critical.NeedsAction() {
		t.Error("PressureCritical should need action")
	}
}

func TestSystemPressure_IsHealthy(t *testing.T) {
	sp := SystemPressure{OverallLevel: PressureNone}
	if !sp.IsHealthy() {
		t.Error("System with PressureNone should be healthy")
	}

	sp.OverallLevel = PressureHigh
	if sp.IsHealthy() {
		t.Error("System with PressureHigh should not be healthy")
	}
}

func TestSystemPressure_WorstComponent(t *testing.T) {
	sp := SystemPressure{
		Components: map[string]PressureStatus{
			"broker": {
				Level:       PressureLow,
				Utilization: 0.55,
				Source:      "broker",
			},
			"consumer-1": {
				Level:       PressureHigh,
				Utilization: 0.85,
				Source:      "consumer-1",
			},
			"processor": {
				Level:       PressureMedium,
				Utilization: 0.72,
				Source:      "processor",
			},
		},
	}

	name, status := sp.WorstComponent()
	if name != "consumer-1" {
		t.Errorf("WorstComponent name = %q, want %q", name, "consumer-1")
	}
	if status.Level != PressureHigh {
		t.Errorf("WorstComponent level = %v, want PressureHigh", status.Level)
	}
}

func TestSystemPressure_WorstComponent_Empty(t *testing.T) {
	sp := SystemPressure{
		Components: map[string]PressureStatus{},
	}

	name, _ := sp.WorstComponent()
	if name != "" {
		t.Errorf("WorstComponent on empty should return empty string, got %q", name)
	}
}

func TestDefaultThresholds(t *testing.T) {
	th := DefaultPressureThresholds()
	if th.Low != 0.50 {
		t.Errorf("Low = %v, want 0.50", th.Low)
	}
	if th.Medium != 0.70 {
		t.Errorf("Medium = %v, want 0.70", th.Medium)
	}
	if th.High != 0.80 {
		t.Errorf("High = %v, want 0.80", th.High)
	}
	if th.Critical != 0.90 {
		t.Errorf("Critical = %v, want 0.90", th.Critical)
	}
}

func TestNewPressureThresholds(t *testing.T) {
	th := NewPressureThresholds(0.40, 0.60, 0.75, 0.85)
	if th.Low != 0.40 || th.Medium != 0.60 || th.High != 0.75 || th.Critical != 0.85 {
		t.Errorf("NewPressureThresholds did not set values correctly: %+v", th)
	}
}

func TestPressureStatus_Fields(t *testing.T) {
	now := time.Now()
	ps := PressureStatus{
		Level:          PressureHigh,
		Utilization:    0.85,
		Source:         "test-source",
		BufferName:     "test-buffer",
		BufferLength:   850,
		BufferCapacity: 1000,
		Timestamp:      now,
	}

	if ps.Source != "test-source" {
		t.Errorf("Source = %q, want %q", ps.Source, "test-source")
	}
	if ps.BufferLength != 850 {
		t.Errorf("BufferLength = %d, want 850", ps.BufferLength)
	}
	if ps.BufferCapacity != 1000 {
		t.Errorf("BufferCapacity = %d, want 1000", ps.BufferCapacity)
	}
}
