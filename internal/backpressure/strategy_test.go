// internal/backpressure/strategy_test.go
package backpressure

import (
	"context"
	"sync"
	"testing"
	"time"

	"streaming-platform-go/internal/models"
)

func newTestEvent(id string) *models.Event {
	return &models.Event{
		ID:        id,
		Type:      "test.event",
		StreamID:  "test-stream",
		Timestamp: time.Now(),
		Payload:   map[string]interface{}{"key": "value"},
	}
}

func TestBlockStrategy_Accept(t *testing.T) {
	s := NewBlockStrategy(1 * time.Second)
	event := newTestEvent("1")

	buffer := BufferInfo{
		Name:     "test",
		Length:   5,
		Capacity: 10,
	}

	result := s.Apply(context.Background(), event, buffer)
	if result.Action != ActionAccept {
		t.Errorf("expected ActionAccept, got %v", result.Action)
	}
	if result.Event != event {
		t.Error("expected same event returned")
	}
}

func TestBlockStrategy_BlockTimeout(t *testing.T) {
	s := NewBlockStrategy(50 * time.Millisecond)
	event := newTestEvent("1")

	buffer := BufferInfo{
		Name:     "test",
		Length:   10,
		Capacity: 10,
	}

	start := time.Now()
	result := s.Apply(context.Background(), event, buffer)
	elapsed := time.Since(start)

	if result.Action != ActionReject {
		t.Errorf("expected ActionReject, got %v", result.Action)
	}
	if result.Error == nil {
		t.Error("expected error on timeout")
	}
	if elapsed < 40*time.Millisecond {
		t.Errorf("expected to wait at least 40ms, waited %v", elapsed)
	}
}

func TestBlockStrategy_ContextCancel(t *testing.T) {
	s := NewBlockStrategy(5 * time.Second)
	event := newTestEvent("1")

	buffer := BufferInfo{
		Name:     "test",
		Length:   10,
		Capacity: 10,
	}

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()

	result := s.Apply(ctx, event, buffer)
	if result.Action != ActionReject {
		t.Errorf("expected ActionReject on context cancel, got %v", result.Action)
	}
}

func TestDropOldestStrategy_Accept(t *testing.T) {
	s := NewDropOldestStrategy()
	event := newTestEvent("1")

	buffer := BufferInfo{
		Name:     "test",
		Length:   5,
		Capacity: 10,
	}

	result := s.Apply(context.Background(), event, buffer)
	if result.Action != ActionAccept {
		t.Errorf("expected ActionAccept, got %v", result.Action)
	}
}

func TestDropOldestStrategy_DropOldest(t *testing.T) {
	s := NewDropOldestStrategy()
	event := newTestEvent("1")

	buffer := BufferInfo{
		Name:     "test",
		Length:   10,
		Capacity: 10,
	}

	result := s.Apply(context.Background(), event, buffer)
	if result.Action != ActionDropOldest {
		t.Errorf("expected ActionDropOldest, got %v", result.Action)
	}
	if result.Event != event {
		t.Error("expected same event returned")
	}
}

func TestDropNewestStrategy_Accept(t *testing.T) {
	s := NewDropNewestStrategy()
	event := newTestEvent("1")

	buffer := BufferInfo{
		Name:     "test",
		Length:   5,
		Capacity: 10,
	}

	result := s.Apply(context.Background(), event, buffer)
	if result.Action != ActionAccept {
		t.Errorf("expected ActionAccept, got %v", result.Action)
	}
}

func TestDropNewestStrategy_DropNewest(t *testing.T) {
	s := NewDropNewestStrategy()
	event := newTestEvent("1")

	buffer := BufferInfo{
		Name:     "test",
		Length:   10,
		Capacity: 10,
	}

	result := s.Apply(context.Background(), event, buffer)
	if result.Action != ActionDropNewest {
		t.Errorf("expected ActionDropNewest, got %v", result.Action)
	}
	if result.DroppedEvent != event {
		t.Error("expected dropped event to be the incoming event")
	}
	if result.Event != nil {
		t.Error("expected nil event on drop newest")
	}
}

func TestRejectStrategy_Accept(t *testing.T) {
	s := NewRejectStrategy()
	event := newTestEvent("1")

	buffer := BufferInfo{
		Name:     "test",
		Length:   5,
		Capacity: 10,
	}

	result := s.Apply(context.Background(), event, buffer)
	if result.Action != ActionAccept {
		t.Errorf("expected ActionAccept, got %v", result.Action)
	}
}

func TestRejectStrategy_Reject(t *testing.T) {
	s := NewRejectStrategy()
	event := newTestEvent("1")

	buffer := BufferInfo{
		Name:     "test",
		Length:   10,
		Capacity: 10,
	}

	result := s.Apply(context.Background(), event, buffer)
	if result.Action != ActionReject {
		t.Errorf("expected ActionReject, got %v", result.Action)
	}
	if result.Error == nil {
		t.Error("expected error on reject")
	}
}

func TestAdaptiveStrategy_LowPressure(t *testing.T) {
	s := NewAdaptiveStrategy(1 * time.Second)
	event := newTestEvent("1")

	buffer := BufferInfo{
		Name:          "test",
		Length:        5,
		Capacity:      10,
		PressureLevel: PressureLow,
	}

	result := s.Apply(context.Background(), event, buffer)
	if result.Action != ActionAccept {
		t.Errorf("expected ActionAccept under low pressure (not full), got %v", result.Action)
	}
}

func TestAdaptiveStrategy_HighPressure(t *testing.T) {
	s := NewAdaptiveStrategy(1 * time.Second)
	event := newTestEvent("1")

	// Full buffer with high pressure
	buffer := BufferInfo{
		Name:          "test",
		Length:        10,
		Capacity:      10,
		PressureLevel: PressureHigh,
	}

	result := s.Apply(context.Background(), event, buffer)
	// High pressure should delegate to DropOldest
	if result.Action != ActionDropOldest {
		t.Errorf("expected ActionDropOldest under high pressure, got %v", result.Action)
	}
}

func TestAdaptiveStrategy_CriticalPressure(t *testing.T) {
	s := NewAdaptiveStrategy(1 * time.Second)
	event := newTestEvent("1")

	buffer := BufferInfo{
		Name:          "test",
		Length:        10,
		Capacity:      10,
		PressureLevel: PressureCritical,
	}

	result := s.Apply(context.Background(), event, buffer)
	// Critical should delegate to Reject
	if result.Action != ActionReject {
		t.Errorf("expected ActionReject under critical pressure, got %v", result.Action)
	}
}

func TestStrategy_Stats(t *testing.T) {
	s := NewRejectStrategy()
	event := newTestEvent("1")

	fullBuffer := BufferInfo{Name: "test", Length: 10, Capacity: 10}
	emptyBuffer := BufferInfo{Name: "test", Length: 5, Capacity: 10}

	s.Apply(context.Background(), event, fullBuffer)
	s.Apply(context.Background(), event, emptyBuffer)
	s.Apply(context.Background(), event, fullBuffer)

	stats := s.GetStats()
	if stats.Name != "reject" {
		t.Errorf("stats.Name = %q, want %q", stats.Name, "reject")
	}
	if stats.Activations != 3 {
		t.Errorf("stats.Activations = %d, want 3", stats.Activations)
	}
	if stats.EventsRejected != 2 {
		t.Errorf("stats.EventsRejected = %d, want 2", stats.EventsRejected)
	}
	if stats.EventsAccepted != 1 {
		t.Errorf("stats.EventsAccepted = %d, want 1", stats.EventsAccepted)
	}
}

func TestStrategy_Reset(t *testing.T) {
	s := NewDropNewestStrategy()
	event := newTestEvent("1")

	fullBuffer := BufferInfo{Name: "test", Length: 10, Capacity: 10}
	s.Apply(context.Background(), event, fullBuffer)

	stats := s.GetStats()
	if stats.Activations == 0 {
		t.Error("expected non-zero activations before reset")
	}

	s.Reset()
	stats = s.GetStats()
	if stats.Activations != 0 {
		t.Errorf("expected zero activations after reset, got %d", stats.Activations)
	}
}

func TestStrategy_ConcurrentAccess(t *testing.T) {
	s := NewDropOldestStrategy()
	event := newTestEvent("1")

	buffer := BufferInfo{Name: "test", Length: 10, Capacity: 10}

	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.Apply(context.Background(), event, buffer)
		}()
	}
	wg.Wait()

	stats := s.GetStats()
	if stats.Activations != 100 {
		t.Errorf("expected 100 activations, got %d", stats.Activations)
	}
}

func TestStrategyAction_String(t *testing.T) {
	tests := []struct {
		action   StrategyAction
		expected string
	}{
		{ActionAccept, "accept"},
		{ActionAcceptAfterWait, "accept_after_wait"},
		{ActionDropOldest, "drop_oldest"},
		{ActionDropNewest, "drop_newest"},
		{ActionReject, "reject"},
		{ActionThrottle, "throttle"},
		{ActionShed, "shed"},
		{StrategyAction(99), "unknown"},
	}

	for _, tt := range tests {
		if got := tt.action.String(); got != tt.expected {
			t.Errorf("StrategyAction(%d).String() = %q, want %q", int(tt.action), got, tt.expected)
		}
	}
}
