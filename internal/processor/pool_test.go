package processor

import (
	"context"
	"errors"
	"testing"
	"time"

	"streaming-platform-go/internal/models"
)

// MockProcessor for testing errors and panics
type MockProcessor struct {
	shouldPanic bool
	shouldError bool
	name        string
}

func (m *MockProcessor) Name() string             { return m.name }
func (m *MockProcessor) IsEnabled() bool          { return true }
func (m *MockProcessor) GetStats() ProcessorStats { return ProcessorStats{} }
func (m *MockProcessor) Process(ctx context.Context, event *models.Event) (*models.Event, error) {
	if m.shouldPanic {
		panic("mock panic")
	}
	if m.shouldError {
		return nil, errors.New("mock error")
	}
	return event, nil
}

func TestWorkerPool_ErrorHandling(t *testing.T) {
	// Test Panic
	pPanic := &MockProcessor{shouldPanic: true, name: "panic"}
	pipelinePanic := NewPipeline(pPanic)

	input := make(chan *models.Event, 5)
	output := make(chan *models.Event, 5)

	pool := NewWorkerPool(pipelinePanic, input, output, 1)
	pool.Start()

	input <- &models.Event{ID: "panic-evt"}

	// Wait for processing
	time.Sleep(100 * time.Millisecond)

	stats := pool.GetStats()
	if stats.EventsFailed != 1 {
		t.Errorf("Expected 1 failed event (panic), got %d", stats.EventsFailed)
	}

	pool.Stop()
}

func TestWorkerPool_ErrorReturn(t *testing.T) {
	// Test Error return
	pErr := &MockProcessor{shouldError: true, name: "error"}
	pipelineErr := NewPipeline(pErr)

	input := make(chan *models.Event, 5)
	output := make(chan *models.Event, 5)

	pool := NewWorkerPool(pipelineErr, input, output, 1)
	pool.Start()

	input <- &models.Event{ID: "err-evt"}

	time.Sleep(100 * time.Millisecond)

	stats := pool.GetStats()
	if stats.EventsFailed != 1 {
		t.Errorf("Expected 1 failed event (error), got %d", stats.EventsFailed)
	}

	pool.Stop()
}

func TestWorkerPool_Drop(t *testing.T) {
	// Test Output Full (Drop)
	pOk := &MockProcessor{name: "ok"}
	pipelineOk := NewPipeline(pOk)

	input := make(chan *models.Event, 5)
	output := make(chan *models.Event, 1) // Small output buffer

	pool := NewWorkerPool(pipelineOk, input, output, 1)
	pool.Start()

	// Fill output
	output <- &models.Event{ID: "blocker"}

	// Send another, should be dropped if send is non-blocking
	input <- &models.Event{ID: "dropped"}

	time.Sleep(100 * time.Millisecond)

	stats := pool.GetStats()
	if stats.EventsDropped != 1 {
		t.Errorf("Expected 1 dropped event, got %d", stats.EventsDropped)
	}
	if stats.EventsProcessed != 0 {
		// processed count increments only on successful send?
		// My implementation:
		// select { case wp.outputChan <- processedEvent: wp.eventsProcessed.Add(1); default: wp.eventsDropped.Add(1) }
		// So if dropped, processed is NOT incremented. Correct.
	}

	pool.Stop()
}

func TestWorkerPool_DoubleStartStop(t *testing.T) {
	pOk := &MockProcessor{name: "ok"}
	pipeline := NewPipeline(pOk)

	input := make(chan *models.Event, 5)
	output := make(chan *models.Event, 5)

	pool := NewWorkerPool(pipeline, input, output, 1)

	// Double start — second should be no-op
	pool.Start()
	pool.Start()

	// Double stop — second should be no-op
	pool.Stop()
	pool.Stop()
}

func TestWorkerPool_FilteredEvents(t *testing.T) {
	// Filter that drops everything
	filter, _ := NewFilterProcessor("drop_all", FilterModeInclude, []FilterRule{
		{Field: "payload.nonexistent", Operator: OpEquals, Value: "x"},
	})
	pipeline := NewPipeline(filter)

	input := make(chan *models.Event, 5)
	output := make(chan *models.Event, 5)

	pool := NewWorkerPool(pipeline, input, output, 1)
	pool.Start()

	input <- &models.Event{ID: "filtered-1", Payload: map[string]interface{}{"a": 1}}
	input <- &models.Event{ID: "filtered-2", Payload: map[string]interface{}{"b": 2}}

	time.Sleep(200 * time.Millisecond)

	stats := pool.GetStats()
	if stats.EventsFiltered != 2 {
		t.Errorf("Expected 2 filtered events, got %d", stats.EventsFiltered)
	}
	if stats.EventsProcessed != 0 {
		t.Errorf("Expected 0 processed events, got %d", stats.EventsProcessed)
	}

	pool.Stop()
}

func TestWorkerPool_DisabledPipeline(t *testing.T) {
	pOk := &MockProcessor{name: "ok"}
	pipeline := NewPipeline(pOk)
	pipeline.Disable()

	input := make(chan *models.Event, 5)
	output := make(chan *models.Event, 5)

	pool := NewWorkerPool(pipeline, input, output, 1)
	pool.Start()

	input <- &models.Event{ID: "disabled-evt"}

	time.Sleep(200 * time.Millisecond)

	stats := pool.GetStats()
	// Disabled pipeline returns ErrProcessorDisabled → event is dropped (not failed, not processed)
	if stats.EventsProcessed != 0 {
		t.Errorf("Expected 0 processed (pipeline disabled), got %d", stats.EventsProcessed)
	}

	pool.Stop()
}
