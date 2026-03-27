// internal/analytics/engine_test.go
package analytics

import (
	"context"
	"streaming-platform-go/internal/models"
	"testing"
	"time"
)

func defaultEngineConfig() *EngineConfig {
	return &EngineConfig{
		Enabled: true,
		StoreConfig: StoreConfig{
			MaxRules:           50,
			MaxGroupsPerRule:   100,
			MaxValuesPerBucket: 100,
			ExpirationInterval: 10 * time.Second,
		},
		ExpirationInterval: 100 * time.Millisecond,
	}
}

func testRule() *Rule {
	r, _ := NewRule("test_rule").
		Description("Test rule").
		FilterByTypePrefix("test.").
		AddWindow(WindowConfig{
			Name:       "1m",
			Type:       WindowSliding,
			Duration:   1 * time.Minute,
			BucketSize: 10 * time.Second,
		}).
		AddAggregator(AggregatorConfig{Name: "count", Type: AggCount}).
		AddAggregator(AggregatorConfig{Name: "rate", Type: AggRate}).
		GroupBy(Dimension{Name: "event_type", Field: "type"}).
		Build()
	return r
}

func testEvent(eventType, streamID string) *models.Event {
	return &models.Event{
		ID:        "evt-1",
		Type:      eventType,
		StreamID:  streamID,
		Timestamp: time.Now(),
		Payload:   map[string]interface{}{"key": "value", "amount": 42.5},
	}
}

func TestNewEngine(t *testing.T) {
	e := NewEngine(defaultEngineConfig())
	if e == nil {
		t.Fatal("expected non-nil engine")
	}
	if e.store == nil {
		t.Error("expected store to be set")
	}
	if e.IsRunning() {
		t.Error("expected engine to not be running initially")
	}
}

func TestEngine_Start(t *testing.T) {
	e := NewEngine(defaultEngineConfig())
	err := e.Start()
	if err != nil {
		t.Fatalf("Start() failed: %v", err)
	}
	if !e.IsRunning() {
		t.Error("expected engine to be running")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	e.Stop(ctx)
}

func TestEngine_Stop(t *testing.T) {
	e := NewEngine(defaultEngineConfig())
	e.Start()

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	err := e.Stop(ctx)
	if err != nil {
		t.Fatalf("Stop() failed: %v", err)
	}
	if e.IsRunning() {
		t.Error("expected engine to be stopped")
	}
}

func TestEngine_AddInputChannel(t *testing.T) {
	e := NewEngine(defaultEngineConfig())
	ch := make(chan *models.Event, 10)
	e.AddInputChannel("test-stream", ch)

	e.mu.RLock()
	_, ok := e.inputChans["test-stream"]
	e.mu.RUnlock()

	if !ok {
		t.Error("expected input channel to be registered")
	}
}

func TestEngine_ProcessEvents(t *testing.T) {
	cfg := defaultEngineConfig()
	e := NewEngine(cfg)

	rule := testRule()
	e.AddRule(rule)

	ch := make(chan *models.Event, 100)
	e.AddInputChannel("test-stream", ch)
	e.Start()

	// Send events
	for i := 0; i < 10; i++ {
		ch <- testEvent("test.login", "test-stream")
	}

	// Wait for processing
	time.Sleep(100 * time.Millisecond)

	stats := e.GetStats()
	if stats.EventsReceived < 10 {
		t.Errorf("EventsReceived = %d, want >= 10", stats.EventsReceived)
	}
	if stats.EventsProcessed < 10 {
		t.Errorf("EventsProcessed = %d, want >= 10", stats.EventsProcessed)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	e.Stop(ctx)
}

func TestEngine_MultipleRules(t *testing.T) {
	cfg := defaultEngineConfig()
	e := NewEngine(cfg)

	rule1 := testRule()
	rule2, _ := NewRule("rule2").
		FilterByTypePrefix("order.").
		AddWindow(WindowConfig{
			Name:       "5m",
			Type:       WindowSliding,
			Duration:   5 * time.Minute,
			BucketSize: 30 * time.Second,
		}).
		AddAggregator(AggregatorConfig{Name: "count", Type: AggCount}).
		Build()

	e.AddRule(rule1)
	e.AddRule(rule2)

	stats := e.GetStats()
	if stats.StoreStats.RuleCount != 2 {
		t.Errorf("RuleCount = %d, want 2", stats.StoreStats.RuleCount)
	}
}

func TestEngine_Expiration(t *testing.T) {
	cfg := defaultEngineConfig()
	cfg.ExpirationInterval = 50 * time.Millisecond
	e := NewEngine(cfg)

	rule := testRule()
	e.AddRule(rule)

	ch := make(chan *models.Event, 10)
	e.AddInputChannel("test", ch)
	e.Start()

	ch <- testEvent("test.event", "test")
	time.Sleep(200 * time.Millisecond)

	// Expiration loop should have run at least once
	if !e.IsRunning() {
		t.Error("expected engine still running")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	e.Stop(ctx)
}

func TestEngine_Stats(t *testing.T) {
	cfg := defaultEngineConfig()
	e := NewEngine(cfg)
	e.AddRule(testRule())
	e.Start()

	stats := e.GetStats()
	if !stats.Running {
		t.Error("expected running = true")
	}
	if !stats.Enabled {
		t.Error("expected enabled = true")
	}
	if stats.StoreStats.RuleCount != 1 {
		t.Errorf("RuleCount = %d, want 1", stats.StoreStats.RuleCount)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	e.Stop(ctx)
}

func TestEngine_Disabled(t *testing.T) {
	cfg := defaultEngineConfig()
	cfg.Enabled = false
	e := NewEngine(cfg)

	err := e.Start()
	if err != nil {
		t.Fatalf("Start() should succeed when disabled: %v", err)
	}
	if e.IsRunning() {
		t.Error("disabled engine should not be running")
	}
}

func TestEngine_Integration(t *testing.T) {
	cfg := defaultEngineConfig()
	cfg.ExpirationInterval = 50 * time.Millisecond
	e := NewEngine(cfg)

	// Add rule
	rule, _ := NewRule("integration_test").
		FilterByTypePrefix("user.").
		AddWindow(WindowConfig{
			Name:       "1m",
			Type:       WindowSliding,
			Duration:   1 * time.Minute,
			BucketSize: 10 * time.Second,
		}).
		AddAggregator(AggregatorConfig{Name: "count", Type: AggCount}).
		AddAggregator(AggregatorConfig{Name: "sum", Type: AggSum, Field: "payload.amount"}).
		GroupBy(Dimension{Name: "event_type", Field: "type"}).
		Build()

	e.AddRule(rule)

	ch := make(chan *models.Event, 100)
	e.AddInputChannel("users", ch)
	e.Start()

	// Produce events
	for i := 0; i < 20; i++ {
		ch <- testEvent("user.signup", "users")
	}
	for i := 0; i < 10; i++ {
		ch <- testEvent("user.login", "users")
	}

	time.Sleep(150 * time.Millisecond)

	// Query results
	result, err := e.GetStore().GetWindowResult("integration_test", "1m")
	if err != nil {
		t.Fatalf("GetWindowResult failed: %v", err)
	}
	if result.Count < 30 {
		t.Errorf("Count = %d, want >= 30", result.Count)
	}

	groups, err := e.GetStore().GetGroupResults("integration_test", "1m")
	if err != nil {
		t.Fatalf("GetGroupResults failed: %v", err)
	}
	if len(groups) < 2 {
		t.Errorf("Groups = %d, want >= 2", len(groups))
	}

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	e.Stop(ctx)
}
