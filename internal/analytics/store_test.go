package analytics

import (
	"streaming-platform-go/internal/models"
	"sync"
	"testing"
	"time"
)

func TestNewStore(t *testing.T) {
	s := NewStore(&StoreConfig{})
	if s == nil {
		t.Fatal("expected non-nil store")
	}
	stats := s.GetStats()
	if stats.RuleCount != 0 {
		t.Errorf("expected 0 rules, got %d", stats.RuleCount)
	}
}

func TestStore_AddRule(t *testing.T) {
	s := NewStore(&StoreConfig{})

	rule, _ := NewRule("test_rule").
		AddWindow(WindowConfig{Name: "1m", Type: WindowSliding, Duration: time.Minute, BucketSize: 10 * time.Second}).
		AddAggregator(AggregatorConfig{Name: "count", Type: AggCount}).
		Build()

	err := s.AddRule(rule)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	stats := s.GetStats()
	if stats.RuleCount != 1 {
		t.Errorf("expected 1 rule, got %d", stats.RuleCount)
	}
}

func TestStore_AddRule_Duplicate(t *testing.T) {
	s := NewStore(&StoreConfig{})

	rule, _ := NewRule("test").
		AddWindow(WindowConfig{Name: "1m", Type: WindowSliding, Duration: time.Minute}).
		AddAggregator(AggregatorConfig{Name: "count", Type: AggCount}).
		Build()

	s.AddRule(rule)
	err := s.AddRule(rule)
	if err != models.ErrRuleAlreadyExists {
		t.Errorf("expected ErrRuleAlreadyExists, got %v", err)
	}
}

func TestStore_RemoveRule(t *testing.T) {
	s := NewStore(&StoreConfig{})

	rule, _ := NewRule("test").
		AddWindow(WindowConfig{Name: "1m", Type: WindowSliding, Duration: time.Minute}).
		AddAggregator(AggregatorConfig{Name: "count", Type: AggCount}).
		Build()

	s.AddRule(rule)

	err := s.RemoveRule("test")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	stats := s.GetStats()
	if stats.RuleCount != 0 {
		t.Errorf("expected 0 rules after remove, got %d", stats.RuleCount)
	}
}

func TestStore_RemoveRule_NotFound(t *testing.T) {
	s := NewStore(&StoreConfig{})
	err := s.RemoveRule("nonexistent")
	if err != models.ErrRuleNotFound {
		t.Errorf("expected ErrRuleNotFound, got %v", err)
	}
}

func TestStore_ProcessEvent(t *testing.T) {
	s := NewStore(&StoreConfig{})

	rule, _ := NewRule("all_events").
		AddWindow(WindowConfig{Name: "1m", Type: WindowSliding, Duration: time.Minute, BucketSize: 10 * time.Second}).
		AddAggregator(AggregatorConfig{Name: "count", Type: AggCount}).
		Build()
	s.AddRule(rule)

	event := &models.Event{
		ID:        "1",
		Type:      "test",
		StreamID:  "s1",
		Timestamp: time.Now(),
		Payload:   map[string]interface{}{"x": 1},
	}

	s.ProcessEvent(event)
	s.ProcessEvent(event)
	s.ProcessEvent(event)

	result, err := s.GetWindowResult("all_events", "1m")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.Count != 3 {
		t.Errorf("expected count 3, got %d", result.Count)
	}
}

func TestStore_GetWindowResult(t *testing.T) {
	s := NewStore(&StoreConfig{})

	rule, _ := NewRule("test").
		AddWindow(WindowConfig{Name: "1m", Type: WindowSliding, Duration: time.Minute, BucketSize: 10 * time.Second}).
		AddAggregator(AggregatorConfig{Name: "total", Type: AggSum, Field: "payload.amount"}).
		Build()
	s.AddRule(rule)

	event := &models.Event{
		Type:     "order",
		StreamID: "orders",
		Payload:  map[string]interface{}{"amount": 100.0},
	}
	s.ProcessEvent(event)
	s.ProcessEvent(event)

	result, err := s.GetWindowResult("test", "1m")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.Sum != 200.0 {
		t.Errorf("expected sum 200, got %f", result.Sum)
	}
}

func TestStore_GetGroupResults(t *testing.T) {
	s := NewStore(&StoreConfig{})

	rule, _ := NewRule("grouped").
		AddWindow(WindowConfig{Name: "1m", Type: WindowSliding, Duration: time.Minute, BucketSize: 10 * time.Second}).
		AddAggregator(AggregatorConfig{Name: "count", Type: AggCount}).
		GroupBy(Dimension{Name: "event_type", Field: "type"}).
		Build()
	s.AddRule(rule)

	s.ProcessEvent(&models.Event{Type: "user.signup", StreamID: "s1", Payload: map[string]interface{}{"x": 1}})
	s.ProcessEvent(&models.Event{Type: "user.signup", StreamID: "s1", Payload: map[string]interface{}{"x": 1}})
	s.ProcessEvent(&models.Event{Type: "user.login", StreamID: "s1", Payload: map[string]interface{}{"x": 1}})

	groups, err := s.GetGroupResults("grouped", "1m")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(groups) != 2 {
		t.Errorf("expected 2 groups, got %d", len(groups))
	}
}

func TestStore_GetTimeSeries(t *testing.T) {
	s := NewStore(&StoreConfig{})

	rule, _ := NewRule("ts_test").
		AddWindow(WindowConfig{Name: "1m", Type: WindowSliding, Duration: time.Minute, BucketSize: 10 * time.Second}).
		AddAggregator(AggregatorConfig{Name: "count", Type: AggCount}).
		Build()
	s.AddRule(rule)

	event := &models.Event{Type: "test", StreamID: "s1", Payload: map[string]interface{}{"x": 1}}
	s.ProcessEvent(event)

	points, err := s.GetTimeSeries("ts_test", "1m", 10)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(points) == 0 {
		t.Error("expected at least 1 time series point")
	}
}

func TestStore_ExpireOldData(t *testing.T) {
	s := NewStore(&StoreConfig{})

	rule, _ := NewRule("expire_test").
		AddWindow(WindowConfig{Name: "1m", Type: WindowSliding, Duration: time.Minute, BucketSize: 10 * time.Second}).
		AddAggregator(AggregatorConfig{Name: "count", Type: AggCount}).
		Build()
	s.AddRule(rule)

	event := &models.Event{Type: "test", StreamID: "s1", Payload: map[string]interface{}{"x": 1}}
	s.ProcessEvent(event)

	s.ExpireOldData(time.Now().Add(2 * time.Minute))

	result, _ := s.GetWindowResult("expire_test", "1m")
	if result.Count != 0 {
		t.Errorf("expected count 0 after expire, got %d", result.Count)
	}
}

func TestStore_MaxRules(t *testing.T) {
	s := NewStore(&StoreConfig{MaxRules: 2})

	for i := 0; i < 2; i++ {
		rule, _ := NewRule("rule_" + string(rune('a'+i))).
			AddWindow(WindowConfig{Name: "1m", Type: WindowSliding, Duration: time.Minute}).
			AddAggregator(AggregatorConfig{Name: "count", Type: AggCount}).
			Build()
		if err := s.AddRule(rule); err != nil {
			t.Fatalf("unexpected error adding rule %d: %v", i, err)
		}
	}

	rule, _ := NewRule("rule_overflow").
		AddWindow(WindowConfig{Name: "1m", Type: WindowSliding, Duration: time.Minute}).
		AddAggregator(AggregatorConfig{Name: "count", Type: AggCount}).
		Build()
	err := s.AddRule(rule)
	if err != models.ErrMaxRulesReached {
		t.Errorf("expected ErrMaxRulesReached, got %v", err)
	}
}

func TestStore_Stats(t *testing.T) {
	s := NewStore(&StoreConfig{})

	rule, _ := NewRule("stats_test").
		AddWindow(WindowConfig{Name: "1m", Type: WindowSliding, Duration: time.Minute}).
		AddAggregator(AggregatorConfig{Name: "count", Type: AggCount}).
		Build()
	s.AddRule(rule)

	event := &models.Event{Type: "test", StreamID: "s1", Payload: map[string]interface{}{"x": 1}}
	s.ProcessEvent(event)
	s.ProcessEvent(event)

	stats := s.GetStats()
	if stats.RuleCount != 1 {
		t.Errorf("expected 1 rule, got %d", stats.RuleCount)
	}
	if stats.WindowCount != 1 {
		t.Errorf("expected 1 window, got %d", stats.WindowCount)
	}
	if stats.EventsProcessed != 2 {
		t.Errorf("expected 2 events processed, got %d", stats.EventsProcessed)
	}
	if stats.EventsMatched != 2 {
		t.Errorf("expected 2 events matched, got %d", stats.EventsMatched)
	}
}

func TestStore_ConcurrentAccess(t *testing.T) {
	s := NewStore(&StoreConfig{})

	rule, _ := NewRule("concurrent_test").
		AddWindow(WindowConfig{Name: "1m", Type: WindowSliding, Duration: time.Minute, BucketSize: 10 * time.Second}).
		AddAggregator(AggregatorConfig{Name: "count", Type: AggCount}).
		Build()
	s.AddRule(rule)

	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			event := &models.Event{Type: "test", StreamID: "s1", Payload: map[string]interface{}{"x": 1}}
			for j := 0; j < 20; j++ {
				s.ProcessEvent(event)
			}
		}()
	}
	wg.Wait()

	result, _ := s.GetWindowResult("concurrent_test", "1m")
	if result.Count != 1000 {
		t.Errorf("expected count 1000, got %d", result.Count)
	}
}

func TestStore_GetAllResults(t *testing.T) {
	s := NewStore(&StoreConfig{})

	rule1, _ := NewRule("rule1").
		AddWindow(WindowConfig{Name: "1m", Type: WindowSliding, Duration: time.Minute}).
		AddAggregator(AggregatorConfig{Name: "count", Type: AggCount}).
		Build()
	rule2, _ := NewRule("rule2").
		AddWindow(WindowConfig{Name: "5m", Type: WindowSliding, Duration: 5 * time.Minute}).
		AddAggregator(AggregatorConfig{Name: "count", Type: AggCount}).
		Build()
	s.AddRule(rule1)
	s.AddRule(rule2)

	event := &models.Event{Type: "test", StreamID: "s1", Payload: map[string]interface{}{"x": 1}}
	s.ProcessEvent(event)

	results := s.GetAllResults()
	if len(results) != 2 {
		t.Errorf("expected 2 rule results, got %d", len(results))
	}
}
