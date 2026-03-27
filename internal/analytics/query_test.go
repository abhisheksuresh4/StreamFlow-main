// internal/analytics/query_test.go
package analytics

import (
	"streaming-platform-go/internal/models"
	"testing"
	"time"
)

func setupQueryTestStore() (*Store, *QueryEngine) {
	store := NewStore(&StoreConfig{
		MaxRules:           50,
		MaxGroupsPerRule:   100,
		MaxValuesPerBucket: 100,
	})

	rule, _ := NewRule("test_rule").
		Description("Test").
		FilterByTypePrefix("test.").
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

	store.AddRule(rule)

	// Inject test events
	for i := 0; i < 20; i++ {
		store.ProcessEvent(&models.Event{
			ID:        "e1",
			Type:      "test.signup",
			StreamID:  "users",
			Timestamp: time.Now(),
			Payload:   map[string]interface{}{"amount": float64(10 + i)},
		})
	}
	for i := 0; i < 10; i++ {
		store.ProcessEvent(&models.Event{
			ID:        "e2",
			Type:      "test.login",
			StreamID:  "users",
			Timestamp: time.Now(),
			Payload:   map[string]interface{}{"amount": float64(5)},
		})
	}

	qe := NewQueryEngine(store)
	return store, qe
}

func TestQueryEngine_GetMetric(t *testing.T) {
	_, qe := setupQueryTestStore()

	result, err := qe.GetMetric("test_rule", "1m")
	if err != nil {
		t.Fatalf("GetMetric failed: %v", err)
	}
	if result.Count < 30 {
		t.Errorf("Count = %d, want >= 30", result.Count)
	}
}

func TestQueryEngine_GetGroupMetrics(t *testing.T) {
	_, qe := setupQueryTestStore()

	groups, err := qe.GetGroupMetrics("test_rule", "1m")
	if err != nil {
		t.Fatalf("GetGroupMetrics failed: %v", err)
	}
	if len(groups) < 2 {
		t.Errorf("groups = %d, want >= 2", len(groups))
	}
}

func TestQueryEngine_GetTimeSeries(t *testing.T) {
	_, qe := setupQueryTestStore()

	points, err := qe.GetTimeSeries("test_rule", "1m", 10)
	if err != nil {
		t.Fatalf("GetTimeSeries failed: %v", err)
	}
	if len(points) == 0 {
		t.Error("expected at least one time series point")
	}
}

func TestQueryEngine_GetTopN(t *testing.T) {
	_, qe := setupQueryTestStore()

	results, err := qe.GetTopN("test_rule", "1m", "event_type", 5, AggCount)
	if err != nil {
		t.Fatalf("GetTopN failed: %v", err)
	}
	if len(results) == 0 {
		t.Error("expected top-N results")
	}
	// First result should have highest count
	if len(results) > 1 && results[0].Value < results[1].Value {
		t.Error("expected results sorted descending by value")
	}
	// Check rank is set
	for i, r := range results {
		if r.Rank != i+1 {
			t.Errorf("result[%d].Rank = %d, want %d", i, r.Rank, i+1)
		}
	}
}

func TestQueryEngine_Execute(t *testing.T) {
	_, qe := setupQueryTestStore()

	result, err := qe.Execute(Query{
		RuleName:   "test_rule",
		WindowName: "1m",
		Metric:     AggCount,
	})
	if err != nil {
		t.Fatalf("Execute failed: %v", err)
	}
	if len(result.Results) == 0 {
		t.Error("expected results")
	}
	if result.ExecutionTime < 0 {
		t.Error("expected non-negative execution time")
	}
}

func TestQueryEngine_InvalidQuery(t *testing.T) {
	_, qe := setupQueryTestStore()

	// Missing rule name
	_, err := qe.Execute(Query{WindowName: "1m"})
	if err != models.ErrInvalidQuery {
		t.Errorf("expected ErrInvalidQuery, got %v", err)
	}

	// Missing window name
	_, err = qe.Execute(Query{RuleName: "test_rule"})
	if err != models.ErrInvalidQuery {
		t.Errorf("expected ErrInvalidQuery, got %v", err)
	}
}

func TestQueryEngine_RuleNotFound(t *testing.T) {
	_, qe := setupQueryTestStore()

	_, err := qe.GetMetric("nonexistent", "1m")
	if err != models.ErrRuleNotFound {
		t.Errorf("expected ErrRuleNotFound, got %v", err)
	}
}

func TestQueryEngine_WindowNotFound(t *testing.T) {
	_, qe := setupQueryTestStore()

	_, err := qe.GetMetric("test_rule", "nonexistent")
	if err != models.ErrWindowNotFound {
		t.Errorf("expected ErrWindowNotFound, got %v", err)
	}
}

func TestQueryEngine_ListRules(t *testing.T) {
	_, qe := setupQueryTestStore()

	rules := qe.ListRules()
	if len(rules) != 1 {
		t.Errorf("ListRules = %d, want 1", len(rules))
	}
	if rules[0] != "test_rule" {
		t.Errorf("rules[0] = %q, want %q", rules[0], "test_rule")
	}
}

func TestQueryEngine_ListWindows(t *testing.T) {
	_, qe := setupQueryTestStore()

	windows, err := qe.ListWindows("test_rule")
	if err != nil {
		t.Fatalf("ListWindows failed: %v", err)
	}
	if len(windows) != 1 {
		t.Errorf("ListWindows = %d, want 1", len(windows))
	}

	_, err = qe.ListWindows("nonexistent")
	if err != models.ErrRuleNotFound {
		t.Errorf("expected ErrRuleNotFound, got %v", err)
	}
}
