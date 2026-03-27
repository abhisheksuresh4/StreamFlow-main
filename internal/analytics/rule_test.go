package analytics

import (
	"streaming-platform-go/internal/models"
	"testing"
	"time"
)

func TestRuleBuilder(t *testing.T) {
	rule, err := NewRule("test_rule").
		Description("Test rule").
		FilterByType("user.signup").
		AddWindow(WindowConfig{Name: "1m", Type: WindowSliding, Duration: time.Minute, BucketSize: 10 * time.Second}).
		AddAggregator(AggregatorConfig{Name: "count", Type: AggCount}).
		GroupBy(Dimension{Name: "type", Field: "type"}).
		Build()

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if rule.Name != "test_rule" {
		t.Errorf("expected name 'test_rule', got '%s'", rule.Name)
	}
	if rule.Description != "Test rule" {
		t.Errorf("expected description 'Test rule'")
	}
	if !rule.Enabled {
		t.Error("expected rule to be enabled by default")
	}
	if len(rule.Windows) != 1 {
		t.Errorf("expected 1 window, got %d", len(rule.Windows))
	}
	if len(rule.Aggregators) != 1 {
		t.Errorf("expected 1 aggregator, got %d", len(rule.Aggregators))
	}
	if len(rule.GroupBy) != 1 {
		t.Errorf("expected 1 group by, got %d", len(rule.GroupBy))
	}
}

func TestRule_Matches(t *testing.T) {
	rule := &Rule{
		Name:    "test",
		Enabled: true,
		Filter: RuleFilter{
			EventTypes: []string{"user.signup", "user.login"},
			StreamIDs:  []string{"users"},
		},
		Windows:     []WindowConfig{{Name: "1m", Duration: time.Minute}},
		Aggregators: []AggregatorConfig{{Name: "count", Type: AggCount}},
	}

	event := &models.Event{Type: "user.signup", StreamID: "users"}
	if !rule.Matches(event) {
		t.Error("expected match for matching event")
	}

	event2 := &models.Event{Type: "order.created", StreamID: "users"}
	if rule.Matches(event2) {
		t.Error("expected no match for wrong type")
	}

	event3 := &models.Event{Type: "user.signup", StreamID: "orders"}
	if rule.Matches(event3) {
		t.Error("expected no match for wrong stream")
	}
}

func TestRule_MatchesByType(t *testing.T) {
	rule := &Rule{
		Name:    "test",
		Enabled: true,
		Filter: RuleFilter{
			EventTypes: []string{"user.signup"},
		},
		Windows:     []WindowConfig{{Name: "1m", Duration: time.Minute}},
		Aggregators: []AggregatorConfig{{Name: "count", Type: AggCount}},
	}

	if !rule.Matches(&models.Event{Type: "user.signup", StreamID: "any"}) {
		t.Error("expected match")
	}
	if rule.Matches(&models.Event{Type: "user.login", StreamID: "any"}) {
		t.Error("expected no match")
	}
}

func TestRule_MatchesByStream(t *testing.T) {
	rule := &Rule{
		Name:    "test",
		Enabled: true,
		Filter: RuleFilter{
			StreamIDs: []string{"payments"},
		},
		Windows:     []WindowConfig{{Name: "1m", Duration: time.Minute}},
		Aggregators: []AggregatorConfig{{Name: "count", Type: AggCount}},
	}

	if !rule.Matches(&models.Event{Type: "any", StreamID: "payments"}) {
		t.Error("expected match")
	}
	if rule.Matches(&models.Event{Type: "any", StreamID: "users"}) {
		t.Error("expected no match")
	}
}

func TestRule_MatchesByPrefix(t *testing.T) {
	rule := &Rule{
		Name:    "test",
		Enabled: true,
		Filter: RuleFilter{
			TypePrefix: "order.",
		},
		Windows:     []WindowConfig{{Name: "1m", Duration: time.Minute}},
		Aggregators: []AggregatorConfig{{Name: "count", Type: AggCount}},
	}

	if !rule.Matches(&models.Event{Type: "order.created", StreamID: "s1"}) {
		t.Error("expected match for order.created")
	}
	if !rule.Matches(&models.Event{Type: "order.completed", StreamID: "s1"}) {
		t.Error("expected match for order.completed")
	}
	if rule.Matches(&models.Event{Type: "user.signup", StreamID: "s1"}) {
		t.Error("expected no match for user.signup")
	}
}

func TestRule_MatchesAll(t *testing.T) {
	rule := &Rule{
		Name:        "test",
		Enabled:     true,
		Filter:      RuleFilter{},
		Windows:     []WindowConfig{{Name: "1m", Duration: time.Minute}},
		Aggregators: []AggregatorConfig{{Name: "count", Type: AggCount}},
	}

	if !rule.Matches(&models.Event{Type: "anything", StreamID: "any"}) {
		t.Error("expected match for any event with empty filter")
	}
}

func TestRule_MatchesDisabled(t *testing.T) {
	rule := &Rule{
		Name:        "test",
		Enabled:     false,
		Filter:      RuleFilter{},
		Windows:     []WindowConfig{{Name: "1m", Duration: time.Minute}},
		Aggregators: []AggregatorConfig{{Name: "count", Type: AggCount}},
	}

	if rule.Matches(&models.Event{Type: "test", StreamID: "s1"}) {
		t.Error("disabled rule should not match")
	}
}

func TestRule_Validate(t *testing.T) {
	rule := &Rule{
		Name:        "valid",
		Enabled:     true,
		Windows:     []WindowConfig{{Name: "1m", Duration: time.Minute}},
		Aggregators: []AggregatorConfig{{Name: "count", Type: AggCount}},
	}
	if err := rule.Validate(); err != nil {
		t.Errorf("expected no error, got: %v", err)
	}
}

func TestRule_InvalidRule(t *testing.T) {
	tests := []struct {
		name string
		rule *Rule
	}{
		{"empty name", &Rule{Name: "", Windows: []WindowConfig{{Duration: time.Minute}}, Aggregators: []AggregatorConfig{{Name: "c", Type: AggCount}}}},
		{"no windows", &Rule{Name: "test", Windows: nil, Aggregators: []AggregatorConfig{{Name: "c", Type: AggCount}}}},
		{"no aggregators", &Rule{Name: "test", Windows: []WindowConfig{{Duration: time.Minute}}, Aggregators: nil}},
		{"zero duration", &Rule{Name: "test", Windows: []WindowConfig{{Duration: 0}}, Aggregators: []AggregatorConfig{{Name: "c", Type: AggCount}}}},
		{"sum without field", &Rule{Name: "test", Windows: []WindowConfig{{Duration: time.Minute}}, Aggregators: []AggregatorConfig{{Name: "s", Type: AggSum, Field: ""}}}},
		{"empty agg name", &Rule{Name: "test", Windows: []WindowConfig{{Duration: time.Minute}}, Aggregators: []AggregatorConfig{{Name: "", Type: AggCount}}}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.rule.Validate(); err == nil {
				t.Error("expected validation error")
			}
		})
	}
}

func TestRuleBuilder_InvalidBuild(t *testing.T) {
	_, err := NewRule("").
		AddWindow(WindowConfig{Duration: time.Minute}).
		AddAggregator(AggregatorConfig{Name: "count", Type: AggCount}).
		Build()

	if err == nil {
		t.Error("expected error for empty rule name")
	}
}
