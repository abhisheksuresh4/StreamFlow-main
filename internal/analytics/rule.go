package analytics

import (
	"fmt"
	"streaming-platform-go/internal/models"
	"strings"
)

// RuleFilter defines which events match a rule.
type RuleFilter struct {
	EventTypes   []string                 `json:"event_types,omitempty" yaml:"event_types,omitempty"`
	StreamIDs    []string                 `json:"stream_ids,omitempty" yaml:"stream_ids,omitempty"`
	TypePrefix   string                   `json:"type_prefix,omitempty" yaml:"type_prefix,omitempty"`
	CustomFilter func(*models.Event) bool `json:"-" yaml:"-"`
}

// AggregatorConfig defines an aggregation to compute.
type AggregatorConfig struct {
	Name       string          `json:"name" yaml:"name"`
	Type       AggregationType `json:"type" yaml:"type"`
	Field      string          `json:"field,omitempty" yaml:"field,omitempty"`
	Percentile float64         `json:"percentile,omitempty" yaml:"percentile,omitempty"`
}

// Rule defines an analytics rule.
type Rule struct {
	Name        string             `json:"name"`
	Description string             `json:"description"`
	Enabled     bool               `json:"enabled"`
	Filter      RuleFilter         `json:"filter"`
	Windows     []WindowConfig     `json:"windows"`
	Aggregators []AggregatorConfig `json:"aggregators"`
	GroupBy     []Dimension        `json:"group_by"`
}

// Matches returns true if the event matches this rule's filter.
func (r *Rule) Matches(event *models.Event) bool {
	if !r.Enabled {
		return false
	}

	if r.Filter.TypePrefix != "" {
		if !strings.HasPrefix(event.Type, r.Filter.TypePrefix) {
			return false
		}
	}

	if len(r.Filter.EventTypes) > 0 {
		matched := false
		for _, t := range r.Filter.EventTypes {
			if event.Type == t {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}

	if len(r.Filter.StreamIDs) > 0 {
		matched := false
		for _, s := range r.Filter.StreamIDs {
			if event.StreamID == s {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}

	if r.Filter.CustomFilter != nil {
		if !r.Filter.CustomFilter(event) {
			return false
		}
	}

	return true
}

// Validate checks that the rule is properly configured.
func (r *Rule) Validate() error {
	if r.Name == "" {
		return fmt.Errorf("rule name is required")
	}
	if len(r.Windows) == 0 {
		return fmt.Errorf("at least one window is required")
	}
	if len(r.Aggregators) == 0 {
		return fmt.Errorf("at least one aggregator is required")
	}
	for _, w := range r.Windows {
		if w.Duration <= 0 {
			return fmt.Errorf("window duration must be positive")
		}
	}
	for _, a := range r.Aggregators {
		if a.Name == "" {
			return fmt.Errorf("aggregator name is required")
		}
		switch a.Type {
		case AggSum, AggAvg, AggMin, AggMax, AggDistinctCount, AggPercentile, AggStdDev, AggVariance:
			if a.Field == "" {
				return fmt.Errorf("aggregator %q requires a field", a.Name)
			}
		}
	}
	return nil
}

// RuleBuilder provides a fluent API for constructing rules.
type RuleBuilder struct {
	rule *Rule
}

// NewRule creates a new rule builder.
func NewRule(name string) *RuleBuilder {
	return &RuleBuilder{
		rule: &Rule{
			Name:    name,
			Enabled: true,
		},
	}
}

func (rb *RuleBuilder) Description(desc string) *RuleBuilder {
	rb.rule.Description = desc
	return rb
}

func (rb *RuleBuilder) FilterByType(types ...string) *RuleBuilder {
	rb.rule.Filter.EventTypes = types
	return rb
}

func (rb *RuleBuilder) FilterByStream(streams ...string) *RuleBuilder {
	rb.rule.Filter.StreamIDs = streams
	return rb
}

func (rb *RuleBuilder) FilterByTypePrefix(prefix string) *RuleBuilder {
	rb.rule.Filter.TypePrefix = prefix
	return rb
}

func (rb *RuleBuilder) AddWindow(config WindowConfig) *RuleBuilder {
	rb.rule.Windows = append(rb.rule.Windows, config)
	return rb
}

func (rb *RuleBuilder) AddAggregator(config AggregatorConfig) *RuleBuilder {
	rb.rule.Aggregators = append(rb.rule.Aggregators, config)
	return rb
}

func (rb *RuleBuilder) GroupBy(dimensions ...Dimension) *RuleBuilder {
	rb.rule.GroupBy = dimensions
	return rb
}

func (rb *RuleBuilder) Build() (*Rule, error) {
	if err := rb.rule.Validate(); err != nil {
		return nil, err
	}
	return rb.rule, nil
}
