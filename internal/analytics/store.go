package analytics

import (
	"streaming-platform-go/internal/models"
	"sync"
	"sync/atomic"
	"time"
)

// StoreConfig configures the analytics store.
type StoreConfig struct {
	MaxRules           int           `yaml:"max_rules"`
	MaxGroupsPerRule   int           `yaml:"max_groups_per_rule"`
	MaxValuesPerBucket int           `yaml:"max_values_per_bucket"`
	ExpirationInterval time.Duration `yaml:"expiration_interval"`
}

// StoreStats holds store statistics.
type StoreStats struct {
	RuleCount       int   `json:"rule_count"`
	WindowCount     int   `json:"window_count"`
	EventsProcessed int64 `json:"events_processed"`
	EventsMatched   int64 `json:"events_matched"`
	BucketsActive   int   `json:"buckets_active"`
	BucketsExpired  int64 `json:"buckets_expired"`
	GroupsActive    int   `json:"groups_active"`
}

// Store manages all analytics windows and their data.
type Store struct {
	rules           map[string]*Rule
	windows         map[string]map[string]Window // rule name → window name → window
	groupers        map[string]*Grouper
	aggregators     map[string][]Aggregator
	config          *StoreConfig
	mu              sync.RWMutex
	eventsProcessed int64
	eventsMatched   int64
	bucketsExpired  int64
}

// NewStore creates a new analytics store.
func NewStore(config *StoreConfig) *Store {
	if config.MaxRules <= 0 {
		config.MaxRules = 50
	}
	if config.MaxGroupsPerRule <= 0 {
		config.MaxGroupsPerRule = 1000
	}
	if config.MaxValuesPerBucket <= 0 {
		config.MaxValuesPerBucket = 1000
	}
	if config.ExpirationInterval <= 0 {
		config.ExpirationInterval = 10 * time.Second
	}
	return &Store{
		rules:       make(map[string]*Rule),
		windows:     make(map[string]map[string]Window),
		groupers:    make(map[string]*Grouper),
		aggregators: make(map[string][]Aggregator),
		config:      config,
	}
}

// AddRule registers a new analytics rule and creates its windows.
func (s *Store) AddRule(rule *Rule) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(s.rules) >= s.config.MaxRules {
		return models.ErrMaxRulesReached
	}
	if _, exists := s.rules[rule.Name]; exists {
		return models.ErrRuleAlreadyExists
	}

	if err := rule.Validate(); err != nil {
		return err
	}

	s.rules[rule.Name] = rule

	// Create grouper if group-by is configured
	var grouper *Grouper
	if len(rule.GroupBy) > 0 {
		grouper = NewGrouper(rule.GroupBy)
		s.groupers[rule.Name] = grouper
	}

	// Create aggregators
	aggs := make([]Aggregator, 0, len(rule.Aggregators))
	for _, ac := range rule.Aggregators {
		agg := createAggregator(ac)
		if agg != nil {
			aggs = append(aggs, agg)
		}
	}
	s.aggregators[rule.Name] = aggs

	// Create windows
	s.windows[rule.Name] = make(map[string]Window)
	for _, wc := range rule.Windows {
		wc.MaxGroups = s.config.MaxGroupsPerRule
		wc.MaxValuesPerBucket = s.config.MaxValuesPerBucket
		w := createWindow(wc, grouper)
		if w != nil {
			s.windows[rule.Name][wc.Name] = w
		}
	}

	return nil
}

// RemoveRule removes an analytics rule and its windows.
func (s *Store) RemoveRule(name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.rules[name]; !exists {
		return models.ErrRuleNotFound
	}

	delete(s.rules, name)
	delete(s.windows, name)
	delete(s.groupers, name)
	delete(s.aggregators, name)
	return nil
}

// GetRule returns a rule by name.
func (s *Store) GetRule(name string) (*Rule, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	rule, ok := s.rules[name]
	if !ok {
		return nil, models.ErrRuleNotFound
	}
	return rule, nil
}

// GetRules returns all rules.
func (s *Store) GetRules() []*Rule {
	s.mu.RLock()
	defer s.mu.RUnlock()

	rules := make([]*Rule, 0, len(s.rules))
	for _, r := range s.rules {
		rules = append(rules, r)
	}
	return rules
}

// ProcessEvent processes an event against all matching rules.
func (s *Store) ProcessEvent(event *models.Event) {
	atomic.AddInt64(&s.eventsProcessed, 1)

	s.mu.RLock()
	defer s.mu.RUnlock()

	for name, rule := range s.rules {
		if rule.Matches(event) {
			atomic.AddInt64(&s.eventsMatched, 1)
			s.processEventForRule(event, name)
		}
	}
}

// GetWindowResult returns the result for a specific rule's window.
func (s *Store) GetWindowResult(ruleName, windowName string) (WindowResult, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	windows, ok := s.windows[ruleName]
	if !ok {
		return WindowResult{}, models.ErrRuleNotFound
	}
	w, ok := windows[windowName]
	if !ok {
		return WindowResult{}, models.ErrWindowNotFound
	}
	return w.GetResult(), nil
}

// GetGroupResults returns grouped results for a specific rule's window.
func (s *Store) GetGroupResults(ruleName, windowName string) (map[string]WindowResult, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	windows, ok := s.windows[ruleName]
	if !ok {
		return nil, models.ErrRuleNotFound
	}
	w, ok := windows[windowName]
	if !ok {
		return nil, models.ErrWindowNotFound
	}
	return w.GetAllGroupResults(), nil
}

// GetTimeSeries returns time series data for a specific rule's window.
func (s *Store) GetTimeSeries(ruleName, windowName string, steps int) ([]TimeSeriesPoint, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	windows, ok := s.windows[ruleName]
	if !ok {
		return nil, models.ErrRuleNotFound
	}
	w, ok := windows[windowName]
	if !ok {
		return nil, models.ErrWindowNotFound
	}
	return w.GetTimeSeries(steps), nil
}

// GetAllResults returns all results across all rules and windows.
func (s *Store) GetAllResults() map[string]map[string]WindowResult {
	s.mu.RLock()
	defer s.mu.RUnlock()

	results := make(map[string]map[string]WindowResult)
	for ruleName, windows := range s.windows {
		results[ruleName] = make(map[string]WindowResult)
		for windowName, w := range windows {
			results[ruleName][windowName] = w.GetResult()
		}
	}
	return results
}

// ExpireOldData removes expired data from all windows.
func (s *Store) ExpireOldData(now time.Time) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	for _, windows := range s.windows {
		for _, w := range windows {
			w.Expire(now)
		}
	}
}

// Reset clears all data from all windows.
func (s *Store) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, windows := range s.windows {
		for _, w := range windows {
			w.Reset()
		}
	}
	atomic.StoreInt64(&s.eventsProcessed, 0)
	atomic.StoreInt64(&s.eventsMatched, 0)
	atomic.StoreInt64(&s.bucketsExpired, 0)
}

// GetStats returns store statistics.
func (s *Store) GetStats() StoreStats {
	s.mu.RLock()
	defer s.mu.RUnlock()

	windowCount := 0
	groupsActive := 0
	for _, windows := range s.windows {
		windowCount += len(windows)
		for _, w := range windows {
			groupsActive += len(w.GetAllGroupResults())
		}
	}

	return StoreStats{
		RuleCount:       len(s.rules),
		WindowCount:     windowCount,
		EventsProcessed: atomic.LoadInt64(&s.eventsProcessed),
		EventsMatched:   atomic.LoadInt64(&s.eventsMatched),
		BucketsExpired:  atomic.LoadInt64(&s.bucketsExpired),
		GroupsActive:    groupsActive,
	}
}

func (s *Store) processEventForRule(event *models.Event, ruleName string) {
	aggs := s.aggregators[ruleName]
	windows := s.windows[ruleName]

	for _, w := range windows {
		var value float64
		var distinctKey string
		for _, agg := range aggs {
			v, ok := agg.Extract(event)
			if ok {
				value = v
			}
			dk, ok := agg.ExtractDistinct(event)
			if ok {
				distinctKey = dk
			}
		}
		w.Add(event, value, distinctKey)
	}
}

func createAggregator(config AggregatorConfig) Aggregator {
	switch config.Type {
	case AggCount:
		return NewCountAggregator(config.Name)
	case AggSum:
		return NewSumAggregator(config.Name, config.Field)
	case AggAvg:
		return NewAvgAggregator(config.Name, config.Field)
	case AggMin:
		return NewMinAggregator(config.Name, config.Field)
	case AggMax:
		return NewMaxAggregator(config.Name, config.Field)
	case AggRate:
		return NewRateAggregator(config.Name)
	case AggDistinctCount:
		return NewDistinctCountAggregator(config.Name, config.Field)
	case AggPercentile:
		return NewPercentileAggregator(config.Name, config.Field, config.Percentile)
	case AggPercentile50:
		return NewPercentileAggregator(config.Name, config.Field, 0.50)
	case AggPercentile95:
		return NewPercentileAggregator(config.Name, config.Field, 0.95)
	case AggPercentile99:
		return NewPercentileAggregator(config.Name, config.Field, 0.99)
	case AggStdDev:
		return NewStdDevAggregator(config.Name, config.Field)
	default:
		return nil
	}
}

func createWindow(config WindowConfig, grouper *Grouper) Window {
	switch config.Type {
	case WindowSliding:
		return NewSlidingWindow(config, grouper)
	case WindowTumbling:
		return NewTumblingWindow(config, grouper)
	case WindowSession:
		return NewSessionWindow(config, grouper)
	default:
		return NewSlidingWindow(config, grouper)
	}
}
