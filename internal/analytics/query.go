// internal/analytics/query.go
package analytics

import (
	"sort"
	"streaming-platform-go/internal/models"
	"time"
)

// QueryEngine provides query access to analytics data.
type QueryEngine struct {
	store *Store
}

// Query describes a request for analytics data.
type Query struct {
	RuleName   string          `json:"rule_name"`
	WindowName string          `json:"window_name"`
	Metric     AggregationType `json:"metric"`
	GroupBy    string          `json:"group_by"`
	GroupValue string          `json:"group_value"`
	TimeRange  TimeRange       `json:"time_range"`
	Limit      int             `json:"limit"`
	SortBy     string          `json:"sort_by"`
	SortOrder  string          `json:"sort_order"`
}

// TimeRange defines a time range for queries.
type TimeRange struct {
	Start time.Time     `json:"start"`
	End   time.Time     `json:"end"`
	Last  time.Duration `json:"last"`
}

// QueryResult holds the result of a query.
type QueryResult struct {
	Query         Query             `json:"query"`
	Results       []WindowResult    `json:"results,omitempty"`
	TimeSeries    []TimeSeriesPoint `json:"time_series,omitempty"`
	TopN          []TopNResult      `json:"top_n,omitempty"`
	ExecutionTime time.Duration     `json:"execution_time_ms"`
	Timestamp     time.Time         `json:"timestamp"`
}

// TopNResult holds a single top-N entry.
type TopNResult struct {
	Key   string  `json:"key"`
	Value float64 `json:"value"`
	Count int64   `json:"count"`
	Rank  int     `json:"rank"`
}

// NewQueryEngine creates a new query engine.
func NewQueryEngine(store *Store) *QueryEngine {
	return &QueryEngine{store: store}
}

// Execute runs a general query against the analytics data.
func (qe *QueryEngine) Execute(query Query) (*QueryResult, error) {
	start := time.Now()

	if err := qe.validate(query); err != nil {
		return nil, err
	}

	result := &QueryResult{
		Query:     query,
		Timestamp: time.Now(),
	}

	// Get window result
	wr, err := qe.store.GetWindowResult(query.RuleName, query.WindowName)
	if err != nil {
		return nil, err
	}
	result.Results = []WindowResult{wr}

	// Get group results if requested
	if query.GroupBy != "" || query.GroupValue != "" {
		groups, err := qe.store.GetGroupResults(query.RuleName, query.WindowName)
		if err == nil {
			if query.GroupValue != "" {
				if gr, ok := groups[query.GroupValue]; ok {
					result.Results = []WindowResult{gr}
				}
			} else {
				for _, gr := range groups {
					result.Results = append(result.Results, gr)
				}
			}
		}
	}

	result.ExecutionTime = time.Since(start)
	return result, nil
}

// GetMetric returns the result for a specific rule/window.
func (qe *QueryEngine) GetMetric(ruleName, windowName string) (*WindowResult, error) {
	wr, err := qe.store.GetWindowResult(ruleName, windowName)
	if err != nil {
		return nil, err
	}
	return &wr, nil
}

// GetGroupMetrics returns grouped results for a rule/window.
func (qe *QueryEngine) GetGroupMetrics(ruleName, windowName string) (map[string]WindowResult, error) {
	return qe.store.GetGroupResults(ruleName, windowName)
}

// GetTimeSeries returns time series data for a rule/window.
func (qe *QueryEngine) GetTimeSeries(ruleName, windowName string, steps int) ([]TimeSeriesPoint, error) {
	return qe.store.GetTimeSeries(ruleName, windowName, steps)
}

// GetTopN returns the top-N groups by a metric.
func (qe *QueryEngine) GetTopN(ruleName, windowName, groupDimension string, limit int, metric AggregationType) ([]TopNResult, error) {
	groups, err := qe.store.GetGroupResults(ruleName, windowName)
	if err != nil {
		return nil, err
	}

	type entry struct {
		key   string
		value float64
		count int64
	}

	entries := make([]entry, 0, len(groups))
	for hash, wr := range groups {
		val := extractMetricValue(wr, metric)
		entries = append(entries, entry{
			key:   hash,
			value: val,
			count: wr.Count,
		})
	}

	// Sort descending by value
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].value > entries[j].value
	})

	if limit > 0 && len(entries) > limit {
		entries = entries[:limit]
	}

	results := make([]TopNResult, len(entries))
	for i, e := range entries {
		results[i] = TopNResult{
			Key:   e.key,
			Value: e.value,
			Count: e.count,
			Rank:  i + 1,
		}
	}

	return results, nil
}

// ListRules returns the names of all registered rules.
func (qe *QueryEngine) ListRules() []string {
	rules := qe.store.GetRules()
	names := make([]string, len(rules))
	for i, r := range rules {
		names[i] = r.Name
	}
	sort.Strings(names)
	return names
}

// ListWindows returns window names for a rule.
func (qe *QueryEngine) ListWindows(ruleName string) ([]string, error) {
	qe.store.mu.RLock()
	defer qe.store.mu.RUnlock()

	windows, ok := qe.store.windows[ruleName]
	if !ok {
		return nil, models.ErrRuleNotFound
	}

	names := make([]string, 0, len(windows))
	for name := range windows {
		names = append(names, name)
	}
	sort.Strings(names)
	return names, nil
}

func (qe *QueryEngine) validate(query Query) error {
	if query.RuleName == "" {
		return models.ErrInvalidQuery
	}
	if query.WindowName == "" {
		return models.ErrInvalidQuery
	}
	return nil
}

func extractMetricValue(wr WindowResult, metric AggregationType) float64 {
	switch metric {
	case AggCount:
		return float64(wr.Count)
	case AggSum:
		return wr.Sum
	case AggAvg:
		return wr.Avg
	case AggMin:
		return wr.Min
	case AggMax:
		return wr.Max
	case AggRate:
		return wr.Rate
	case AggDistinctCount:
		return float64(wr.DistinctCount)
	case AggPercentile50:
		return wr.P50
	case AggPercentile95:
		return wr.P95
	case AggPercentile99:
		return wr.P99
	case AggStdDev:
		return wr.StdDev
	default:
		return float64(wr.Count)
	}
}
