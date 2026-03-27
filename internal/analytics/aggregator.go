package analytics

import (
	"fmt"
	"streaming-platform-go/internal/models"
	"strings"
)

// AggregationType represents the type of aggregation.
type AggregationType string

const (
	AggCount         AggregationType = "count"
	AggSum           AggregationType = "sum"
	AggAvg           AggregationType = "avg"
	AggMin           AggregationType = "min"
	AggMax           AggregationType = "max"
	AggRate          AggregationType = "rate"
	AggDistinctCount AggregationType = "distinct_count"
	AggPercentile50  AggregationType = "p50"
	AggPercentile95  AggregationType = "p95"
	AggPercentile99  AggregationType = "p99"
	AggStdDev        AggregationType = "stddev"
	AggVariance      AggregationType = "variance"
	AggPercentile    AggregationType = "percentile"
)

// Aggregator extracts values from events and computes results from buckets.
type Aggregator interface {
	Name() string
	Type() AggregationType
	Extract(event *models.Event) (float64, bool)
	ExtractDistinct(event *models.Event) (string, bool)
	Compute(bucket *Bucket) float64
}

// FieldAggregator implements Aggregator for field-based aggregations.
type FieldAggregator struct {
	name       string
	aggType    AggregationType
	field      string
	percentile float64
}

// NewCountAggregator creates an aggregator that counts events.
func NewCountAggregator(name string) *FieldAggregator {
	return &FieldAggregator{name: name, aggType: AggCount, field: ""}
}

// NewSumAggregator creates an aggregator that sums a numeric field.
func NewSumAggregator(name, field string) *FieldAggregator {
	return &FieldAggregator{name: name, aggType: AggSum, field: field}
}

// NewAvgAggregator creates an aggregator that averages a numeric field.
func NewAvgAggregator(name, field string) *FieldAggregator {
	return &FieldAggregator{name: name, aggType: AggAvg, field: field}
}

// NewMinAggregator creates an aggregator that finds the minimum of a numeric field.
func NewMinAggregator(name, field string) *FieldAggregator {
	return &FieldAggregator{name: name, aggType: AggMin, field: field}
}

// NewMaxAggregator creates an aggregator that finds the maximum of a numeric field.
func NewMaxAggregator(name, field string) *FieldAggregator {
	return &FieldAggregator{name: name, aggType: AggMax, field: field}
}

// NewRateAggregator creates an aggregator that computes events per second.
func NewRateAggregator(name string) *FieldAggregator {
	return &FieldAggregator{name: name, aggType: AggRate, field: ""}
}

// NewDistinctCountAggregator creates an aggregator that counts distinct values.
func NewDistinctCountAggregator(name, field string) *FieldAggregator {
	return &FieldAggregator{name: name, aggType: AggDistinctCount, field: field}
}

// NewPercentileAggregator creates an aggregator that computes a specific percentile.
func NewPercentileAggregator(name, field string, percentile float64) *FieldAggregator {
	return &FieldAggregator{name: name, aggType: AggPercentile, field: field, percentile: percentile}
}

// NewStdDevAggregator creates an aggregator that computes standard deviation.
func NewStdDevAggregator(name, field string) *FieldAggregator {
	return &FieldAggregator{name: name, aggType: AggStdDev, field: field}
}

func (a *FieldAggregator) Name() string          { return a.name }
func (a *FieldAggregator) Type() AggregationType { return a.aggType }

// Extract returns the numeric value to aggregate from an event.
func (a *FieldAggregator) Extract(event *models.Event) (float64, bool) {
	switch a.aggType {
	case AggCount, AggRate:
		return 1.0, true
	default:
		return extractFieldValue(event, a.field)
	}
}

// ExtractDistinct returns the string value for distinct count tracking.
func (a *FieldAggregator) ExtractDistinct(event *models.Event) (string, bool) {
	if a.aggType != AggDistinctCount {
		return "", false
	}
	return extractStringValue(event, a.field)
}

// Compute computes the aggregation result from a bucket.
func (a *FieldAggregator) Compute(bucket *Bucket) float64 {
	switch a.aggType {
	case AggCount:
		return float64(bucket.GetCount())
	case AggSum:
		return bucket.GetSum()
	case AggAvg:
		return bucket.GetAvg()
	case AggMin:
		return bucket.GetMin()
	case AggMax:
		return bucket.GetMax()
	case AggRate:
		return bucket.GetRate()
	case AggDistinctCount:
		return float64(bucket.GetDistinctCount())
	case AggPercentile:
		return bucket.GetPercentile(a.percentile)
	case AggPercentile50:
		return bucket.GetPercentile(0.50)
	case AggPercentile95:
		return bucket.GetPercentile(0.95)
	case AggPercentile99:
		return bucket.GetPercentile(0.99)
	case AggStdDev:
		return bucket.GetStdDev()
	case AggVariance:
		return bucket.GetVariance()
	default:
		return 0
	}
}

// extractFieldValue gets a numeric value from an event by field path.
func extractFieldValue(event *models.Event, field string) (float64, bool) {
	if field == "" {
		return 0, false
	}

	parts := strings.SplitN(field, ".", 2)

	switch parts[0] {
	case "payload":
		if len(parts) < 2 || event.Payload == nil {
			return 0, false
		}
		return getNestedFloat(event.Payload, parts[1])
	case "metadata":
		if len(parts) < 2 || event.Metadata.Tags == nil {
			return 0, false
		}
		val, ok := event.Metadata.Tags[parts[1]]
		if !ok {
			return 0, false
		}
		return toFloat64(val)
	default:
		// Try direct payload access for backwards compat
		if event.Payload != nil {
			return getNestedFloat(event.Payload, field)
		}
		return 0, false
	}
}

// extractStringValue gets a string value from an event by field path.
func extractStringValue(event *models.Event, field string) (string, bool) {
	if field == "" {
		return "", false
	}

	switch field {
	case "type":
		return event.Type, event.Type != ""
	case "stream_id":
		return event.StreamID, event.StreamID != ""
	}

	parts := strings.SplitN(field, ".", 2)

	switch parts[0] {
	case "payload":
		if len(parts) < 2 || event.Payload == nil {
			return "", false
		}
		return getNestedString(event.Payload, parts[1])
	case "metadata":
		if len(parts) < 2 || event.Metadata.Tags == nil {
			return "", false
		}
		val, ok := event.Metadata.Tags[parts[1]]
		if !ok {
			return "", false
		}
		return val, true
	default:
		if event.Payload != nil {
			return getNestedString(event.Payload, field)
		}
		return "", false
	}
}

// getNestedFloat traverses nested maps to get a float64 value.
func getNestedFloat(m map[string]interface{}, path string) (float64, bool) {
	parts := strings.Split(path, ".")
	var current interface{} = m

	for _, part := range parts {
		switch v := current.(type) {
		case map[string]interface{}:
			val, ok := v[part]
			if !ok {
				return 0, false
			}
			current = val
		default:
			return 0, false
		}
	}

	return toFloat64(current)
}

// getNestedString traverses nested maps to get a string value.
func getNestedString(m map[string]interface{}, path string) (string, bool) {
	parts := strings.Split(path, ".")
	var current interface{} = m

	for _, part := range parts {
		switch v := current.(type) {
		case map[string]interface{}:
			val, ok := v[part]
			if !ok {
				return "", false
			}
			current = val
		default:
			return "", false
		}
	}

	return fmt.Sprintf("%v", current), true
}

// toFloat64 converts an interface to float64.
func toFloat64(v interface{}) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	case int32:
		return float64(n), true
	case string:
		return 0, false
	default:
		return 0, false
	}
}
