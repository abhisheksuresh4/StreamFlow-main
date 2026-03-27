package analytics

import (
	"streaming-platform-go/internal/models"
	"testing"
	"time"
)

func makeEvent(eventType, streamID string, payload map[string]interface{}) *models.Event {
	return &models.Event{
		ID:        "test-id",
		Type:      eventType,
		StreamID:  streamID,
		Timestamp: time.Now(),
		Payload:   payload,
		Metadata:  models.EventMetadata{Tags: map[string]string{}},
	}
}

func TestCountAggregator(t *testing.T) {
	agg := NewCountAggregator("count")
	if agg.Name() != "count" {
		t.Errorf("expected name 'count', got '%s'", agg.Name())
	}
	if agg.Type() != AggCount {
		t.Errorf("expected type AggCount")
	}

	event := makeEvent("test", "stream1", map[string]interface{}{"amount": 100.0})
	val, ok := agg.Extract(event)
	if !ok || val != 1.0 {
		t.Errorf("expected (1.0, true), got (%f, %v)", val, ok)
	}

	b := NewBucket(time.Now(), time.Minute, 100)
	b.Add(1.0)
	b.Add(1.0)
	b.Add(1.0)
	if agg.Compute(b) != 3 {
		t.Errorf("expected compute 3, got %f", agg.Compute(b))
	}
}

func TestSumAggregator(t *testing.T) {
	agg := NewSumAggregator("total", "payload.amount")
	event := makeEvent("order", "orders", map[string]interface{}{"amount": 99.5})
	val, ok := agg.Extract(event)
	if !ok || val != 99.5 {
		t.Errorf("expected (99.5, true), got (%f, %v)", val, ok)
	}

	b := NewBucket(time.Now(), time.Minute, 100)
	b.Add(10.0)
	b.Add(20.0)
	if agg.Compute(b) != 30.0 {
		t.Errorf("expected sum 30, got %f", agg.Compute(b))
	}
}

func TestAvgAggregator(t *testing.T) {
	agg := NewAvgAggregator("avg_amount", "payload.amount")

	b := NewBucket(time.Now(), time.Minute, 100)
	b.Add(10.0)
	b.Add(20.0)
	b.Add(30.0)
	if agg.Compute(b) != 20.0 {
		t.Errorf("expected avg 20, got %f", agg.Compute(b))
	}
}

func TestMinAggregator(t *testing.T) {
	agg := NewMinAggregator("min_amount", "payload.amount")

	b := NewBucket(time.Now(), time.Minute, 100)
	b.Add(30.0)
	b.Add(10.0)
	b.Add(20.0)
	if agg.Compute(b) != 10.0 {
		t.Errorf("expected min 10, got %f", agg.Compute(b))
	}
}

func TestMaxAggregator(t *testing.T) {
	agg := NewMaxAggregator("max_amount", "payload.amount")

	b := NewBucket(time.Now(), time.Minute, 100)
	b.Add(10.0)
	b.Add(30.0)
	b.Add(20.0)
	if agg.Compute(b) != 30.0 {
		t.Errorf("expected max 30, got %f", agg.Compute(b))
	}
}

func TestRateAggregator(t *testing.T) {
	agg := NewRateAggregator("rate")
	if agg.Type() != AggRate {
		t.Errorf("expected type AggRate")
	}

	event := makeEvent("test", "s1", nil)
	val, ok := agg.Extract(event)
	if !ok || val != 1.0 {
		t.Errorf("expected (1.0, true), got (%f, %v)", val, ok)
	}

	b := NewBucket(time.Now(), 10*time.Second, 100)
	for i := 0; i < 20; i++ {
		b.Add(1.0)
	}
	if agg.Compute(b) != 2.0 {
		t.Errorf("expected rate 2.0, got %f", agg.Compute(b))
	}
}

func TestDistinctCountAggregator(t *testing.T) {
	agg := NewDistinctCountAggregator("unique_users", "payload.user_id")
	if agg.Type() != AggDistinctCount {
		t.Errorf("expected type AggDistinctCount")
	}

	event := makeEvent("login", "auth", map[string]interface{}{"user_id": "user123"})
	key, ok := agg.ExtractDistinct(event)
	if !ok || key != "user123" {
		t.Errorf("expected ('user123', true), got ('%s', %v)", key, ok)
	}

	b := NewBucket(time.Now(), time.Minute, 100)
	b.AddDistinct("a")
	b.AddDistinct("b")
	b.AddDistinct("c")
	b.AddDistinct("a")
	if agg.Compute(b) != 3 {
		t.Errorf("expected distinct 3, got %f", agg.Compute(b))
	}
}

func TestPercentileAggregator(t *testing.T) {
	agg := NewPercentileAggregator("p95", "payload.duration", 0.95)
	if agg.Type() != AggPercentile {
		t.Errorf("expected type AggPercentile")
	}

	b := NewBucket(time.Now(), time.Minute, 1000)
	for i := 1; i <= 100; i++ {
		b.Add(float64(i))
	}
	result := agg.Compute(b)
	if result < 94 || result > 96 {
		t.Errorf("expected p95 around 95, got %f", result)
	}
}

func TestStdDevAggregator(t *testing.T) {
	agg := NewStdDevAggregator("stddev", "payload.value")
	if agg.Type() != AggStdDev {
		t.Errorf("expected type AggStdDev")
	}

	b := NewBucket(time.Now(), time.Minute, 100)
	b.Add(10.0)
	b.Add(10.0)
	b.Add(10.0)
	if agg.Compute(b) != 0 {
		t.Errorf("expected stddev 0 for identical values, got %f", agg.Compute(b))
	}
}

func TestExtractFieldValue(t *testing.T) {
	event := makeEvent("test", "s1", map[string]interface{}{
		"amount": 42.5,
		"count":  int(10),
	})

	val, ok := extractFieldValue(event, "payload.amount")
	if !ok || val != 42.5 {
		t.Errorf("expected (42.5, true), got (%f, %v)", val, ok)
	}

	val, ok = extractFieldValue(event, "payload.count")
	if !ok || val != 10.0 {
		t.Errorf("expected (10.0, true), got (%f, %v)", val, ok)
	}
}

func TestExtractNestedField(t *testing.T) {
	event := makeEvent("test", "s1", map[string]interface{}{
		"order": map[string]interface{}{
			"total": 150.0,
		},
	})

	val, ok := extractFieldValue(event, "payload.order.total")
	if !ok || val != 150.0 {
		t.Errorf("expected (150.0, true), got (%f, %v)", val, ok)
	}
}

func TestExtractMissingField(t *testing.T) {
	event := makeEvent("test", "s1", map[string]interface{}{})

	_, ok := extractFieldValue(event, "payload.nonexistent")
	if ok {
		t.Error("expected false for missing field")
	}
}

func TestExtractNonNumeric(t *testing.T) {
	event := makeEvent("test", "s1", map[string]interface{}{
		"name": "test",
	})

	_, ok := extractFieldValue(event, "payload.name")
	if ok {
		t.Error("expected false for non-numeric field")
	}
}

func TestExtractStringValue(t *testing.T) {
	event := makeEvent("user.login", "auth", map[string]interface{}{
		"user_id": "u123",
	})

	val, ok := extractStringValue(event, "type")
	if !ok || val != "user.login" {
		t.Errorf("expected ('user.login', true), got ('%s', %v)", val, ok)
	}

	val, ok = extractStringValue(event, "stream_id")
	if !ok || val != "auth" {
		t.Errorf("expected ('auth', true), got ('%s', %v)", val, ok)
	}

	val, ok = extractStringValue(event, "payload.user_id")
	if !ok || val != "u123" {
		t.Errorf("expected ('u123', true), got ('%s', %v)", val, ok)
	}
}

func TestExtractDistinct_NonDistinctAgg(t *testing.T) {
	agg := NewCountAggregator("count")
	event := makeEvent("test", "s1", nil)
	_, ok := agg.ExtractDistinct(event)
	if ok {
		t.Error("expected false for non-distinct aggregator")
	}
}

func TestExtractFieldValue_EmptyField(t *testing.T) {
	event := makeEvent("test", "s1", map[string]interface{}{"x": 1.0})
	_, ok := extractFieldValue(event, "")
	if ok {
		t.Error("expected false for empty field")
	}
}
