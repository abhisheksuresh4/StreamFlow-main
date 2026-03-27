// internal/metrics/types_test.go
package metrics

import (
	"math"
	"sync"
	"testing"
)

// ============================================================================
// Counter Tests
// ============================================================================

func TestNewCounter(t *testing.T) {
	c := NewCounter("test_counter", "A test counter", map[string]string{"env": "test"})
	if c.Name() != "test_counter" {
		t.Errorf("expected name 'test_counter', got %q", c.Name())
	}
	if c.Type() != MetricCounter {
		t.Errorf("expected type MetricCounter, got %v", c.Type())
	}
	if c.Description() != "A test counter" {
		t.Errorf("unexpected description: %q", c.Description())
	}
	if c.Value() != 0 {
		t.Errorf("expected initial value 0, got %f", c.Value())
	}
	if c.Labels()["env"] != "test" {
		t.Errorf("expected label env=test")
	}
}

func TestCounter_Inc(t *testing.T) {
	c := NewCounter("c", "", nil)
	c.Inc()
	c.Inc()
	c.Inc()
	if c.Value() != 3 {
		t.Errorf("expected 3, got %f", c.Value())
	}
}

func TestCounter_Add(t *testing.T) {
	c := NewCounter("c", "", nil)
	c.Add(10)
	c.Add(5)
	if c.Value() != 15 {
		t.Errorf("expected 15, got %f", c.Value())
	}
}

func TestCounter_Value(t *testing.T) {
	c := NewCounter("c", "", nil)
	if c.Value() != 0 {
		t.Errorf("expected 0, got %f", c.Value())
	}
	c.Add(42)
	if c.Value() != 42 {
		t.Errorf("expected 42, got %f", c.Value())
	}
}

func TestCounter_Reset(t *testing.T) {
	c := NewCounter("c", "", nil)
	c.Add(100)
	c.Reset()
	if c.Value() != 0 {
		t.Errorf("expected 0 after reset, got %f", c.Value())
	}
}

func TestCounter_ConcurrentInc(t *testing.T) {
	c := NewCounter("c", "", nil)
	var wg sync.WaitGroup

	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				c.Inc()
			}
		}()
	}

	wg.Wait()
	if c.Value() != 10000 {
		t.Errorf("expected 10000, got %f", c.Value())
	}
}

// ============================================================================
// Gauge Tests
// ============================================================================

func TestNewGauge(t *testing.T) {
	g := NewGauge("test_gauge", "A test gauge", map[string]string{"env": "test"})
	if g.Name() != "test_gauge" {
		t.Errorf("expected name 'test_gauge', got %q", g.Name())
	}
	if g.Type() != MetricGauge {
		t.Errorf("expected type MetricGauge, got %v", g.Type())
	}
	if g.Value() != 0 {
		t.Errorf("expected initial value 0, got %f", g.Value())
	}
}

func TestGauge_Set(t *testing.T) {
	g := NewGauge("g", "", nil)
	g.Set(42.5)
	if g.Value() != 42.5 {
		t.Errorf("expected 42.5, got %f", g.Value())
	}
	g.Set(-10.0)
	if g.Value() != -10.0 {
		t.Errorf("expected -10.0, got %f", g.Value())
	}
}

func TestGauge_Inc(t *testing.T) {
	g := NewGauge("g", "", nil)
	g.Inc()
	g.Inc()
	if g.Value() != 2 {
		t.Errorf("expected 2, got %f", g.Value())
	}
}

func TestGauge_Dec(t *testing.T) {
	g := NewGauge("g", "", nil)
	g.Set(5)
	g.Dec()
	g.Dec()
	if g.Value() != 3 {
		t.Errorf("expected 3, got %f", g.Value())
	}
}

func TestGauge_Add(t *testing.T) {
	g := NewGauge("g", "", nil)
	g.Add(5.5)
	g.Add(2.3)
	if math.Abs(g.Value()-7.8) > 0.001 {
		t.Errorf("expected ~7.8, got %f", g.Value())
	}
}

func TestGauge_Sub(t *testing.T) {
	g := NewGauge("g", "", nil)
	g.Set(10)
	g.Sub(3.5)
	if math.Abs(g.Value()-6.5) > 0.001 {
		t.Errorf("expected ~6.5, got %f", g.Value())
	}
}

func TestGauge_ConcurrentAccess(t *testing.T) {
	g := NewGauge("g", "", nil)
	var wg sync.WaitGroup

	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				g.Inc()
			}
		}()
	}

	wg.Wait()
	if g.Value() != 10000 {
		t.Errorf("expected 10000, got %f", g.Value())
	}
}

// ============================================================================
// Histogram Tests
// ============================================================================

func TestNewHistogram(t *testing.T) {
	h := NewHistogram("test_histogram", "A test histogram", nil, nil)
	if h.Name() != "test_histogram" {
		t.Errorf("expected name 'test_histogram', got %q", h.Name())
	}
	if h.Type() != MetricHistogram {
		t.Errorf("expected type MetricHistogram, got %v", h.Type())
	}
	if h.Count() != 0 {
		t.Errorf("expected initial count 0, got %d", h.Count())
	}
}

func TestHistogram_Observe(t *testing.T) {
	h := NewHistogram("h", "", nil, nil)
	h.Observe(1.0)
	h.Observe(2.0)
	h.Observe(3.0)

	if h.Count() != 3 {
		t.Errorf("expected count 3, got %d", h.Count())
	}
	if math.Abs(h.Sum()-6.0) > 0.001 {
		t.Errorf("expected sum 6.0, got %f", h.Sum())
	}
}

func TestHistogram_Mean(t *testing.T) {
	h := NewHistogram("h", "", nil, nil)
	h.Observe(10)
	h.Observe(20)
	h.Observe(30)

	if math.Abs(h.Mean()-20.0) > 0.001 {
		t.Errorf("expected mean 20.0, got %f", h.Mean())
	}
}

func TestHistogram_Mean_Empty(t *testing.T) {
	h := NewHistogram("h", "", nil, nil)
	if h.Mean() != 0 {
		t.Errorf("expected mean 0 for empty histogram, got %f", h.Mean())
	}
}

func TestHistogram_Percentile_P50(t *testing.T) {
	h := NewHistogram("h", "", nil, nil)
	for i := 1; i <= 100; i++ {
		h.Observe(float64(i))
	}

	p50 := h.P50()
	if p50 < 45 || p50 > 55 {
		t.Errorf("expected p50 around 50, got %f", p50)
	}
}

func TestHistogram_Percentile_P95(t *testing.T) {
	h := NewHistogram("h", "", nil, nil)
	for i := 1; i <= 100; i++ {
		h.Observe(float64(i))
	}

	p95 := h.P95()
	if p95 < 90 || p95 > 100 {
		t.Errorf("expected p95 around 95, got %f", p95)
	}
}

func TestHistogram_Percentile_P99(t *testing.T) {
	h := NewHistogram("h", "", nil, nil)
	for i := 1; i <= 100; i++ {
		h.Observe(float64(i))
	}

	p99 := h.P99()
	if p99 < 95 || p99 > 100 {
		t.Errorf("expected p99 around 99, got %f", p99)
	}
}

func TestHistogram_Percentile_Empty(t *testing.T) {
	h := NewHistogram("h", "", nil, nil)
	if h.P50() != 0 {
		t.Errorf("expected 0 for empty histogram percentile, got %f", h.P50())
	}
}

func TestHistogram_Min(t *testing.T) {
	h := NewHistogram("h", "", nil, nil)
	h.Observe(5)
	h.Observe(2)
	h.Observe(8)
	if h.Min() != 2 {
		t.Errorf("expected min 2, got %f", h.Min())
	}
}

func TestHistogram_Max(t *testing.T) {
	h := NewHistogram("h", "", nil, nil)
	h.Observe(5)
	h.Observe(2)
	h.Observe(8)
	if h.Max() != 8 {
		t.Errorf("expected max 8, got %f", h.Max())
	}
}

func TestHistogram_Min_Max_Empty(t *testing.T) {
	h := NewHistogram("h", "", nil, nil)
	if h.Min() != 0 {
		t.Errorf("expected min 0 for empty, got %f", h.Min())
	}
	if h.Max() != 0 {
		t.Errorf("expected max 0 for empty, got %f", h.Max())
	}
}

func TestHistogram_Buckets(t *testing.T) {
	buckets := []float64{1, 5, 10}
	h := NewHistogram("h", "", nil, buckets)

	h.Observe(0.5) // <= 1, 5, 10
	h.Observe(3)   // <= 5, 10
	h.Observe(7)   // <= 10
	h.Observe(15)  // only +Inf

	b := h.Buckets()
	if b[1] != 1 {
		t.Errorf("expected bucket[1]=1, got %d", b[1])
	}
	if b[5] != 2 {
		t.Errorf("expected bucket[5]=2, got %d", b[5])
	}
	if b[10] != 3 {
		t.Errorf("expected bucket[10]=3, got %d", b[10])
	}
	if b[math.Inf(1)] != 4 {
		t.Errorf("expected bucket[+Inf]=4, got %d", b[math.Inf(1)])
	}
}

func TestHistogram_Reset(t *testing.T) {
	h := NewHistogram("h", "", nil, nil)
	h.Observe(1)
	h.Observe(2)
	h.Observe(3)

	h.Reset()

	if h.Count() != 0 {
		t.Errorf("expected count 0 after reset, got %d", h.Count())
	}
	if h.Sum() != 0 {
		t.Errorf("expected sum 0 after reset, got %f", h.Sum())
	}
	if h.P50() != 0 {
		t.Errorf("expected p50 0 after reset, got %f", h.P50())
	}
}

func TestHistogram_ConcurrentObserve(t *testing.T) {
	h := NewHistogram("h", "", nil, nil)
	var wg sync.WaitGroup

	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				h.Observe(float64(j))
			}
		}()
	}

	wg.Wait()
	if h.Count() != 5000 {
		t.Errorf("expected count 5000, got %d", h.Count())
	}
}

func TestHistogram_Value(t *testing.T) {
	h := NewHistogram("h", "", nil, nil)
	h.Observe(10)
	h.Observe(20)
	// Value returns Mean
	if math.Abs(h.Value()-15.0) > 0.001 {
		t.Errorf("expected Value() to return mean 15.0, got %f", h.Value())
	}
}

// ============================================================================
// MetricType String Tests
// ============================================================================

func TestMetricType_String(t *testing.T) {
	if MetricCounter.String() != "counter" {
		t.Error("counter string mismatch")
	}
	if MetricGauge.String() != "gauge" {
		t.Error("gauge string mismatch")
	}
	if MetricHistogram.String() != "histogram" {
		t.Error("histogram string mismatch")
	}
	if MetricType(99).String() != "unknown" {
		t.Error("unknown type string mismatch")
	}
}

// ============================================================================
// Nil Labels Tests
// ============================================================================

func TestCounter_NilLabels(t *testing.T) {
	c := NewCounter("c", "", nil)
	if c.Labels() == nil {
		t.Error("labels should be initialized even when nil passed")
	}
}

func TestGauge_NilLabels(t *testing.T) {
	g := NewGauge("g", "", nil)
	if g.Labels() == nil {
		t.Error("labels should be initialized even when nil passed")
	}
}

func TestHistogram_NilLabels(t *testing.T) {
	h := NewHistogram("h", "", nil, nil)
	if h.Labels() == nil {
		t.Error("labels should be initialized even when nil passed")
	}
}
