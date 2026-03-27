// internal/metrics/registry_test.go
package metrics

import (
	"sync"
	"testing"
)

func TestNewRegistry(t *testing.T) {
	r := NewRegistry("test")
	if r == nil {
		t.Fatal("expected non-nil registry")
	}
	if r.Count() != 0 {
		t.Errorf("expected 0 metrics, got %d", r.Count())
	}
}

func TestRegistry_RegisterCounter(t *testing.T) {
	r := NewRegistry("app")
	c := r.RegisterCounter("requests_total", "Total requests", nil)
	if c == nil {
		t.Fatal("expected non-nil counter")
	}
	if c.Name() != "app_requests_total" {
		t.Errorf("expected prefixed name 'app_requests_total', got %q", c.Name())
	}
}

func TestRegistry_RegisterGauge(t *testing.T) {
	r := NewRegistry("app")
	g := r.RegisterGauge("goroutines", "Active goroutines", nil)
	if g == nil {
		t.Fatal("expected non-nil gauge")
	}
	if g.Name() != "app_goroutines" {
		t.Errorf("expected prefixed name 'app_goroutines', got %q", g.Name())
	}
}

func TestRegistry_RegisterHistogram(t *testing.T) {
	r := NewRegistry("app")
	h := r.RegisterHistogram("latency", "Request latency", nil, DefaultDurationBuckets)
	if h == nil {
		t.Fatal("expected non-nil histogram")
	}
	if h.Name() != "app_latency" {
		t.Errorf("expected prefixed name 'app_latency', got %q", h.Name())
	}
}

func TestRegistry_RegisterDuplicate(t *testing.T) {
	r := NewRegistry("app")
	c1 := r.RegisterCounter("total", "desc1", nil)
	c2 := r.RegisterCounter("total", "desc2", nil)

	if c1 != c2 {
		t.Error("expected same counter reference for duplicate registration")
	}
	if r.Count() != 1 {
		t.Errorf("expected 1 metric, got %d", r.Count())
	}
}

func TestRegistry_GetCounter(t *testing.T) {
	r := NewRegistry("app")
	r.RegisterCounter("hits", "Hit counter", nil)

	c, ok := r.GetCounter("hits")
	if !ok || c == nil {
		t.Error("expected to find counter 'hits'")
	}

	_, ok = r.GetCounter("misses")
	if ok {
		t.Error("expected not to find counter 'misses'")
	}
}

func TestRegistry_GetGauge(t *testing.T) {
	r := NewRegistry("app")
	r.RegisterGauge("temp", "Temperature", nil)

	g, ok := r.GetGauge("temp")
	if !ok || g == nil {
		t.Error("expected to find gauge 'temp'")
	}

	_, ok = r.GetGauge("missing")
	if ok {
		t.Error("expected not to find gauge 'missing'")
	}
}

func TestRegistry_GetHistogram(t *testing.T) {
	r := NewRegistry("app")
	r.RegisterHistogram("duration", "Duration", nil, nil)

	h, ok := r.GetHistogram("duration")
	if !ok || h == nil {
		t.Error("expected to find histogram 'duration'")
	}

	_, ok = r.GetHistogram("missing")
	if ok {
		t.Error("expected not to find histogram 'missing'")
	}
}

func TestRegistry_GetAll(t *testing.T) {
	r := NewRegistry("app")
	r.RegisterCounter("c1", "", nil)
	r.RegisterGauge("g1", "", nil)
	r.RegisterHistogram("h1", "", nil, nil)

	all := r.GetAll()
	if len(all) != 3 {
		t.Errorf("expected 3 metrics, got %d", len(all))
	}
}

func TestRegistry_Unregister(t *testing.T) {
	r := NewRegistry("app")
	r.RegisterCounter("c1", "", nil)
	r.RegisterGauge("g1", "", nil)

	ok := r.Unregister("c1")
	if !ok {
		t.Error("expected successful unregister of c1")
	}
	if r.Count() != 1 {
		t.Errorf("expected 1 metric after unregister, got %d", r.Count())
	}

	ok = r.Unregister("nonexistent")
	if ok {
		t.Error("expected false for non-existent metric")
	}
}

func TestRegistry_Reset(t *testing.T) {
	r := NewRegistry("app")
	c := r.RegisterCounter("c1", "", nil)
	g := r.RegisterGauge("g1", "", nil)

	c.Add(100)
	g.Set(50)

	r.Reset()

	if c.Value() != 0 {
		t.Errorf("expected counter reset to 0, got %f", c.Value())
	}
	if g.Value() != 0 {
		t.Errorf("expected gauge reset to 0, got %f", g.Value())
	}
}

func TestRegistry_Count(t *testing.T) {
	r := NewRegistry("app")
	if r.Count() != 0 {
		t.Errorf("expected 0, got %d", r.Count())
	}

	r.RegisterCounter("c1", "", nil)
	r.RegisterGauge("g1", "", nil)
	r.RegisterHistogram("h1", "", nil, nil)

	if r.Count() != 3 {
		t.Errorf("expected 3, got %d", r.Count())
	}
}

func TestRegistry_Prefix(t *testing.T) {
	r := NewRegistry("")
	c := r.RegisterCounter("no_prefix", "", nil)
	if c.Name() != "no_prefix" {
		t.Errorf("expected 'no_prefix' with empty prefix, got %q", c.Name())
	}

	r2 := NewRegistry("streaming")
	c2 := r2.RegisterCounter("events", "", nil)
	if c2.Name() != "streaming_events" {
		t.Errorf("expected 'streaming_events', got %q", c2.Name())
	}
}

func TestRegistry_GetCounters(t *testing.T) {
	r := NewRegistry("app")
	r.RegisterCounter("c1", "", nil)
	r.RegisterCounter("c2", "", nil)
	r.RegisterGauge("g1", "", nil)

	counters := r.GetCounters()
	if len(counters) != 2 {
		t.Errorf("expected 2 counters, got %d", len(counters))
	}
}

func TestRegistry_GetGauges(t *testing.T) {
	r := NewRegistry("app")
	r.RegisterGauge("g1", "", nil)
	r.RegisterGauge("g2", "", nil)

	gauges := r.GetGauges()
	if len(gauges) != 2 {
		t.Errorf("expected 2 gauges, got %d", len(gauges))
	}
}

func TestRegistry_GetHistograms(t *testing.T) {
	r := NewRegistry("app")
	r.RegisterHistogram("h1", "", nil, nil)

	histograms := r.GetHistograms()
	if len(histograms) != 1 {
		t.Errorf("expected 1 histogram, got %d", len(histograms))
	}
}

func TestRegistry_ConcurrentAccess(t *testing.T) {
	r := NewRegistry("app")
	var wg sync.WaitGroup

	// Concurrent registrations
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			r.RegisterCounter("concurrent_counter", "", nil)
			r.RegisterGauge("concurrent_gauge", "", nil)
			r.RegisterHistogram("concurrent_histogram", "", nil, nil)
			r.GetAll()
			r.Count()
		}(i)
	}

	wg.Wait()

	// Should only have 3 metrics (idempotent registration)
	if r.Count() != 3 {
		t.Errorf("expected 3 metrics after concurrent registrations, got %d", r.Count())
	}
}
