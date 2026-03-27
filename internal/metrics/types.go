// internal/metrics/types.go
package metrics

import (
	"math"
	"sort"
	"sync"
	"sync/atomic"
)

// ============================================================================
// Metric Types
// ============================================================================

// MetricType represents the type of a metric
type MetricType int

const (
	MetricCounter   MetricType = iota // Monotonically increasing value
	MetricGauge                       // Value that can go up and down
	MetricHistogram                   // Distribution of values
)

// String returns the string representation of a MetricType
func (mt MetricType) String() string {
	switch mt {
	case MetricCounter:
		return "counter"
	case MetricGauge:
		return "gauge"
	case MetricHistogram:
		return "histogram"
	default:
		return "unknown"
	}
}

// ============================================================================
// Metric Interface
// ============================================================================

// Metric is the common interface for all metric types
type Metric interface {
	Name() string
	Type() MetricType
	Description() string
	Value() float64
	Labels() map[string]string
	Reset()
}

// ============================================================================
// Default Bucket Sets
// ============================================================================

// DefaultDurationBuckets for millisecond latency measurements
var DefaultDurationBuckets = []float64{0.5, 1, 2.5, 5, 10, 25, 50, 100, 250, 500, 1000}

// DefaultSizeBuckets for byte size measurements
var DefaultSizeBuckets = []float64{100, 500, 1000, 5000, 10000, 50000, 100000, 500000, 1000000}

// DefaultCountBuckets for count-based measurements
var DefaultCountBuckets = []float64{1, 5, 10, 25, 50, 100, 250, 500, 1000}

// ============================================================================
// Counter
// ============================================================================

// Counter is a monotonically increasing metric
type Counter struct {
	name        string
	description string
	labels      map[string]string
	value       atomic.Int64
}

// NewCounter creates a new Counter metric
func NewCounter(name, description string, labels map[string]string) *Counter {
	if labels == nil {
		labels = make(map[string]string)
	}
	return &Counter{
		name:        name,
		description: description,
		labels:      labels,
	}
}

// Name returns the counter name
func (c *Counter) Name() string { return c.name }

// Type returns MetricCounter
func (c *Counter) Type() MetricType { return MetricCounter }

// Description returns the counter description
func (c *Counter) Description() string { return c.description }

// Labels returns the counter labels
func (c *Counter) Labels() map[string]string { return c.labels }

// Inc increments the counter by 1
func (c *Counter) Inc() { c.value.Add(1) }

// Add increments the counter by delta
func (c *Counter) Add(delta int64) { c.value.Add(delta) }

// Value returns the current counter value as float64
func (c *Counter) Value() float64 { return float64(c.value.Load()) }

// Reset resets the counter to 0
func (c *Counter) Reset() { c.value.Store(0) }

// ============================================================================
// Gauge
// ============================================================================

// Gauge is a metric that can go up and down
type Gauge struct {
	name        string
	description string
	labels      map[string]string
	value       atomic.Uint64 // stores float64 bits
}

// NewGauge creates a new Gauge metric
func NewGauge(name, description string, labels map[string]string) *Gauge {
	if labels == nil {
		labels = make(map[string]string)
	}
	return &Gauge{
		name:        name,
		description: description,
		labels:      labels,
	}
}

// Name returns the gauge name
func (g *Gauge) Name() string { return g.name }

// Type returns MetricGauge
func (g *Gauge) Type() MetricType { return MetricGauge }

// Description returns the gauge description
func (g *Gauge) Description() string { return g.description }

// Labels returns the gauge labels
func (g *Gauge) Labels() map[string]string { return g.labels }

// Set sets the gauge to an absolute value
func (g *Gauge) Set(value float64) {
	g.value.Store(math.Float64bits(value))
}

// Inc increments the gauge by 1
func (g *Gauge) Inc() { g.Add(1) }

// Dec decrements the gauge by 1
func (g *Gauge) Dec() { g.Sub(1) }

// Add adds delta to the gauge
func (g *Gauge) Add(delta float64) {
	for {
		oldBits := g.value.Load()
		oldVal := math.Float64frombits(oldBits)
		newVal := oldVal + delta
		if g.value.CompareAndSwap(oldBits, math.Float64bits(newVal)) {
			return
		}
	}
}

// Sub subtracts delta from the gauge
func (g *Gauge) Sub(delta float64) { g.Add(-delta) }

// Value returns the current gauge value
func (g *Gauge) Value() float64 {
	return math.Float64frombits(g.value.Load())
}

// Reset resets the gauge to 0
func (g *Gauge) Reset() { g.value.Store(0) }

// ============================================================================
// Histogram
// ============================================================================

// Histogram tracks the distribution of values
type Histogram struct {
	name        string
	description string
	labels      map[string]string
	buckets     []float64
	counts      []atomic.Int64
	sum         atomic.Int64 // stored as float64 bits in int64
	count       atomic.Int64
	mu          sync.RWMutex
	values      []float64
	maxValues   int
	writeIdx    int
	totalAdded  int
}

// NewHistogram creates a new Histogram metric
func NewHistogram(name, description string, labels map[string]string, buckets []float64) *Histogram {
	if labels == nil {
		labels = make(map[string]string)
	}
	if buckets == nil {
		buckets = DefaultDurationBuckets
	}
	sorted := make([]float64, len(buckets))
	copy(sorted, buckets)
	sort.Float64s(sorted)

	maxValues := 1000 // default ring buffer size

	return &Histogram{
		name:        name,
		description: description,
		labels:      labels,
		buckets:     sorted,
		counts:      make([]atomic.Int64, len(sorted)+1), // +1 for +Inf
		values:      make([]float64, maxValues),
		maxValues:   maxValues,
	}
}

// Name returns the histogram name
func (h *Histogram) Name() string { return h.name }

// Type returns MetricHistogram
func (h *Histogram) Type() MetricType { return MetricHistogram }

// Description returns the histogram description
func (h *Histogram) Description() string { return h.description }

// Labels returns the histogram labels
func (h *Histogram) Labels() map[string]string { return h.labels }

// Observe records a value in the histogram
func (h *Histogram) Observe(value float64) {
	// Update count
	h.count.Add(1)

	// Update sum using CAS loop for float64
	for {
		oldBits := h.sum.Load()
		oldVal := math.Float64frombits(uint64(oldBits))
		newVal := oldVal + value
		newBits := int64(math.Float64bits(newVal))
		if h.sum.CompareAndSwap(oldBits, newBits) {
			break
		}
	}

	// Update bucket counts
	for i, boundary := range h.buckets {
		if value <= boundary {
			h.counts[i].Add(1)
		}
	}
	// Always increment +Inf bucket
	h.counts[len(h.buckets)].Add(1)

	// Store in ring buffer for percentile calculation
	h.mu.Lock()
	h.values[h.writeIdx] = value
	h.writeIdx = (h.writeIdx + 1) % h.maxValues
	h.totalAdded++
	h.mu.Unlock()
}

// Count returns the total number of observations
func (h *Histogram) Count() int64 { return h.count.Load() }

// Sum returns the sum of all observed values
func (h *Histogram) Sum() float64 {
	return math.Float64frombits(uint64(h.sum.Load()))
}

// Mean returns the average of all observed values
func (h *Histogram) Mean() float64 {
	count := h.Count()
	if count == 0 {
		return 0
	}
	return h.Sum() / float64(count)
}

// Percentile returns the value at the given percentile (0-1)
func (h *Histogram) Percentile(p float64) float64 {
	h.mu.RLock()
	defer h.mu.RUnlock()

	n := h.totalAdded
	if n > h.maxValues {
		n = h.maxValues
	}
	if n == 0 {
		return 0
	}

	// Copy and sort values
	sorted := make([]float64, n)
	copy(sorted, h.values[:n])
	sort.Float64s(sorted)

	// Calculate index
	idx := int(math.Ceil(p*float64(n))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= n {
		idx = n - 1
	}
	return sorted[idx]
}

// P50 returns the 50th percentile (median)
func (h *Histogram) P50() float64 { return h.Percentile(0.50) }

// P95 returns the 95th percentile
func (h *Histogram) P95() float64 { return h.Percentile(0.95) }

// P99 returns the 99th percentile
func (h *Histogram) P99() float64 { return h.Percentile(0.99) }

// Min returns the minimum observed value
func (h *Histogram) Min() float64 {
	h.mu.RLock()
	defer h.mu.RUnlock()

	n := h.totalAdded
	if n > h.maxValues {
		n = h.maxValues
	}
	if n == 0 {
		return 0
	}

	min := h.values[0]
	for i := 1; i < n; i++ {
		if h.values[i] < min {
			min = h.values[i]
		}
	}
	return min
}

// Max returns the maximum observed value
func (h *Histogram) Max() float64 {
	h.mu.RLock()
	defer h.mu.RUnlock()

	n := h.totalAdded
	if n > h.maxValues {
		n = h.maxValues
	}
	if n == 0 {
		return 0
	}

	max := h.values[0]
	for i := 1; i < n; i++ {
		if h.values[i] > max {
			max = h.values[i]
		}
	}
	return max
}

// Value returns the mean (implements Metric interface)
func (h *Histogram) Value() float64 { return h.Mean() }

// Reset resets all histogram data
func (h *Histogram) Reset() {
	h.count.Store(0)
	h.sum.Store(0)
	for i := range h.counts {
		h.counts[i].Store(0)
	}

	h.mu.Lock()
	h.values = make([]float64, h.maxValues)
	h.writeIdx = 0
	h.totalAdded = 0
	h.mu.Unlock()
}

// Buckets returns the bucket distribution as map[boundary]count
func (h *Histogram) Buckets() map[float64]int64 {
	result := make(map[float64]int64, len(h.buckets)+1)
	for i, boundary := range h.buckets {
		result[boundary] = h.counts[i].Load()
	}
	result[math.Inf(1)] = h.counts[len(h.buckets)].Load()
	return result
}
