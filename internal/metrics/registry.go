// internal/metrics/registry.go
package metrics

import (
	"sync"
)

// ============================================================================
// Registry - Central metric registration and storage
// ============================================================================

// Registry stores all registered metrics with thread-safe access
type Registry struct {
	counters   map[string]*Counter
	gauges     map[string]*Gauge
	histograms map[string]*Histogram
	mu         sync.RWMutex
	prefix     string
}

// NewRegistry creates a new metric registry with the given prefix
func NewRegistry(prefix string) *Registry {
	return &Registry{
		counters:   make(map[string]*Counter),
		gauges:     make(map[string]*Gauge),
		histograms: make(map[string]*Histogram),
		prefix:     prefix,
	}
}

// buildName applies the prefix to a metric name
func (r *Registry) buildName(name string) string {
	if r.prefix == "" {
		return name
	}
	return r.prefix + "_" + name
}

// ============================================================================
// Registration Methods (idempotent - returns existing if already registered)
// ============================================================================

// RegisterCounter registers or returns an existing counter
func (r *Registry) RegisterCounter(name, description string, labels map[string]string) *Counter {
	fullName := r.buildName(name)

	r.mu.Lock()
	defer r.mu.Unlock()

	if existing, ok := r.counters[fullName]; ok {
		return existing
	}

	c := NewCounter(fullName, description, labels)
	r.counters[fullName] = c
	return c
}

// RegisterGauge registers or returns an existing gauge
func (r *Registry) RegisterGauge(name, description string, labels map[string]string) *Gauge {
	fullName := r.buildName(name)

	r.mu.Lock()
	defer r.mu.Unlock()

	if existing, ok := r.gauges[fullName]; ok {
		return existing
	}

	g := NewGauge(fullName, description, labels)
	r.gauges[fullName] = g
	return g
}

// RegisterHistogram registers or returns an existing histogram
func (r *Registry) RegisterHistogram(name, description string, labels map[string]string, buckets []float64) *Histogram {
	fullName := r.buildName(name)

	r.mu.Lock()
	defer r.mu.Unlock()

	if existing, ok := r.histograms[fullName]; ok {
		return existing
	}

	h := NewHistogram(fullName, description, labels, buckets)
	r.histograms[fullName] = h
	return h
}

// ============================================================================
// Getter Methods
// ============================================================================

// GetCounter returns a counter by name
func (r *Registry) GetCounter(name string) (*Counter, bool) {
	fullName := r.buildName(name)

	r.mu.RLock()
	defer r.mu.RUnlock()

	c, ok := r.counters[fullName]
	return c, ok
}

// GetGauge returns a gauge by name
func (r *Registry) GetGauge(name string) (*Gauge, bool) {
	fullName := r.buildName(name)

	r.mu.RLock()
	defer r.mu.RUnlock()

	g, ok := r.gauges[fullName]
	return g, ok
}

// GetHistogram returns a histogram by name
func (r *Registry) GetHistogram(name string) (*Histogram, bool) {
	fullName := r.buildName(name)

	r.mu.RLock()
	defer r.mu.RUnlock()

	h, ok := r.histograms[fullName]
	return h, ok
}

// GetAll returns all metrics as a map of name→Metric
func (r *Registry) GetAll() map[string]Metric {
	r.mu.RLock()
	defer r.mu.RUnlock()

	all := make(map[string]Metric, len(r.counters)+len(r.gauges)+len(r.histograms))
	for name, c := range r.counters {
		all[name] = c
	}
	for name, g := range r.gauges {
		all[name] = g
	}
	for name, h := range r.histograms {
		all[name] = h
	}
	return all
}

// GetCounters returns all counters
func (r *Registry) GetCounters() map[string]*Counter {
	r.mu.RLock()
	defer r.mu.RUnlock()

	result := make(map[string]*Counter, len(r.counters))
	for k, v := range r.counters {
		result[k] = v
	}
	return result
}

// GetGauges returns all gauges
func (r *Registry) GetGauges() map[string]*Gauge {
	r.mu.RLock()
	defer r.mu.RUnlock()

	result := make(map[string]*Gauge, len(r.gauges))
	for k, v := range r.gauges {
		result[k] = v
	}
	return result
}

// GetHistograms returns all histograms
func (r *Registry) GetHistograms() map[string]*Histogram {
	r.mu.RLock()
	defer r.mu.RUnlock()

	result := make(map[string]*Histogram, len(r.histograms))
	for k, v := range r.histograms {
		result[k] = v
	}
	return result
}

// ============================================================================
// Management Methods
// ============================================================================

// Unregister removes a metric by name from all type maps
func (r *Registry) Unregister(name string) bool {
	fullName := r.buildName(name)

	r.mu.Lock()
	defer r.mu.Unlock()

	if _, ok := r.counters[fullName]; ok {
		delete(r.counters, fullName)
		return true
	}
	if _, ok := r.gauges[fullName]; ok {
		delete(r.gauges, fullName)
		return true
	}
	if _, ok := r.histograms[fullName]; ok {
		delete(r.histograms, fullName)
		return true
	}
	return false
}

// Reset resets all metrics to zero values
func (r *Registry) Reset() {
	r.mu.RLock()
	defer r.mu.RUnlock()

	for _, c := range r.counters {
		c.Reset()
	}
	for _, g := range r.gauges {
		g.Reset()
	}
	for _, h := range r.histograms {
		h.Reset()
	}
}

// Count returns the total number of registered metrics
func (r *Registry) Count() int {
	r.mu.RLock()
	defer r.mu.RUnlock()

	return len(r.counters) + len(r.gauges) + len(r.histograms)
}
