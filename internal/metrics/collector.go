// internal/metrics/collector.go
package metrics

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog/log"
)

// ============================================================================
// MetricSource Interface
// ============================================================================

// MetricSource is implemented by components that provide metrics
type MetricSource interface {
	CollectMetrics(registry *Registry)
	ComponentName() string
}

// ============================================================================
// MetricsConfig
// ============================================================================

// CollectorConfig holds collector configuration
type CollectorConfig struct {
	Enabled             bool          `yaml:"enabled"`
	CollectInterval     time.Duration `yaml:"collect_interval"`
	Prefix              string        `yaml:"prefix"`
	HistorySize         int           `yaml:"history_size"`
	EnableSystemMetrics bool          `yaml:"enable_system_metrics"`
}

// ============================================================================
// Collector
// ============================================================================

// Collector gathers metrics from all registered components periodically
type Collector struct {
	registry      *Registry
	config        *CollectorConfig
	components    []MetricSource
	ctx           context.Context
	cancel        context.CancelFunc
	wg            sync.WaitGroup
	running       atomic.Bool
	mu            sync.RWMutex
	startTime     time.Time
	lastCollected time.Time
}

// NewCollector creates a new metrics collector
func NewCollector(config *CollectorConfig) *Collector {
	if config.CollectInterval == 0 {
		config.CollectInterval = 5 * time.Second
	}
	if config.Prefix == "" {
		config.Prefix = "streaming"
	}
	if config.HistorySize == 0 {
		config.HistorySize = 360
	}

	ctx, cancel := context.WithCancel(context.Background())

	return &Collector{
		registry:   NewRegistry(config.Prefix),
		config:     config,
		components: make([]MetricSource, 0),
		ctx:        ctx,
		cancel:     cancel,
		startTime:  time.Now(),
	}
}

// Start begins periodic metric collection
func (c *Collector) Start() error {
	if c.running.Load() {
		return ErrCollectorAlreadyRunning
	}

	c.running.Store(true)
	c.startTime = time.Now()

	// Register system metrics gauges
	if c.config.EnableSystemMetrics {
		c.registerSystemMetrics()
	}

	// Start collection loop
	c.wg.Add(1)
	go c.collectLoop()

	log.Info().
		Dur("interval", c.config.CollectInterval).
		Str("prefix", c.config.Prefix).
		Bool("system_metrics", c.config.EnableSystemMetrics).
		Msg("Metrics collector started")

	return nil
}

// Stop gracefully stops the collector
func (c *Collector) Stop(ctx context.Context) error {
	if !c.running.CompareAndSwap(true, false) {
		return nil
	}

	c.cancel()

	done := make(chan struct{})
	go func() {
		c.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		log.Info().Msg("Metrics collector stopped")
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Shutdown implements the component interface
func (c *Collector) Shutdown(ctx context.Context) error {
	return c.Stop(ctx)
}

// Name returns the component name
func (c *Collector) Name() string { return "MetricsCollector" }

// RegisterSource adds a metric source to the collector
func (c *Collector) RegisterSource(source MetricSource) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.components = append(c.components, source)

	log.Debug().
		Str("source", source.ComponentName()).
		Msg("Registered metric source")
}

// UnregisterSource removes a metric source by name
func (c *Collector) UnregisterSource(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	for i, s := range c.components {
		if s.ComponentName() == name {
			c.components = append(c.components[:i], c.components[i+1:]...)
			break
		}
	}
}

// GetRegistry returns the metric registry
func (c *Collector) GetRegistry() *Registry { return c.registry }

// Collect triggers a manual metric collection from all sources
func (c *Collector) Collect() {
	c.collectAll()
}

// IsRunning returns whether the collector is running
func (c *Collector) IsRunning() bool { return c.running.Load() }

// GetUptime returns how long the collector has been running
func (c *Collector) GetUptime() time.Duration { return time.Since(c.startTime) }

// GetStartTime returns when the collector started
func (c *Collector) GetStartTime() time.Time { return c.startTime }

// GetLastCollected returns the timestamp of the last collection
func (c *Collector) GetLastCollected() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.lastCollected
}

// ============================================================================
// Private Methods
// ============================================================================

// collectLoop runs periodic collection
func (c *Collector) collectLoop() {
	defer c.wg.Done()

	ticker := time.NewTicker(c.config.CollectInterval)
	defer ticker.Stop()

	// Initial collection
	c.collectAll()

	for {
		select {
		case <-c.ctx.Done():
			return
		case <-ticker.C:
			c.collectAll()
		}
	}
}

// collectAll collects metrics from all sources
func (c *Collector) collectAll() {
	c.mu.RLock()
	sources := make([]MetricSource, len(c.components))
	copy(sources, c.components)
	c.mu.RUnlock()

	for _, source := range sources {
		func() {
			defer func() {
				if r := recover(); r != nil {
					log.Error().
						Interface("panic", r).
						Str("source", source.ComponentName()).
						Msg("Panic during metric collection")
				}
			}()
			source.CollectMetrics(c.registry)
		}()
	}

	// Collect system metrics
	if c.config.EnableSystemMetrics {
		c.collectSystemMetrics()
	}

	c.mu.Lock()
	c.lastCollected = time.Now()
	c.mu.Unlock()
}

// registerSystemMetrics pre-registers system metric gauges
func (c *Collector) registerSystemMetrics() {
	c.registry.RegisterGauge("system_goroutines", "Active goroutine count", nil)
	c.registry.RegisterGauge("system_memory_alloc_bytes", "Currently allocated memory", nil)
	c.registry.RegisterGauge("system_memory_total_alloc_bytes", "Total allocated memory", nil)
	c.registry.RegisterGauge("system_memory_sys_bytes", "Memory obtained from OS", nil)
	c.registry.RegisterCounter("system_gc_runs_total", "Garbage collection runs", nil)
	c.registry.RegisterGauge("system_cpu_count", "Available CPU cores", nil)
	c.registry.RegisterGauge("system_uptime_seconds", "System uptime", nil)
}

// collectSystemMetrics collects Go runtime metrics
func (c *Collector) collectSystemMetrics() {
	var memStats runtime.MemStats
	runtime.ReadMemStats(&memStats)

	if g, ok := c.registry.GetGauge("system_goroutines"); ok {
		g.Set(float64(runtime.NumGoroutine()))
	}
	if g, ok := c.registry.GetGauge("system_memory_alloc_bytes"); ok {
		g.Set(float64(memStats.Alloc))
	}
	if g, ok := c.registry.GetGauge("system_memory_total_alloc_bytes"); ok {
		g.Set(float64(memStats.TotalAlloc))
	}
	if g, ok := c.registry.GetGauge("system_memory_sys_bytes"); ok {
		g.Set(float64(memStats.Sys))
	}
	if counter, ok := c.registry.GetCounter("system_gc_runs_total"); ok {
		counter.value.Store(int64(memStats.NumGC))
	}
	if g, ok := c.registry.GetGauge("system_cpu_count"); ok {
		g.Set(float64(runtime.NumCPU()))
	}
	if g, ok := c.registry.GetGauge("system_uptime_seconds"); ok {
		g.Set(c.GetUptime().Seconds())
	}
}

// ============================================================================
// Errors
// ============================================================================

// Collector-specific errors
var (
	ErrCollectorNotRunning     = errorString("collector is not running")
	ErrCollectorAlreadyRunning = errorString("collector is already running")
)

type errorString string

func (e errorString) Error() string { return string(e) }
