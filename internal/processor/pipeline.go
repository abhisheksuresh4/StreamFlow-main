// internal/processor/pipeline.go
package processor

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"streaming-platform-go/internal/metrics"
	"streaming-platform-go/internal/models"
)

// ============================================================================
// Pipeline
// ============================================================================

// Pipeline chains multiple processors together
type Pipeline struct {
	processors []Processor
	enabled    bool
	mu         sync.RWMutex
}

// NewPipeline creates a new processing pipeline from processors
func NewPipeline(processors ...Processor) *Pipeline {
	return &Pipeline{
		processors: processors,
		enabled:    true,
	}
}

// Process runs the event through all processors in order
func (p *Pipeline) Process(ctx context.Context, event *models.Event) (*models.Event, error) {
	if event == nil {
		return nil, ErrNilEvent
	}

	p.mu.RLock()
	enabled := p.enabled
	p.mu.RUnlock()

	if !enabled {
		return nil, ErrProcessorDisabled
	}

	current := event
	for _, proc := range p.processors {
		result, err := proc.Process(ctx, current)
		if err != nil {
			if errors.Is(err, ErrFilteredOut) {
				return nil, ErrFilteredOut
			}
			return nil, err
		}
		current = result
	}

	return current, nil
}

// Disable disables the pipeline
func (p *Pipeline) Disable() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.enabled = false
}

// Enable enables the pipeline
func (p *Pipeline) Enable() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.enabled = true
}

// ============================================================================
// WorkerPool
// ============================================================================

// PoolStats holds worker pool statistics
type PoolStats struct {
	EventsProcessed int64
	EventsFailed    int64
	EventsDropped   int64
	EventsFiltered  int64
}

// WorkerPool manages worker goroutines for processing events
type WorkerPool struct {
	pipeline *Pipeline
	input    <-chan *models.Event
	output   chan<- *models.Event
	workers  int
	stats    PoolStats
	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup
}

// NewWorkerPool creates a new worker pool
func NewWorkerPool(pipeline *Pipeline, input <-chan *models.Event, output chan<- *models.Event, workers int) *WorkerPool {
	ctx, cancel := context.WithCancel(context.Background())
	return &WorkerPool{
		pipeline: pipeline,
		input:    input,
		output:   output,
		workers:  workers,
		ctx:      ctx,
		cancel:   cancel,
	}
}

// Start starts all workers
func (wp *WorkerPool) Start() {
	for i := 0; i < wp.workers; i++ {
		wp.wg.Add(1)
		go wp.worker()
	}
}

// Stop stops all workers
func (wp *WorkerPool) Stop() {
	wp.cancel()
	wp.wg.Wait()
}

// GetStats returns pool statistics
func (wp *WorkerPool) GetStats() PoolStats {
	return PoolStats{
		EventsProcessed: atomic.LoadInt64(&wp.stats.EventsProcessed),
		EventsFailed:    atomic.LoadInt64(&wp.stats.EventsFailed),
		EventsDropped:   atomic.LoadInt64(&wp.stats.EventsDropped),
		EventsFiltered:  atomic.LoadInt64(&wp.stats.EventsFiltered),
	}
}

func (wp *WorkerPool) worker() {
	defer wp.wg.Done()

	for {
		select {
		case <-wp.ctx.Done():
			return
		case event, ok := <-wp.input:
			if !ok {
				return
			}
			wp.processEvent(event)
		}
	}
}

func (wp *WorkerPool) processEvent(event *models.Event) {
	var result *models.Event
	var err error

	func() {
		defer func() {
			if r := recover(); r != nil {
				err = fmt.Errorf("panic in processor: %v", r)
			}
		}()
		result, err = wp.pipeline.Process(wp.ctx, event)
	}()

	if err != nil {
		if errors.Is(err, ErrFilteredOut) {
			atomic.AddInt64(&wp.stats.EventsFiltered, 1)
		} else {
			atomic.AddInt64(&wp.stats.EventsFailed, 1)
		}
		return
	}

	atomic.AddInt64(&wp.stats.EventsProcessed, 1)

	// Non-blocking send to output
	select {
	case wp.output <- result:
	default:
		atomic.AddInt64(&wp.stats.EventsDropped, 1)
	}
}

// ============================================================================
// PoolManager (used by main.go)
// ============================================================================

// StreamProvider interface for getting stream channels
type StreamProvider interface {
	GetAllStreams() []*models.Stream
	StreamExists(streamID string) bool
}

// PoolManagerConfig holds pool manager configuration
type PoolManagerConfig struct {
	WorkersPerStream int
	OutputBufferSize int
	AutoCreatePools  bool
}

// PoolManager manages worker pools for all streams
type PoolManager struct {
	config   PoolManagerConfig
	provider StreamProvider
	pipeline *Pipeline
	pools    map[string]*WorkerPool
	outputs  map[string]chan *models.Event
	mu       sync.RWMutex
	running  atomic.Bool
}

// NewPoolManager creates a new pool manager
func NewPoolManager(config PoolManagerConfig, provider StreamProvider, pipeline *Pipeline) *PoolManager {
	return &PoolManager{
		config:   config,
		provider: provider,
		pipeline: pipeline,
		pools:    make(map[string]*WorkerPool),
		outputs:  make(map[string]chan *models.Event),
	}
}

// Start starts the pool manager
func (pm *PoolManager) Start() error {
	if pm.running.Load() {
		return errors.New("pool manager already running")
	}

	pm.running.Store(true)

	// Create pools for existing streams
	streams := pm.provider.GetAllStreams()
	for _, stream := range streams {
		pm.createPool(stream.ID, stream.Channel)
	}

	return nil
}

// Shutdown stops all pools
func (pm *PoolManager) Shutdown(ctx context.Context) error {
	if !pm.running.CompareAndSwap(true, false) {
		return nil
	}

	pm.mu.Lock()
	defer pm.mu.Unlock()

	for _, pool := range pm.pools {
		pool.Stop()
	}

	// Close output channels
	for _, ch := range pm.outputs {
		close(ch)
	}

	return nil
}

// GetAllOutputChannels returns all output channels keyed by stream ID
func (pm *PoolManager) GetAllOutputChannels() map[string]<-chan *models.Event {
	pm.mu.RLock()
	defer pm.mu.RUnlock()

	result := make(map[string]<-chan *models.Event)
	for id, ch := range pm.outputs {
		result[id] = ch
	}
	return result
}

func (pm *PoolManager) createPool(streamID string, input <-chan *models.Event) {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	output := make(chan *models.Event, pm.config.OutputBufferSize)
	pool := NewWorkerPool(pm.pipeline, input, output, pm.config.WorkersPerStream)
	pool.Start()

	pm.pools[streamID] = pool
	pm.outputs[streamID] = output
}

// ============================================================================
// MetricSource Implementation (Phase 6)
// ============================================================================

// CollectMetrics implements metrics.MetricSource
func (pm *PoolManager) CollectMetrics(registry *metrics.Registry) {
	pm.mu.RLock()
	defer pm.mu.RUnlock()

	var totalProcessed, totalFailed, totalDropped, totalFiltered int64
	for _, pool := range pm.pools {
		stats := pool.GetStats()
		totalProcessed += stats.EventsProcessed
		totalFailed += stats.EventsFailed
		totalDropped += stats.EventsDropped
		totalFiltered += stats.EventsFiltered
	}

	registry.RegisterGauge("processor_events_processed", "Total events processed by workers", nil).
		Set(float64(totalProcessed))
	registry.RegisterGauge("processor_events_succeeded", "Total events successfully processed", nil).
		Set(float64(totalProcessed - totalFailed))
	registry.RegisterGauge("processor_events_failed", "Total events that failed processing", nil).
		Set(float64(totalFailed))
	registry.RegisterGauge("processor_events_filtered", "Total events filtered out", nil).
		Set(float64(totalFiltered))
	registry.RegisterGauge("processor_active_workers", "Number of active worker pools", nil).
		Set(float64(len(pm.pools) * pm.config.WorkersPerStream))
	registry.RegisterGauge("processor_queue_depth", "Total output queue depth", nil).
		Set(float64(totalDropped))
}

// ComponentName implements metrics.MetricSource
func (pm *PoolManager) ComponentName() string {
	return "ProcessorPoolManager"
}

// Name implements shutdown.Component
func (pm *PoolManager) Name() string {
	return "ProcessorPoolManager"
}

// IsRunning returns true if the pool manager is currently running
func (pm *PoolManager) IsRunning() bool {
	return pm.running.Load()
}
