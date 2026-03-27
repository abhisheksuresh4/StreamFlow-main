// internal/processor/processor.go
package processor

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"streaming-platform-go/internal/models"

	"github.com/google/uuid"
)

// ============================================================================
// Errors
// ============================================================================

var (
	ErrFilteredOut       = errors.New("event filtered out")
	ErrNilEvent          = errors.New("event cannot be nil")
	ErrProcessorDisabled = errors.New("processor is disabled")
)

// ============================================================================
// Processor Interface
// ============================================================================

// Processor defines the interface for event processors
type Processor interface {
	Name() string
	IsEnabled() bool
	GetStats() ProcessorStats
	Process(ctx context.Context, event *models.Event) (*models.Event, error)
}

// ProcessorStats holds statistics for a processor
type ProcessorStats struct {
	ProcessedCount int64
	FilteredCount  int64
	LastProcessed  string
}

// ============================================================================
// Filter Types
// ============================================================================

// FilterMode defines whether the filter includes or excludes matching events
type FilterMode string

const (
	FilterModeInclude FilterMode = "include"
	FilterModeExclude FilterMode = "exclude"
)

// Filter operator constants
const (
	OpEquals = "equals"
	OpSuffix = "suffix"
)

// FilterRule defines a single filter rule
type FilterRule struct {
	Field    string
	Operator string
	Value    interface{}
}

// ============================================================================
// Enrich Types
// ============================================================================

// Enrich type constants
const (
	EnrichAddTimestamp = "add_timestamp"
	EnrichAddServerID  = "add_server_id"
	EnrichAddMetadata  = "add_metadata"
	EnrichCopyField    = "copy_field"
)

// EnrichRule defines a single enrichment rule
type EnrichRule struct {
	Type   string
	Field  string
	Value  interface{}
	Source string
}

// ============================================================================
// Transform Types
// ============================================================================

// Transform type constants
const (
	TransformSet       = "set"
	TransformUppercase = "uppercase"
)

// TransformRule defines a single transformation rule
type TransformRule struct {
	Type  string
	Field string
	Value interface{}
}

// ============================================================================
// Base Processor (shared fields)
// ============================================================================

type baseProcessor struct {
	name    string
	enabled bool
	mu      sync.RWMutex
	stats   ProcessorStats
}

func (b *baseProcessor) Name() string {
	return b.name
}

func (b *baseProcessor) IsEnabled() bool {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.enabled
}

func (b *baseProcessor) Enable() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.enabled = true
}

func (b *baseProcessor) Disable() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.enabled = false
}

func (b *baseProcessor) GetStats() ProcessorStats {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.stats
}

func (b *baseProcessor) recordProcessed() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.stats.ProcessedCount++
	b.stats.LastProcessed = time.Now().Format(time.RFC3339)
}

func (b *baseProcessor) recordFiltered() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.stats.FilteredCount++
}

// ============================================================================
// FilterProcessor
// ============================================================================

// FilterProcessor filters events based on rules
type FilterProcessor struct {
	baseProcessor
	mode  FilterMode
	rules []FilterRule
}

// NewFilterProcessor creates a new filter processor
func NewFilterProcessor(name string, mode FilterMode, rules []FilterRule) (*FilterProcessor, error) {
	return &FilterProcessor{
		baseProcessor: baseProcessor{
			name:    name,
			enabled: true,
		},
		mode:  mode,
		rules: rules,
	}, nil
}

// Process evaluates the event against filter rules
func (f *FilterProcessor) Process(ctx context.Context, event *models.Event) (*models.Event, error) {
	if event == nil {
		return nil, ErrNilEvent
	}

	if !f.IsEnabled() {
		return event, nil
	}

	// If no rules, include mode passes all, exclude mode blocks all
	if len(f.rules) == 0 {
		if f.mode == FilterModeInclude {
			f.recordProcessed()
			return event, nil
		}
		f.recordFiltered()
		return nil, ErrFilteredOut
	}

	matches := f.matchesRules(event)

	switch f.mode {
	case FilterModeInclude:
		if matches {
			f.recordProcessed()
			return event, nil
		}
		f.recordFiltered()
		return nil, ErrFilteredOut
	case FilterModeExclude:
		if matches {
			f.recordFiltered()
			return nil, ErrFilteredOut
		}
		f.recordProcessed()
		return event, nil
	default:
		f.recordProcessed()
		return event, nil
	}
}

func (f *FilterProcessor) matchesRules(event *models.Event) bool {
	for _, rule := range f.rules {
		val, ok := getFieldValue(event, rule.Field)
		if !ok {
			continue
		}
		if matchValue(val, rule.Operator, rule.Value) {
			return true
		}
	}
	return false
}

func matchValue(actual interface{}, op string, expected interface{}) bool {
	switch op {
	case OpEquals:
		return fmt.Sprintf("%v", actual) == fmt.Sprintf("%v", expected)
	case OpSuffix:
		return strings.HasSuffix(fmt.Sprintf("%v", actual), fmt.Sprintf("%v", expected))
	default:
		return false
	}
}

// ============================================================================
// EnricherProcessor
// ============================================================================

// EnricherProcessor enriches events by adding fields
type EnricherProcessor struct {
	baseProcessor
	rules []EnrichRule
}

// NewEnricherProcessor creates a new enricher processor
func NewEnricherProcessor(name string, rules []EnrichRule) *EnricherProcessor {
	return &EnricherProcessor{
		baseProcessor: baseProcessor{
			name:    name,
			enabled: true,
		},
		rules: rules,
	}
}

// Process enriches the event
func (e *EnricherProcessor) Process(ctx context.Context, event *models.Event) (*models.Event, error) {
	if event == nil {
		return nil, ErrNilEvent
	}

	if !e.IsEnabled() {
		return event, nil
	}

	e.recordProcessed()

	if event.Payload == nil {
		event.Payload = make(map[string]interface{})
	}

	for _, rule := range e.rules {
		switch rule.Type {
		case EnrichAddTimestamp:
			field := rule.Field
			if field == "" {
				field = "timestamp"
			}
			event.Payload[field] = time.Now().Format(time.RFC3339)
		case EnrichAddServerID:
			field := rule.Field
			if field == "" {
				field = "server_id"
			}
			event.Payload[field] = uuid.New().String()
		case EnrichAddMetadata:
			// Store in Metadata.Tags (not Payload)
			if strVal, ok := rule.Value.(string); ok {
				if event.Metadata.Tags == nil {
					event.Metadata.Tags = make(map[string]string)
				}
				event.Metadata.Tags[rule.Field] = strVal
			}
		case EnrichCopyField:
			if val, ok := getFieldValue(event, rule.Source); ok {
				event.Payload[rule.Field] = val
			}
		}
	}

	return event, nil
}

// ============================================================================
// TransformProcessor
// ============================================================================

// TransformProcessor transforms event fields
type TransformProcessor struct {
	baseProcessor
	rules []TransformRule
}

// NewTransformProcessor creates a new transform processor
func NewTransformProcessor(name string, rules []TransformRule) *TransformProcessor {
	return &TransformProcessor{
		baseProcessor: baseProcessor{
			name:    name,
			enabled: true,
		},
		rules: rules,
	}
}

// Process applies transformations to the event
func (t *TransformProcessor) Process(ctx context.Context, event *models.Event) (*models.Event, error) {
	if event == nil {
		return nil, ErrNilEvent
	}

	if !t.IsEnabled() {
		return event, nil
	}

	t.recordProcessed()

	if event.Payload == nil {
		event.Payload = make(map[string]interface{})
	}

	for _, rule := range t.rules {
		switch rule.Type {
		case TransformSet:
			event.Payload[rule.Field] = rule.Value
		case TransformUppercase:
			if val, ok := event.Payload[rule.Field]; ok {
				if str, ok := val.(string); ok {
					event.Payload[rule.Field] = strings.ToUpper(str)
				}
			}
		}
	}

	return event, nil
}

// ============================================================================
// Helper Functions
// ============================================================================

// getFieldValue extracts a value from an event using dot-notation path
func getFieldValue(event *models.Event, path string) (interface{}, bool) {
	if path == "" {
		return nil, false
	}

	parts := strings.SplitN(path, ".", 2)

	switch parts[0] {
	case "id":
		return event.ID, true
	case "type":
		return event.Type, true
	case "stream_id":
		return event.StreamID, true
	case "timestamp":
		return event.Timestamp, true
	case "metadata":
		if len(parts) == 1 {
			return event.Metadata, true
		}
		return getMetadataField(event, parts[1])
	case "payload":
		if len(parts) == 1 {
			return event.Payload, event.Payload != nil
		}
		if event.Payload == nil {
			return nil, false
		}
		val, ok := event.Payload[parts[1]]
		return val, ok
	default:
		// Try payload directly
		if event.Payload != nil {
			val, ok := event.Payload[path]
			return val, ok
		}
		return nil, false
	}
}

// getMetadataField extracts a value from event metadata using dot-notation
func getMetadataField(event *models.Event, path string) (interface{}, bool) {
	parts := strings.SplitN(path, ".", 2)

	switch parts[0] {
	case "request_id":
		return event.Metadata.RequestID, true
	case "source":
		return event.Metadata.Source, true
	case "tags":
		if len(parts) == 1 {
			if event.Metadata.Tags == nil {
				return nil, false
			}
			return event.Metadata.Tags, true
		}
		if event.Metadata.Tags == nil {
			return nil, false
		}
		val, ok := event.Metadata.Tags[parts[1]]
		if !ok {
			return nil, false
		}
		return val, true
	default:
		return nil, false
	}
}

// toFloat64 converts a value to float64
func toFloat64(v interface{}) float64 {
	switch val := v.(type) {
	case float64:
		return val
	case float32:
		return float64(val)
	case int:
		return float64(val)
	case int64:
		return float64(val)
	case int32:
		return float64(val)
	case string:
		f, _ := strconv.ParseFloat(val, 64)
		return f
	default:
		return 0
	}
}

// createEvent is a test helper that creates an event with a payload
func createEvent(payload map[string]interface{}) *models.Event {
	return &models.Event{
		ID:        uuid.New().String(),
		Type:      "test",
		StreamID:  "test-stream",
		Payload:   payload,
		Timestamp: time.Now(),
	}
}
