package analytics

import (
	"fmt"
	"sort"
	"streaming-platform-go/internal/models"
	"strings"
	"sync"
)

// Dimension defines a grouping dimension.
type Dimension struct {
	Name      string `json:"name" yaml:"name"`
	Field     string `json:"field" yaml:"field"`
	MaxGroups int    `json:"max_groups,omitempty" yaml:"max_groups,omitempty"`
}

// GroupKey represents a unique group identity.
type GroupKey struct {
	Values map[string]string
	Hash   string
}

// Grouper groups events by configurable dimensions.
type Grouper struct {
	dimensions []Dimension
	mu         sync.RWMutex
}

// NewGrouper creates a new grouper with the given dimensions.
func NewGrouper(dimensions []Dimension) *Grouper {
	return &Grouper{
		dimensions: dimensions,
	}
}

// GetGroupKey extracts a group key from an event.
func (g *Grouper) GetGroupKey(event *models.Event) GroupKey {
	g.mu.RLock()
	defer g.mu.RUnlock()

	values := make(map[string]string, len(g.dimensions))
	for _, dim := range g.dimensions {
		val := extractDimensionValue(event, dim.Field)
		values[dim.Name] = val
	}

	return GroupKey{
		Values: values,
		Hash:   computeHash(values),
	}
}

// AddDimension adds a new dimension.
func (g *Grouper) AddDimension(dim Dimension) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.dimensions = append(g.dimensions, dim)
}

// RemoveDimension removes a dimension by name.
func (g *Grouper) RemoveDimension(name string) error {
	g.mu.Lock()
	defer g.mu.Unlock()

	for i, d := range g.dimensions {
		if d.Name == name {
			g.dimensions = append(g.dimensions[:i], g.dimensions[i+1:]...)
			return nil
		}
	}
	return fmt.Errorf("dimension %q not found", name)
}

// GetDimensions returns a copy of current dimensions.
func (g *Grouper) GetDimensions() []Dimension {
	g.mu.RLock()
	defer g.mu.RUnlock()

	result := make([]Dimension, len(g.dimensions))
	copy(result, g.dimensions)
	return result
}

// computeHash computes a deterministic hash for a group key.
func computeHash(values map[string]string) string {
	keys := make([]string, 0, len(values))
	for k := range values {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+"="+values[k])
	}
	return strings.Join(parts, "|")
}

// extractDimensionValue extracts a value from an event for a dimension field.
func extractDimensionValue(event *models.Event, field string) string {
	switch field {
	case "type":
		return event.Type
	case "stream_id":
		return event.StreamID
	}

	parts := strings.SplitN(field, ".", 2)
	switch parts[0] {
	case "payload":
		if len(parts) < 2 || event.Payload == nil {
			return ""
		}
		val, ok := getNestedString(event.Payload, parts[1])
		if !ok {
			return ""
		}
		return val
	case "metadata":
		if len(parts) < 2 || event.Metadata.Tags == nil {
			return ""
		}
		val, ok := event.Metadata.Tags[parts[1]]
		if !ok {
			return ""
		}
		return val
	default:
		if event.Payload != nil {
			val, ok := getNestedString(event.Payload, field)
			if ok {
				return val
			}
		}
		return ""
	}
}
