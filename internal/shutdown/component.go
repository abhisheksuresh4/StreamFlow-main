// Package shutdown provides coordinated graceful shutdown for all platform components.
package shutdown

import (
	"context"
	"sort"
	"sync"
	"time"
)

// Component is the uniform interface every platform component must implement
// to participate in coordinated shutdown.
type Component interface {
	// Name returns the unique identifier for log messages and registry lookup.
	Name() string
	// Shutdown stops the component cleanly. Implementations must respect ctx cancellation.
	Shutdown(ctx context.Context) error
	// IsRunning reports whether the component is currently active.
	IsRunning() bool
}

// ComponentInfo wraps a Component with shutdown-ordering metadata.
type ComponentInfo struct {
	Component Component
	// Priority determines shutdown order: lower value → shut down first.
	Priority int
	// Timeout overrides the coordinator's default per-component timeout.
	// Zero means use the coordinator default.
	Timeout time.Duration
	// Critical marks components whose failure aborts remaining shutdown steps.
	Critical bool
	// DependsOn lists component names that must be fully stopped first.
	// The coordinator validates this graph before starting.
	DependsOn []string
}

// ComponentRegistry holds every registered ComponentInfo in a thread-safe registry.
type ComponentRegistry struct {
	components []ComponentInfo
	mu         sync.RWMutex
}

// NewComponentRegistry returns an empty registry.
func NewComponentRegistry() *ComponentRegistry {
	return &ComponentRegistry{}
}

// Register adds a component to the registry.
// Duplicate names are allowed only if they differ in Priority; the coordinator
// will de-duplicate by highest priority when building the shutdown plan.
func (r *ComponentRegistry) Register(info ComponentInfo) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.components = append(r.components, info)
}

// GetAll returns a copy of all components, unsorted.
func (r *ComponentRegistry) GetAll() []ComponentInfo {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]ComponentInfo, len(r.components))
	copy(out, r.components)
	return out
}

// GetByName returns the first registered ComponentInfo with the given name.
func (r *ComponentRegistry) GetByName(name string) (ComponentInfo, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, c := range r.components {
		if c.Component.Name() == name {
			return c, true
		}
	}
	return ComponentInfo{}, false
}

// Count returns the number of registered components.
func (r *ComponentRegistry) Count() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.components)
}

// GetShutdownOrder returns components sorted ascending by Priority so that
// lower numbers shut down first (e.g. HTTP server at 1 before workers at 5).
func (r *ComponentRegistry) GetShutdownOrder() []ComponentInfo {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]ComponentInfo, len(r.components))
	copy(out, r.components)
	sort.Slice(out, func(i, j int) bool {
		return out[i].Priority < out[j].Priority
	})
	return out
}
