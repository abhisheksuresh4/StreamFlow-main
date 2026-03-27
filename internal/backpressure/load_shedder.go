// internal/backpressure/load_shedder.go
package backpressure

import (
	"strings"
	"sync"

	"streaming-platform-go/internal/models"
)

// ============================================================================
// Event Priority
// ============================================================================

// EventPriority defines the priority level of an event
type EventPriority int

const (
	PriorityCritical   EventPriority = 0 // Never shed
	PriorityHigh       EventPriority = 1 // Shed only under extreme load
	PriorityMedium     EventPriority = 2 // Shed under high load
	PriorityLow        EventPriority = 3 // First to be shed
	PriorityBestEffort EventPriority = 4 // Shed whenever load is elevated
)

func (ep EventPriority) String() string {
	switch ep {
	case PriorityCritical:
		return "critical"
	case PriorityHigh:
		return "high"
	case PriorityMedium:
		return "medium"
	case PriorityLow:
		return "low"
	case PriorityBestEffort:
		return "best_effort"
	default:
		return "unknown"
	}
}

// ParseEventPriority parses a priority from a string
func ParseEventPriority(s string) EventPriority {
	switch strings.ToLower(s) {
	case "critical":
		return PriorityCritical
	case "high":
		return PriorityHigh
	case "medium":
		return PriorityMedium
	case "low":
		return PriorityLow
	case "best_effort":
		return PriorityBestEffort
	default:
		return PriorityMedium
	}
}

// ============================================================================
// Priority Rule
// ============================================================================

// PriorityRule defines a rule for assigning priority to events
type PriorityRule struct {
	Name     string
	Field    string
	Pattern  string
	Priority EventPriority
}

// ============================================================================
// Shed Policy
// ============================================================================

// ShedPolicy defines when to shed each priority level
type ShedPolicy struct {
	BestEffortThreshold PressureLevel // When to shed best-effort events
	LowThreshold        PressureLevel // When to shed low priority
	MediumThreshold     PressureLevel // When to shed medium priority
	HighThreshold       PressureLevel // When to shed high priority
}

// DefaultShedPolicy returns the default shedding policy
func DefaultShedPolicy() ShedPolicy {
	return ShedPolicy{
		BestEffortThreshold: PressureMedium,
		LowThreshold:        PressureHigh,
		MediumThreshold:     PressureCritical,
		HighThreshold:       PressureLevel(100), // Never shed high priority
	}
}

// ============================================================================
// Load Shedder Config
// ============================================================================

// LoadShedderConfig holds configuration for the load shedder
type LoadShedderConfig struct {
	Name            string
	Enabled         bool
	PriorityRules   []PriorityRule
	ShedPolicy      ShedPolicy
	DefaultPriority EventPriority
}

// ============================================================================
// Load Shedder Stats
// ============================================================================

// LoadShedderStats holds statistics for the load shedder
type LoadShedderStats struct {
	EventsEvaluated    int64
	EventsAccepted     int64
	EventsShed         int64
	ShedByPriority     map[EventPriority]int64
	AcceptedByPriority map[EventPriority]int64
	CurrentPressure    PressureLevel
}

// ============================================================================
// Load Shedder
// ============================================================================

// LoadShedder implements priority-based event load shedding
type LoadShedder struct {
	name            string
	enabled         bool
	priorityRules   []PriorityRule
	shedPolicy      ShedPolicy
	defaultPriority EventPriority
	stats           LoadShedderStats
	mu              sync.RWMutex
}

// NewLoadShedder creates a new load shedder
func NewLoadShedder(config LoadShedderConfig) *LoadShedder {
	return &LoadShedder{
		name:            config.Name,
		enabled:         config.Enabled,
		priorityRules:   config.PriorityRules,
		shedPolicy:      config.ShedPolicy,
		defaultPriority: config.DefaultPriority,
		stats: LoadShedderStats{
			ShedByPriority:     make(map[EventPriority]int64),
			AcceptedByPriority: make(map[EventPriority]int64),
		},
	}
}

// ShouldAccept checks if an event should be accepted based on priority and pressure
func (ls *LoadShedder) ShouldAccept(event *models.Event, pressure PressureLevel) bool {
	ls.mu.Lock()
	ls.stats.EventsEvaluated++
	ls.stats.CurrentPressure = pressure
	ls.mu.Unlock()

	if !ls.enabled {
		ls.mu.Lock()
		ls.stats.EventsAccepted++
		ls.mu.Unlock()
		return true
	}

	priority := ls.AssignPriority(event)

	// Check if this priority should be shed at the current pressure
	shouldShed := ls.shouldShed(priority, pressure)

	ls.mu.Lock()
	if shouldShed {
		ls.stats.EventsShed++
		ls.stats.ShedByPriority[priority]++
	} else {
		ls.stats.EventsAccepted++
		ls.stats.AcceptedByPriority[priority]++
	}
	ls.mu.Unlock()

	return !shouldShed
}

// AssignPriority determines the priority of an event based on rules
func (ls *LoadShedder) AssignPriority(event *models.Event) EventPriority {
	ls.mu.RLock()
	rules := ls.priorityRules
	defaultPri := ls.defaultPriority
	ls.mu.RUnlock()

	for _, rule := range rules {
		if ls.matchRule(event, rule) {
			return rule.Priority
		}
	}
	return defaultPri
}

// AddRule adds a priority rule
func (ls *LoadShedder) AddRule(rule PriorityRule) {
	ls.mu.Lock()
	defer ls.mu.Unlock()
	ls.priorityRules = append(ls.priorityRules, rule)
}

// RemoveRule removes a priority rule by name
func (ls *LoadShedder) RemoveRule(name string) error {
	ls.mu.Lock()
	defer ls.mu.Unlock()

	for i, rule := range ls.priorityRules {
		if rule.Name == name {
			ls.priorityRules = append(ls.priorityRules[:i], ls.priorityRules[i+1:]...)
			return nil
		}
	}
	return ErrSourceNotFound
}

// SetPolicy updates the shedding policy
func (ls *LoadShedder) SetPolicy(policy ShedPolicy) {
	ls.mu.Lock()
	defer ls.mu.Unlock()
	ls.shedPolicy = policy
}

// GetStats returns load shedder statistics
func (ls *LoadShedder) GetStats() LoadShedderStats {
	ls.mu.RLock()
	defer ls.mu.RUnlock()

	shedByPri := make(map[EventPriority]int64)
	for k, v := range ls.stats.ShedByPriority {
		shedByPri[k] = v
	}

	acceptedByPri := make(map[EventPriority]int64)
	for k, v := range ls.stats.AcceptedByPriority {
		acceptedByPri[k] = v
	}

	return LoadShedderStats{
		EventsEvaluated:    ls.stats.EventsEvaluated,
		EventsAccepted:     ls.stats.EventsAccepted,
		EventsShed:         ls.stats.EventsShed,
		ShedByPriority:     shedByPri,
		AcceptedByPriority: acceptedByPri,
		CurrentPressure:    ls.stats.CurrentPressure,
	}
}

// Reset resets the load shedder statistics
func (ls *LoadShedder) Reset() {
	ls.mu.Lock()
	defer ls.mu.Unlock()
	ls.stats = LoadShedderStats{
		ShedByPriority:     make(map[EventPriority]int64),
		AcceptedByPriority: make(map[EventPriority]int64),
	}
}

// shouldShed determines if an event with the given priority should be shed
func (ls *LoadShedder) shouldShed(priority EventPriority, pressure PressureLevel) bool {
	ls.mu.RLock()
	policy := ls.shedPolicy
	ls.mu.RUnlock()

	switch priority {
	case PriorityCritical:
		return false // Never shed critical events
	case PriorityHigh:
		return pressure >= policy.HighThreshold
	case PriorityMedium:
		return pressure >= policy.MediumThreshold
	case PriorityLow:
		return pressure >= policy.LowThreshold
	case PriorityBestEffort:
		return pressure >= policy.BestEffortThreshold
	default:
		return false
	}
}

// matchRule checks if an event matches a priority rule using prefix matching
func (ls *LoadShedder) matchRule(event *models.Event, rule PriorityRule) bool {
	var fieldValue string

	switch rule.Field {
	case "type":
		fieldValue = event.Type
	case "stream_id":
		fieldValue = event.StreamID
	case "source":
		fieldValue = event.Metadata.Source
	default:
		return false
	}

	// Support wildcard suffix pattern like "system.*"
	pattern := rule.Pattern
	if strings.HasSuffix(pattern, ".*") {
		prefix := strings.TrimSuffix(pattern, ".*")
		return strings.HasPrefix(fieldValue, prefix+".")
	}
	if strings.HasSuffix(pattern, "*") {
		prefix := strings.TrimSuffix(pattern, "*")
		return strings.HasPrefix(fieldValue, prefix)
	}

	return fieldValue == pattern
}
