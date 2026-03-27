// internal/metrics/exporter.go
package metrics

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"sort"
	"strings"
	"time"
)

// ============================================================================
// Exporter Configuration
// ============================================================================

// ExporterConfig holds exporter endpoint paths
type ExporterConfig struct {
	MetricsPath string `yaml:"metrics_path"`
	StatsPath   string `yaml:"stats_path"`
	HealthPath  string `yaml:"health_path"`
	ReadyPath   string `yaml:"ready_path"`
	LivePath    string `yaml:"live_path"`
}

// ============================================================================
// Exporter
// ============================================================================

// Exporter provides HTTP handlers for metrics, stats, and health
type Exporter struct {
	collector       *Collector
	snapshotHistory *SnapshotHistory
	healthChecker   *HealthChecker
	config          *ExporterConfig
}

// NewExporter creates a new exporter
func NewExporter(collector *Collector, snapshotHistory *SnapshotHistory, healthChecker *HealthChecker, config *ExporterConfig) *Exporter {
	if config.MetricsPath == "" {
		config.MetricsPath = "/metrics"
	}
	if config.StatsPath == "" {
		config.StatsPath = "/stats"
	}
	if config.HealthPath == "" {
		config.HealthPath = "/health"
	}
	if config.ReadyPath == "" {
		config.ReadyPath = "/health/ready"
	}
	if config.LivePath == "" {
		config.LivePath = "/health/live"
	}

	return &Exporter{
		collector:       collector,
		snapshotHistory: snapshotHistory,
		healthChecker:   healthChecker,
		config:          config,
	}
}

// RegisterRoutes registers all exporter routes on the given mux
func (e *Exporter) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc(e.config.MetricsPath, e.HandleMetrics)
	mux.HandleFunc(e.config.StatsPath, e.HandleStats)
	mux.HandleFunc(e.config.StatsPath+"/snapshot", e.HandleSnapshot)
	mux.HandleFunc(e.config.StatsPath+"/history", e.HandleHistory)
	mux.HandleFunc(e.config.StatsPath+"/streams", e.HandleStreamStats)
	mux.HandleFunc(e.config.StatsPath+"/consumers", e.HandleConsumerStats)
	mux.HandleFunc(e.config.HealthPath, e.HandleHealth)
	mux.HandleFunc(e.config.ReadyPath, e.HandleReady)
	mux.HandleFunc(e.config.LivePath, e.HandleLive)
}

// ============================================================================
// HTTP Handlers
// ============================================================================

// HandleMetrics serves Prometheus-format metrics
func (e *Exporter) HandleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	output := e.formatPrometheus(e.collector.GetRegistry())
	fmt.Fprint(w, output)
}

// HandleStats serves JSON statistics
func (e *Exporter) HandleStats(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// Take fresh snapshot
	snap := TakeSnapshot(e.collector)

	// Compute derived metrics
	prev := e.snapshotHistory.Latest()
	if prev != nil {
		snap.Derived = ComputeDerived(snap, prev)
	}

	response := map[string]interface{}{
		"timestamp": snap.Timestamp.Format(time.RFC3339),
		"uptime":    snap.Uptime.String(),
		"ingestion": snap.Ingestion,
		"broker":    snap.Broker,
		"processor": snap.Processor,
		"delivery":  snap.Delivery,
		"system":    snap.System,
		"derived":   snap.Derived,
	}

	e.writeJSON(w, http.StatusOK, response)
}

// HandleSnapshot serves the current system snapshot
func (e *Exporter) HandleSnapshot(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	snap := TakeSnapshot(e.collector)
	prev := e.snapshotHistory.Latest()
	if prev != nil {
		snap.Derived = ComputeDerived(snap, prev)
	}

	e.writeJSON(w, http.StatusOK, snap)
}

// HandleHistory serves snapshot history
func (e *Exporter) HandleHistory(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	snapshots := e.snapshotHistory.GetAll()
	response := map[string]interface{}{
		"count":     len(snapshots),
		"snapshots": snapshots,
	}

	e.writeJSON(w, http.StatusOK, response)
}

// HandleStreamStats serves per-stream statistics
func (e *Exporter) HandleStreamStats(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	snap := TakeSnapshot(e.collector)
	e.writeJSON(w, http.StatusOK, map[string]interface{}{
		"active_streams": snap.Broker.ActiveStreams,
		"streams":        snap.Broker.StreamDetails,
	})
}

// HandleConsumerStats serves consumer statistics
func (e *Exporter) HandleConsumerStats(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	snap := TakeSnapshot(e.collector)
	e.writeJSON(w, http.StatusOK, map[string]interface{}{
		"active_consumers":     snap.Delivery.ActiveConsumers,
		"active_subscriptions": snap.Delivery.ActiveSubscriptions,
		"events_broadcast":     snap.Delivery.EventsBroadcast,
		"events_delivered":     snap.Delivery.EventsDelivered,
		"events_dropped":       snap.Delivery.EventsDropped,
	})
}

// HandleHealth serves full health check results
func (e *Exporter) HandleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	health := e.healthChecker.CheckAll(context.Background())
	health.Uptime = e.collector.GetUptime()

	status := http.StatusOK
	if health.Status == HealthStatusUnhealthy {
		status = http.StatusServiceUnavailable
	}

	// Format component durations to ms for JSON
	components := make(map[string]interface{})
	for name, result := range health.Components {
		components[name] = map[string]interface{}{
			"status":      result.Status,
			"message":     result.Message,
			"duration_ms": float64(result.Duration.Microseconds()) / 1000.0,
			"details":     result.Details,
		}
	}

	response := map[string]interface{}{
		"status":     health.Status,
		"version":    health.Version,
		"uptime":     health.Uptime.String(),
		"timestamp":  health.Timestamp.Format(time.RFC3339),
		"components": components,
	}

	e.writeJSON(w, status, response)
}

// HandleReady serves readiness probe
func (e *Exporter) HandleReady(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	if e.healthChecker.IsReady(context.Background()) {
		e.writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
	} else {
		e.writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not ready"})
	}
}

// HandleLive serves liveness probe
func (e *Exporter) HandleLive(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	if e.healthChecker.IsLive(context.Background()) {
		e.writeJSON(w, http.StatusOK, map[string]string{"status": "alive"})
	} else {
		e.writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "dead"})
	}
}

// ============================================================================
// Private Methods
// ============================================================================

// formatPrometheus formats all registry metrics in Prometheus text format
func (e *Exporter) formatPrometheus(registry *Registry) string {
	var sb strings.Builder

	// Format counters
	counters := registry.GetCounters()
	names := make([]string, 0, len(counters))
	for name := range counters {
		names = append(names, name)
	}
	sort.Strings(names)

	for _, name := range names {
		c := counters[name]
		sb.WriteString(fmt.Sprintf("# HELP %s %s\n", name, c.Description()))
		sb.WriteString(fmt.Sprintf("# TYPE %s counter\n", name))
		sb.WriteString(fmt.Sprintf("%s%s %.0f\n", name, formatLabels(c.Labels()), c.Value()))
		sb.WriteString("\n")
	}

	// Format gauges
	gauges := registry.GetGauges()
	names = make([]string, 0, len(gauges))
	for name := range gauges {
		names = append(names, name)
	}
	sort.Strings(names)

	for _, name := range names {
		g := gauges[name]
		sb.WriteString(fmt.Sprintf("# HELP %s %s\n", name, g.Description()))
		sb.WriteString(fmt.Sprintf("# TYPE %s gauge\n", name))
		sb.WriteString(fmt.Sprintf("%s%s %g\n", name, formatLabels(g.Labels()), g.Value()))
		sb.WriteString("\n")
	}

	// Format histograms
	histograms := registry.GetHistograms()
	names = make([]string, 0, len(histograms))
	for name := range histograms {
		names = append(names, name)
	}
	sort.Strings(names)

	for _, name := range names {
		h := histograms[name]
		sb.WriteString(fmt.Sprintf("# HELP %s %s\n", name, h.Description()))
		sb.WriteString(fmt.Sprintf("# TYPE %s histogram\n", name))

		// Bucket entries
		bucketBounds := make([]float64, 0)
		buckets := h.Buckets()
		for b := range buckets {
			if !math.IsInf(b, 1) {
				bucketBounds = append(bucketBounds, b)
			}
		}
		sort.Float64s(bucketBounds)

		for _, bound := range bucketBounds {
			sb.WriteString(fmt.Sprintf("%s_bucket{le=\"%g\"} %d\n", name, bound, buckets[bound]))
		}
		sb.WriteString(fmt.Sprintf("%s_bucket{le=\"+Inf\"} %d\n", name, buckets[math.Inf(1)]))
		sb.WriteString(fmt.Sprintf("%s_sum %g\n", name, h.Sum()))
		sb.WriteString(fmt.Sprintf("%s_count %d\n", name, h.Count()))
		sb.WriteString("\n")
	}

	return sb.String()
}

// formatLabels formats labels for Prometheus output
func formatLabels(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}

	parts := make([]string, 0, len(labels))
	for k, v := range labels {
		parts = append(parts, fmt.Sprintf("%s=\"%s\"", k, v))
	}
	sort.Strings(parts)
	return "{" + strings.Join(parts, ",") + "}"
}

// writeJSON writes a JSON response with the given status code
func (e *Exporter) writeJSON(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(data)
}
