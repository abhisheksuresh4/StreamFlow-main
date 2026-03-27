// internal/analytics/handler.go
package analytics

import (
	"encoding/json"
	"net/http"
	"strconv"
	"time"
)

// Handler provides HTTP endpoints for analytics.
type Handler struct {
	engine      *Engine
	queryEngine *QueryEngine
}

// NewHandler creates a new analytics HTTP handler.
func NewHandler(engine *Engine, queryEngine *QueryEngine) *Handler {
	return &Handler{
		engine:      engine,
		queryEngine: queryEngine,
	}
}

// RegisterRoutes registers analytics routes on the given mux.
func (h *Handler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/analytics/rules", h.handleRules)
	mux.HandleFunc("/analytics/rules/", h.handleRuleByName)
	mux.HandleFunc("/analytics/windows", h.HandleListWindows)
	mux.HandleFunc("/analytics/query", h.HandleQuery)
	mux.HandleFunc("/analytics/timeseries", h.HandleTimeSeries)
	mux.HandleFunc("/analytics/top", h.HandleTopN)
	mux.HandleFunc("/analytics/summary", h.HandleSummary)
	mux.HandleFunc("/analytics/stats", h.HandleStats)
}

func (h *Handler) handleRules(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		h.HandleListRules(w, r)
	case http.MethodPost:
		h.HandleCreateRule(w, r)
	default:
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (h *Handler) handleRuleByName(w http.ResponseWriter, r *http.Request) {
	name := r.URL.Path[len("/analytics/rules/"):]
	if name == "" {
		h.handleRules(w, r)
		return
	}

	switch r.Method {
	case http.MethodGet:
		h.HandleGetRule(w, r, name)
	case http.MethodDelete:
		h.HandleDeleteRule(w, r, name)
	default:
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

// HandleListRules returns all registered analytics rules.
func (h *Handler) HandleListRules(w http.ResponseWriter, _ *http.Request) {
	rules := h.engine.GetStore().GetRules()

	type windowInfo struct {
		Name string     `json:"name"`
		Type WindowType `json:"type"`
	}

	type aggInfo struct {
		Name  string          `json:"name"`
		Type  AggregationType `json:"type"`
		Field string          `json:"field,omitempty"`
	}

	type ruleInfo struct {
		Name        string       `json:"name"`
		Description string       `json:"description"`
		Enabled     bool         `json:"enabled"`
		Windows     []windowInfo `json:"windows"`
		Aggregators []aggInfo    `json:"aggregators"`
	}

	infos := make([]ruleInfo, len(rules))
	for i, r := range rules {
		windows := make([]windowInfo, len(r.Windows))
		for j, w := range r.Windows {
			windows[j] = windowInfo{Name: w.Name, Type: w.Type}
		}
		aggregators := make([]aggInfo, len(r.Aggregators))
		for j, a := range r.Aggregators {
			aggregators[j] = aggInfo{Name: a.Name, Type: a.Type, Field: a.Field}
		}
		infos[i] = ruleInfo{
			Name:        r.Name,
			Description: r.Description,
			Enabled:     r.Enabled,
			Windows:     windows,
			Aggregators: aggregators,
		}
	}

	writeJSON(w, map[string]interface{}{
		"rules":     infos,
		"count":     len(infos),
		"timestamp": time.Now(),
	})
}

// HandleGetRule returns details for a specific rule.
func (h *Handler) HandleGetRule(w http.ResponseWriter, _ *http.Request, name string) {
	rule, err := h.engine.GetStore().GetRule(name)
	if err != nil {
		writeError(w, http.StatusNotFound, "rule not found: "+name)
		return
	}

	writeJSON(w, map[string]interface{}{
		"rule":      rule,
		"timestamp": time.Now(),
	})
}

// HandleCreateRule creates a new analytics rule.
func (h *Handler) HandleCreateRule(w http.ResponseWriter, r *http.Request) {
	var rule Rule
	if err := json.NewDecoder(r.Body).Decode(&rule); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body: "+err.Error())
		return
	}

	if err := h.engine.AddRule(&rule); err != nil {
		writeError(w, http.StatusConflict, "failed to add rule: "+err.Error())
		return
	}

	w.WriteHeader(http.StatusCreated)
	writeJSON(w, map[string]interface{}{
		"message":   "rule created",
		"rule_name": rule.Name,
		"timestamp": time.Now(),
	})
}

// HandleDeleteRule removes an analytics rule.
func (h *Handler) HandleDeleteRule(w http.ResponseWriter, _ *http.Request, name string) {
	if err := h.engine.RemoveRule(name); err != nil {
		writeError(w, http.StatusNotFound, "rule not found: "+name)
		return
	}

	writeJSON(w, map[string]interface{}{
		"message":   "rule deleted",
		"rule_name": name,
		"timestamp": time.Now(),
	})
}

// HandleListWindows returns all windows across all rules.
func (h *Handler) HandleListWindows(w http.ResponseWriter, r *http.Request) {
	ruleName := r.URL.Query().Get("rule")

	type windowInfo struct {
		RuleName   string `json:"rule_name"`
		WindowName string `json:"window_name"`
	}

	var windows []windowInfo

	if ruleName != "" {
		names, err := h.queryEngine.ListWindows(ruleName)
		if err != nil {
			writeError(w, http.StatusNotFound, "rule not found: "+ruleName)
			return
		}
		for _, n := range names {
			windows = append(windows, windowInfo{RuleName: ruleName, WindowName: n})
		}
	} else {
		rules := h.queryEngine.ListRules()
		for _, rn := range rules {
			names, _ := h.queryEngine.ListWindows(rn)
			for _, n := range names {
				windows = append(windows, windowInfo{RuleName: rn, WindowName: n})
			}
		}
	}

	writeJSON(w, map[string]interface{}{
		"windows":   windows,
		"count":     len(windows),
		"timestamp": time.Now(),
	})
}

// HandleQuery executes an analytics query.
func (h *Handler) HandleQuery(w http.ResponseWriter, r *http.Request) {
	query, err := parseQuery(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	result, err := h.queryEngine.Execute(query)
	if err != nil {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}

	resp := map[string]interface{}{
		"rule":            result.Query.RuleName,
		"window":          result.Query.WindowName,
		"execution_time_ms": result.ExecutionTime.Seconds() * 1000,
		"timestamp":       result.Timestamp,
	}

	if len(result.Results) > 0 {
		resp["result"] = result.Results[0]
		if len(result.Results) > 1 {
			groups := make(map[string]WindowResult)
			for _, wr := range result.Results[1:] {
				groups[wr.GroupKey.Hash] = wr
			}
			resp["groups"] = groups
		}
	}

	writeJSON(w, resp)
}

// HandleTimeSeries returns time series data.
func (h *Handler) HandleTimeSeries(w http.ResponseWriter, r *http.Request) {
	ruleName := r.URL.Query().Get("rule")
	windowName := r.URL.Query().Get("window")
	stepsStr := r.URL.Query().Get("steps")

	if ruleName == "" || windowName == "" {
		writeError(w, http.StatusBadRequest, "rule and window parameters are required")
		return
	}

	steps := 10
	if stepsStr != "" {
		if v, err := strconv.Atoi(stepsStr); err == nil && v > 0 {
			steps = v
		}
	}

	points, err := h.queryEngine.GetTimeSeries(ruleName, windowName, steps)
	if err != nil {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}

	writeJSON(w, map[string]interface{}{
		"rule":      ruleName,
		"window":    windowName,
		"points":    points,
		"timestamp": time.Now(),
	})
}

// HandleTopN returns top-N results.
func (h *Handler) HandleTopN(w http.ResponseWriter, r *http.Request) {
	ruleName := r.URL.Query().Get("rule")
	windowName := r.URL.Query().Get("window")
	field := r.URL.Query().Get("field")
	limitStr := r.URL.Query().Get("limit")
	metricStr := r.URL.Query().Get("metric")

	if ruleName == "" || windowName == "" {
		writeError(w, http.StatusBadRequest, "rule and window parameters are required")
		return
	}

	limit := 10
	if limitStr != "" {
		if v, err := strconv.Atoi(limitStr); err == nil && v > 0 {
			limit = v
		}
	}

	metric := AggregationType(metricStr)
	if metric == "" {
		metric = AggCount
	}

	results, err := h.queryEngine.GetTopN(ruleName, windowName, field, limit, metric)
	if err != nil {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}

	writeJSON(w, map[string]interface{}{
		"rule":      ruleName,
		"window":    windowName,
		"field":     field,
		"metric":    metric,
		"results":   results,
		"timestamp": time.Now(),
	})
}

// HandleSummary returns an overall analytics summary.
func (h *Handler) HandleSummary(w http.ResponseWriter, _ *http.Request) {
	allResults := h.engine.GetStore().GetAllResults()

	writeJSON(w, map[string]interface{}{
		"rules":     allResults,
		"stats":     h.engine.GetStats(),
		"timestamp": time.Now(),
	})
}

// HandleStats returns engine statistics.
func (h *Handler) HandleStats(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, map[string]interface{}{
		"stats":     h.engine.GetStats(),
		"timestamp": time.Now(),
	})
}

func writeJSON(w http.ResponseWriter, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(data)
}

func writeError(w http.ResponseWriter, code int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"error":     message,
		"timestamp": time.Now(),
	})
}

func parseQuery(r *http.Request) (Query, error) {
	q := Query{
		RuleName:   r.URL.Query().Get("rule"),
		WindowName: r.URL.Query().Get("window"),
		Metric:     AggregationType(r.URL.Query().Get("metric")),
		GroupBy:    r.URL.Query().Get("group_by"),
		GroupValue: r.URL.Query().Get("group_value"),
		SortBy:     r.URL.Query().Get("sort_by"),
		SortOrder:  r.URL.Query().Get("sort_order"),
	}

	if limitStr := r.URL.Query().Get("limit"); limitStr != "" {
		if v, err := strconv.Atoi(limitStr); err == nil {
			q.Limit = v
		}
	}

	return q, nil
}
