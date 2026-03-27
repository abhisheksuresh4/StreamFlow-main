// internal/analytics/handler_test.go
package analytics

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func setupHandlerTest() (*Handler, *http.ServeMux) {
	cfg := &EngineConfig{
		Enabled: true,
		StoreConfig: StoreConfig{
			MaxRules:           50,
			MaxGroupsPerRule:   100,
			MaxValuesPerBucket: 100,
		},
		ExpirationInterval: 10 * time.Second,
	}
	engine := NewEngine(cfg)

	rule, _ := NewRule("test_rule").
		Description("Test rule").
		FilterByTypePrefix("test.").
		AddWindow(WindowConfig{
			Name:       "1m",
			Type:       WindowSliding,
			Duration:   1 * time.Minute,
			BucketSize: 10 * time.Second,
		}).
		AddAggregator(AggregatorConfig{Name: "count", Type: AggCount}).
		GroupBy(Dimension{Name: "event_type", Field: "type"}).
		Build()

	engine.AddRule(rule)

	// Process some test events
	for i := 0; i < 5; i++ {
		engine.GetStore().ProcessEvent(testEvent("test.event", "stream1"))
	}

	qe := NewQueryEngine(engine.GetStore())
	handler := NewHandler(engine, qe)

	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	return handler, mux
}

func TestHandler_ListRules(t *testing.T) {
	_, mux := setupHandlerTest()

	req := httptest.NewRequest(http.MethodGet, "/analytics/rules", nil)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("status = %d, want 200", w.Code)
	}

	var body map[string]interface{}
	json.NewDecoder(w.Body).Decode(&body)

	rules, ok := body["rules"].([]interface{})
	if !ok {
		t.Fatal("expected rules array in response")
	}
	if len(rules) != 1 {
		t.Errorf("rules count = %d, want 1", len(rules))
	}
}

func TestHandler_GetRule(t *testing.T) {
	_, mux := setupHandlerTest()

	req := httptest.NewRequest(http.MethodGet, "/analytics/rules/test_rule", nil)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("status = %d, want 200", w.Code)
	}

	var body map[string]interface{}
	json.NewDecoder(w.Body).Decode(&body)

	rule, ok := body["rule"].(map[string]interface{})
	if !ok {
		t.Fatal("expected rule object in response")
	}
	if rule["name"] != "test_rule" {
		t.Errorf("rule name = %q, want %q", rule["name"], "test_rule")
	}
}

func TestHandler_Query(t *testing.T) {
	_, mux := setupHandlerTest()

	req := httptest.NewRequest(http.MethodGet, "/analytics/query?rule=test_rule&window=1m", nil)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("status = %d, want 200", w.Code)
	}

	var body map[string]interface{}
	json.NewDecoder(w.Body).Decode(&body)

	if body["rule"] != "test_rule" {
		t.Errorf("rule = %q, want %q", body["rule"], "test_rule")
	}
}

func TestHandler_TimeSeries(t *testing.T) {
	_, mux := setupHandlerTest()

	req := httptest.NewRequest(http.MethodGet, "/analytics/timeseries?rule=test_rule&window=1m&steps=5", nil)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("status = %d, want 200", w.Code)
	}
}

func TestHandler_TopN(t *testing.T) {
	_, mux := setupHandlerTest()

	req := httptest.NewRequest(http.MethodGet, "/analytics/top?rule=test_rule&window=1m&limit=5", nil)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("status = %d, want 200", w.Code)
	}
}

func TestHandler_Summary(t *testing.T) {
	_, mux := setupHandlerTest()

	req := httptest.NewRequest(http.MethodGet, "/analytics/summary", nil)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("status = %d, want 200", w.Code)
	}

	var body map[string]interface{}
	json.NewDecoder(w.Body).Decode(&body)

	if body["stats"] == nil {
		t.Error("expected stats in response")
	}
}

func TestHandler_Stats(t *testing.T) {
	_, mux := setupHandlerTest()

	req := httptest.NewRequest(http.MethodGet, "/analytics/stats", nil)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("status = %d, want 200", w.Code)
	}

	var body map[string]interface{}
	json.NewDecoder(w.Body).Decode(&body)

	if body["stats"] == nil {
		t.Error("expected stats in response")
	}
}

func TestHandler_InvalidQuery(t *testing.T) {
	_, mux := setupHandlerTest()

	// Missing required parameters
	req := httptest.NewRequest(http.MethodGet, "/analytics/query?rule=nonexistent&window=1m", nil)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)

	if w.Code != http.StatusNotFound {
		t.Errorf("status = %d, want 404", w.Code)
	}
}

func TestHandler_NotFound(t *testing.T) {
	_, mux := setupHandlerTest()

	req := httptest.NewRequest(http.MethodGet, "/analytics/rules/nonexistent", nil)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)

	if w.Code != http.StatusNotFound {
		t.Errorf("status = %d, want 404", w.Code)
	}
}

func TestHandler_CreateRule(t *testing.T) {
	_, mux := setupHandlerTest()

	ruleJSON := `{
		"name": "new_rule",
		"description": "New test rule",
		"enabled": true,
		"filter": {"type_prefix": "api."},
		"windows": [{"name": "5m", "type": "sliding", "duration": 300000000000, "bucket_size": 60000000000}],
		"aggregators": [{"name": "count", "type": "count"}]
	}`

	req := httptest.NewRequest(http.MethodPost, "/analytics/rules", strings.NewReader(ruleJSON))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)

	if w.Code != http.StatusCreated {
		t.Errorf("status = %d, want 201, body: %s", w.Code, w.Body.String())
	}
}
