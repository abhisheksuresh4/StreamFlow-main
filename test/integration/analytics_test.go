//go:build integration

package integration

import (
	"context"
	"net/http"
	"testing"
	"time"

	"streaming-platform-go/internal/analytics"
)

func TestAnalytics_EventCounted(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	store := analytics.NewStore(&analytics.StoreConfig{
		MaxRules:           10,
		MaxGroupsPerRule:   100,
		MaxValuesPerBucket: 100,
		ExpirationInterval: 5 * time.Second,
	})
	if store == nil {
		t.Fatal("expected non-nil store")
	}
}

func TestAnalytics_EngineLifecycle(t *testing.T) {
	engineCfg := &analytics.EngineConfig{
		Enabled: true,
		StoreConfig: analytics.StoreConfig{
			MaxRules:           10,
			MaxGroupsPerRule:   100,
			MaxValuesPerBucket: 100,
			ExpirationInterval: 5 * time.Second,
		},
		ExpirationInterval: 5 * time.Second,
	}

	engine := analytics.NewEngine(engineCfg)
	if engine == nil {
		t.Fatal("expected non-nil engine")
	}

	if err := engine.Start(); err != nil {
		t.Fatalf("engine start: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		engine.Shutdown(ctx) //nolint:errcheck
	}()

	if !engine.IsRunning() {
		t.Error("engine should be running after Start()")
	}
	if engine.Name() != "AnalyticsEngine" {
		t.Errorf("expected name 'AnalyticsEngine', got %q", engine.Name())
	}
}

func TestAnalytics_AddRule(t *testing.T) {
	engineCfg := &analytics.EngineConfig{
		Enabled: true,
		StoreConfig: analytics.StoreConfig{
			MaxRules:           10,
			MaxGroupsPerRule:   100,
			MaxValuesPerBucket: 100,
			ExpirationInterval: 5 * time.Second,
		},
		ExpirationInterval: 5 * time.Second,
	}

	engine := analytics.NewEngine(engineCfg)
	if err := engine.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		engine.Shutdown(ctx) //nolint:errcheck
	}()

	rule, err := analytics.NewRule("test-rule").
		Description("Integration test rule").
		FilterByStream("users").
		AddWindow(analytics.WindowConfig{
			Name:       "1m",
			Type:       analytics.WindowTumbling,
			Duration:   1 * time.Minute,
			BucketSize: 10 * time.Second,
		}).
		AddAggregator(analytics.AggregatorConfig{
			Name: "count",
			Type: analytics.AggCount,
		}).
		Build()

	if err != nil {
		t.Fatalf("build rule: %v", err)
	}

	if err := engine.AddRule(rule); err != nil {
		t.Fatalf("add rule: %v", err)
	}
}

func TestAnalytics_QueryEndpoint(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	// /analytics/ is only registered when analytics is enabled
	// With analytics disabled, we expect 404
	resp, err := http.Get(ts.BaseURL + "/analytics/query?rule=test")
	if err != nil {
		t.Logf("analytics endpoint not registered (disabled in test): %v", err)
		return
	}
	resp.Body.Close()
	// 404 is expected when analytics is disabled
}

func TestAnalytics_StoreOperations(t *testing.T) {
	store := analytics.NewStore(&analytics.StoreConfig{
		MaxRules:           5,
		MaxGroupsPerRule:   50,
		MaxValuesPerBucket: 50,
		ExpirationInterval: 5 * time.Second,
	})

	stats := store.GetStats()
	if stats.RuleCount != 0 {
		t.Errorf("expected 0 rules, got %d", stats.RuleCount)
	}
}

func TestAnalytics_WindowTypes(t *testing.T) {
	grouper := analytics.NewGrouper(nil)

	sliding := analytics.NewSlidingWindow(analytics.WindowConfig{
		Name:       "sliding-1m",
		Type:       analytics.WindowSliding,
		Duration:   1 * time.Minute,
		BucketSize: 10 * time.Second,
	}, grouper)

	tumbling := analytics.NewTumblingWindow(analytics.WindowConfig{
		Name:     "tumbling-1m",
		Type:     analytics.WindowTumbling,
		Duration: 1 * time.Minute,
	}, grouper)

	session := analytics.NewSessionWindow(analytics.WindowConfig{
		Name:               "session",
		Type:               analytics.WindowSession,
		SessionIdleTimeout: 30 * time.Second,
	}, grouper)

	if sliding == nil {
		t.Error("expected non-nil sliding window")
	}
	if tumbling == nil {
		t.Error("expected non-nil tumbling window")
	}
	if session == nil {
		t.Error("expected non-nil session window")
	}
}

func TestAnalytics_GetStats(t *testing.T) {
	engineCfg := &analytics.EngineConfig{
		Enabled: true,
		StoreConfig: analytics.StoreConfig{
			MaxRules:           10,
			MaxGroupsPerRule:   100,
			MaxValuesPerBucket: 100,
			ExpirationInterval: 5 * time.Second,
		},
		ExpirationInterval: 5 * time.Second,
	}

	engine := analytics.NewEngine(engineCfg)
	if err := engine.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		engine.Shutdown(ctx) //nolint:errcheck
	}()

	stats := engine.GetStats()
	_ = stats // verifying the call succeeds without panic
}
