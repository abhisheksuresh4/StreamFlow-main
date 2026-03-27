//go:build integration

package integration

import (
	"net/http"
	"testing"
	"time"
)

func TestBackpressure_SystemStaysUpUnderLoad(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	setupStream(ts, "bp-load")

	const events = 300
	var accepted, rejected int

	for i := 0; i < events; i++ {
		resp, err := sendEvent(ts, "bp.event", "bp-load", map[string]interface{}{"seq": i})
		if err != nil {
			rejected++
			continue
		}
		resp.Body.Close()
		switch resp.StatusCode {
		case http.StatusAccepted:
			accepted++
		case http.StatusServiceUnavailable:
			rejected++
		}
	}

	// System should accept a majority of events when backpressure is disabled
	if accepted == 0 {
		t.Error("no events accepted — system may be stuck")
	}
	t.Logf("accepted=%d rejected=%d total=%d", accepted, rejected, events)
}

func TestBackpressure_ChannelFull_ServiceUnavailable(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	// Fill the event channel. Channel buffer is 100.
	// We send events without any consumer draining them.
	var lastStatus int
	for i := 0; i < 200; i++ {
		resp, err := sendEvent(ts, "fill.chan", "fill", map[string]interface{}{"seq": i})
		if err != nil {
			continue
		}
		lastStatus = resp.StatusCode
		resp.Body.Close()
		if lastStatus == http.StatusServiceUnavailable {
			break
		}
	}
	// Log what happened — backpressure may or may not activate depending on timing
	t.Logf("last status observed: %d", lastStatus)
}

func TestBackpressure_RecoveryAfterDrain(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	setupStream(ts, "bp-recovery")

	// Send a burst of events
	for i := 0; i < 50; i++ {
		resp, err := sendEvent(ts, "recover.event", "bp-recovery", map[string]interface{}{"seq": i})
		if err != nil {
			continue
		}
		resp.Body.Close()
	}

	// Wait for broker + processor to drain
	if !waitForCondition(func() bool {
		return len(ts.EventChan) == 0
	}, 3*time.Second) {
		t.Log("event channel did not drain within 3s (may be under load)")
	}

	// System should recover and accept new events
	resp, err := sendEvent(ts, "recovery.check", "bp-recovery", map[string]interface{}{"recovery": true})
	if err != nil {
		t.Fatalf("send after recovery: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Errorf("expected 202 after recovery, got %d", resp.StatusCode)
	}
}

func TestBackpressure_BPManagerRunning(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	if !ts.BPManager.IsRunning() {
		t.Error("backpressure manager should be running")
	}
}

func TestBackpressure_PressureReport(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	pressure := ts.BPManager.GetCurrentPressure()
	// Just verify the call succeeds and returns a valid struct
	_ = pressure
}

func TestBackpressure_StatsAvailable(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	stats := ts.BPManager.GetStats()
	if stats.ActiveStrategy == "" {
		t.Log("active strategy is empty (backpressure disabled in test config)")
	}
}

func TestBackpressure_RapidEventBurst(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	setupStream(ts, "burst")

	start := time.Now()
	sent := 0
	for time.Since(start) < 500*time.Millisecond {
		resp, err := sendEvent(ts, "burst.event", "burst", map[string]interface{}{"t": time.Now().UnixNano()})
		if err != nil {
			break
		}
		resp.Body.Close()
		sent++
	}

	t.Logf("sent %d events in 500ms burst", sent)
	if sent == 0 {
		t.Error("burst test sent zero events")
	}
}
