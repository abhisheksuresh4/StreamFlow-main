package analytics

import (
	"streaming-platform-go/internal/models"
	"sync"
	"testing"
	"time"
)

func makeTestEvent(eventType, streamID string) *models.Event {
	return &models.Event{
		ID:        "test",
		Type:      eventType,
		StreamID:  streamID,
		Timestamp: time.Now(),
		Payload:   map[string]interface{}{},
		Metadata:  models.EventMetadata{},
	}
}

func TestSlidingWindow_Create(t *testing.T) {
	w := NewSlidingWindow(WindowConfig{
		Name:       "test_1m",
		Duration:   time.Minute,
		BucketSize: 10 * time.Second,
	}, nil)

	if w.Name() != "test_1m" {
		t.Errorf("expected name 'test_1m', got '%s'", w.Name())
	}
	if w.Type() != WindowSliding {
		t.Errorf("expected type sliding")
	}
}

func TestSlidingWindow_Add(t *testing.T) {
	w := NewSlidingWindow(WindowConfig{
		Name:       "test",
		Duration:   time.Minute,
		BucketSize: 10 * time.Second,
	}, nil)

	event := makeTestEvent("test", "s1")
	w.Add(event, 10.0, "")
	w.Add(event, 20.0, "")
	w.Add(event, 30.0, "")

	result := w.GetResult()
	if result.Count != 3 {
		t.Errorf("expected count 3, got %d", result.Count)
	}
	if result.Sum != 60.0 {
		t.Errorf("expected sum 60, got %f", result.Sum)
	}
}

func TestSlidingWindow_GetResult(t *testing.T) {
	w := NewSlidingWindow(WindowConfig{
		Name:       "test",
		Duration:   time.Minute,
		BucketSize: 10 * time.Second,
	}, nil)

	event := makeTestEvent("test", "s1")
	for i := 0; i < 10; i++ {
		w.Add(event, float64(i+1), "")
	}

	result := w.GetResult()
	if result.Count != 10 {
		t.Errorf("expected count 10, got %d", result.Count)
	}
	if result.Sum != 55.0 {
		t.Errorf("expected sum 55, got %f", result.Sum)
	}
	if result.Avg != 5.5 {
		t.Errorf("expected avg 5.5, got %f", result.Avg)
	}
	if result.BucketCount < 1 {
		t.Errorf("expected at least 1 bucket, got %d", result.BucketCount)
	}
}

func TestSlidingWindow_Expire(t *testing.T) {
	w := NewSlidingWindow(WindowConfig{
		Name:       "test",
		Duration:   time.Minute,
		BucketSize: 10 * time.Second,
	}, nil)

	event := makeTestEvent("test", "s1")
	w.Add(event, 1.0, "")

	// Expire with a time far in the future
	w.Expire(time.Now().Add(2 * time.Minute))

	result := w.GetResult()
	if result.Count != 0 {
		t.Errorf("expected count 0 after expire, got %d", result.Count)
	}
}

func TestSlidingWindow_Sliding(t *testing.T) {
	w := NewSlidingWindow(WindowConfig{
		Name:       "test",
		Duration:   time.Minute,
		BucketSize: 10 * time.Second,
	}, nil)

	event := makeTestEvent("test", "s1")
	w.Add(event, 1.0, "")

	result := w.GetResult()
	if result.Count != 1 {
		t.Errorf("expected count 1 before slide, got %d", result.Count)
	}
}

func TestSlidingWindow_GroupBy(t *testing.T) {
	grouper := NewGrouper([]Dimension{
		{Name: "event_type", Field: "type"},
	})

	w := NewSlidingWindow(WindowConfig{
		Name:       "test",
		Duration:   time.Minute,
		BucketSize: 10 * time.Second,
	}, grouper)

	e1 := makeTestEvent("user.signup", "users")
	e2 := makeTestEvent("user.login", "users")

	w.Add(e1, 1.0, "")
	w.Add(e1, 1.0, "")
	w.Add(e2, 1.0, "")

	groups := w.GetAllGroupResults()
	if len(groups) != 2 {
		t.Errorf("expected 2 groups, got %d", len(groups))
	}

	key1 := grouper.GetGroupKey(e1)
	r1 := w.GetResultForGroup(key1)
	if r1.Count != 2 {
		t.Errorf("expected signup count 2, got %d", r1.Count)
	}

	key2 := grouper.GetGroupKey(e2)
	r2 := w.GetResultForGroup(key2)
	if r2.Count != 1 {
		t.Errorf("expected login count 1, got %d", r2.Count)
	}
}

func TestSlidingWindow_TimeSeries(t *testing.T) {
	w := NewSlidingWindow(WindowConfig{
		Name:       "test",
		Duration:   time.Minute,
		BucketSize: 10 * time.Second,
	}, nil)

	event := makeTestEvent("test", "s1")
	w.Add(event, 1.0, "")

	points := w.GetTimeSeries(10)
	if len(points) == 0 {
		t.Error("expected at least 1 time series point")
	}
}

func TestTumblingWindow_Create(t *testing.T) {
	w := NewTumblingWindow(WindowConfig{
		Name:     "test_1h",
		Duration: time.Hour,
	}, nil)

	if w.Name() != "test_1h" {
		t.Errorf("expected name 'test_1h'")
	}
	if w.Type() != WindowTumbling {
		t.Errorf("expected type tumbling")
	}
}

func TestTumblingWindow_Add(t *testing.T) {
	w := NewTumblingWindow(WindowConfig{
		Name:     "test",
		Duration: time.Hour,
	}, nil)

	event := makeTestEvent("test", "s1")
	w.Add(event, 10.0, "")
	w.Add(event, 20.0, "")

	result := w.GetResult()
	if result.Count != 2 {
		t.Errorf("expected count 2, got %d", result.Count)
	}
	if result.Sum != 30.0 {
		t.Errorf("expected sum 30, got %f", result.Sum)
	}
}

func TestTumblingWindow_Rotate(t *testing.T) {
	w := NewTumblingWindow(WindowConfig{
		Name:     "test",
		Duration: time.Millisecond * 50,
	}, nil)

	event := makeTestEvent("test", "s1")
	w.Add(event, 1.0, "")

	// Wait for window to expire
	time.Sleep(60 * time.Millisecond)

	// Next add should trigger rotation
	w.Add(event, 2.0, "")

	result := w.GetResult()
	// After rotation, only the new value should be in current window
	if result.Count != 1 {
		t.Errorf("expected count 1 after rotation, got %d", result.Count)
	}
	if result.Sum != 2.0 {
		t.Errorf("expected sum 2.0 after rotation, got %f", result.Sum)
	}
}

func TestTumblingWindow_GroupBy(t *testing.T) {
	grouper := NewGrouper([]Dimension{
		{Name: "stream", Field: "stream_id"},
	})

	w := NewTumblingWindow(WindowConfig{
		Name:     "test",
		Duration: time.Hour,
	}, grouper)

	e1 := makeTestEvent("test", "users")
	e2 := makeTestEvent("test", "orders")

	w.Add(e1, 1.0, "")
	w.Add(e1, 1.0, "")
	w.Add(e2, 1.0, "")

	groups := w.GetAllGroupResults()
	if len(groups) != 2 {
		t.Errorf("expected 2 groups, got %d", len(groups))
	}
}

func TestSessionWindow_Create(t *testing.T) {
	w := NewSessionWindow(WindowConfig{
		Name:               "sessions",
		Duration:           30 * time.Minute,
		SessionIdleTimeout: 5 * time.Minute,
	}, nil)

	if w.Name() != "sessions" {
		t.Errorf("expected name 'sessions'")
	}
	if w.Type() != WindowSession {
		t.Errorf("expected type session")
	}
}

func TestSessionWindow_Add(t *testing.T) {
	w := NewSessionWindow(WindowConfig{
		Name:               "sessions",
		Duration:           30 * time.Minute,
		SessionIdleTimeout: 5 * time.Minute,
	}, nil)

	event := makeTestEvent("test", "s1")
	w.Add(event, 1.0, "")
	w.Add(event, 2.0, "")

	result := w.GetResult()
	if result.Count != 2 {
		t.Errorf("expected count 2, got %d", result.Count)
	}
}

func TestSessionWindow_IdleExpire(t *testing.T) {
	w := NewSessionWindow(WindowConfig{
		Name:               "sessions",
		Duration:           time.Hour,
		SessionIdleTimeout: 50 * time.Millisecond,
	}, nil)

	event := makeTestEvent("test", "s1")
	w.Add(event, 1.0, "")

	if w.GetActiveSessions() != 1 {
		t.Errorf("expected 1 active session")
	}

	time.Sleep(60 * time.Millisecond)
	w.Expire(time.Now())

	if w.GetActiveSessions() != 0 {
		t.Errorf("expected 0 active sessions after idle expire, got %d", w.GetActiveSessions())
	}
}

func TestSessionWindow_MultipleSessions(t *testing.T) {
	grouper := NewGrouper([]Dimension{
		{Name: "user", Field: "payload.user_id"},
	})

	w := NewSessionWindow(WindowConfig{
		Name:               "sessions",
		Duration:           30 * time.Minute,
		SessionIdleTimeout: 5 * time.Minute,
	}, grouper)

	e1 := &models.Event{
		Type:    "login",
		Payload: map[string]interface{}{"user_id": "user1"},
	}
	e2 := &models.Event{
		Type:    "login",
		Payload: map[string]interface{}{"user_id": "user2"},
	}

	w.Add(e1, 1.0, "")
	w.Add(e1, 1.0, "")
	w.Add(e2, 1.0, "")

	if w.GetActiveSessions() != 2 {
		t.Errorf("expected 2 active sessions, got %d", w.GetActiveSessions())
	}

	groups := w.GetAllGroupResults()
	if len(groups) != 2 {
		t.Errorf("expected 2 groups, got %d", len(groups))
	}
}

func TestWindow_ConcurrentAccess(t *testing.T) {
	w := NewSlidingWindow(WindowConfig{
		Name:       "concurrent",
		Duration:   time.Minute,
		BucketSize: 10 * time.Second,
	}, nil)

	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(val float64) {
			defer wg.Done()
			event := makeTestEvent("test", "s1")
			for j := 0; j < 10; j++ {
				w.Add(event, val, "")
			}
		}(float64(i))
	}
	wg.Wait()

	result := w.GetResult()
	if result.Count != 1000 {
		t.Errorf("expected count 1000, got %d", result.Count)
	}
}

func TestWindow_Reset(t *testing.T) {
	w := NewSlidingWindow(WindowConfig{
		Name:       "test",
		Duration:   time.Minute,
		BucketSize: 10 * time.Second,
	}, nil)

	event := makeTestEvent("test", "s1")
	w.Add(event, 1.0, "")
	w.Add(event, 2.0, "")

	w.Reset()

	result := w.GetResult()
	if result.Count != 0 {
		t.Errorf("expected count 0 after reset, got %d", result.Count)
	}
}

func TestSlidingWindow_EmptyResult(t *testing.T) {
	w := NewSlidingWindow(WindowConfig{
		Name:       "test",
		Duration:   time.Minute,
		BucketSize: 10 * time.Second,
	}, nil)

	result := w.GetResult()
	if result.Count != 0 {
		t.Errorf("expected count 0, got %d", result.Count)
	}
}

func TestSlidingWindow_DistinctTracking(t *testing.T) {
	w := NewSlidingWindow(WindowConfig{
		Name:       "test",
		Duration:   time.Minute,
		BucketSize: 10 * time.Second,
	}, nil)

	event := makeTestEvent("test", "s1")
	w.Add(event, 1.0, "user1")
	w.Add(event, 1.0, "user2")
	w.Add(event, 1.0, "user1") // duplicate

	result := w.GetResult()
	if result.DistinctCount != 2 {
		t.Errorf("expected 2 distinct, got %d", result.DistinctCount)
	}
}

func TestTumblingWindow_TimeSeries(t *testing.T) {
	w := NewTumblingWindow(WindowConfig{
		Name:     "test",
		Duration: time.Hour,
	}, nil)

	event := makeTestEvent("test", "s1")
	w.Add(event, 1.0, "")

	points := w.GetTimeSeries(10)
	if len(points) < 1 {
		t.Error("expected at least 1 time series point")
	}
}

func TestSessionWindow_GetResultForGroup_NotFound(t *testing.T) {
	w := NewSessionWindow(WindowConfig{
		Name:               "sessions",
		Duration:           time.Hour,
		SessionIdleTimeout: 5 * time.Minute,
	}, nil)

	result := w.GetResultForGroup(GroupKey{Hash: "nonexistent"})
	if result.Count != 0 {
		t.Errorf("expected count 0 for non-existent group")
	}
}

func TestSessionWindow_Reset(t *testing.T) {
	w := NewSessionWindow(WindowConfig{
		Name:               "sessions",
		Duration:           time.Hour,
		SessionIdleTimeout: 5 * time.Minute,
	}, nil)

	event := makeTestEvent("test", "s1")
	w.Add(event, 1.0, "")
	w.Reset()

	if w.GetActiveSessions() != 0 {
		t.Errorf("expected 0 sessions after reset")
	}
}
