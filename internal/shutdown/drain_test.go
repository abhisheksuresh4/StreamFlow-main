package shutdown_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"streaming-platform-go/internal/shutdown"
)

func TestNewDrainManager(t *testing.T) {
	dm := shutdown.NewDrainManager(nil)
	if dm == nil {
		t.Fatal("expected non-nil DrainManager")
	}
}

func TestDrainManager_Register(t *testing.T) {
	dm := shutdown.NewDrainManager(nil)
	var counter int32 = 0
	dm.Register(shutdown.DrainableChannel{
		Name: "test",
		Len:  func() int { return int(atomic.LoadInt32(&counter)) },
	})
	results := dm.DrainAll(context.Background())
	if len(results) != 1 {
		t.Errorf("expected 1 result, got %d", len(results))
	}
}

func TestDrainManager_DrainEmpty(t *testing.T) {
	dm := shutdown.NewDrainManager(nil)
	dm.Register(shutdown.DrainableChannel{
		Name: "empty",
		Len:  func() int { return 0 },
	})
	results := dm.DrainAll(context.Background())
	if len(results) != 1 {
		t.Fatalf("expected 1 result, got %d", len(results))
	}
	r := results[0]
	if r.TimedOut {
		t.Error("expected no timeout on empty channel")
	}
	if r.ItemsRemaining != 0 {
		t.Errorf("expected 0 remaining, got %d", r.ItemsRemaining)
	}
}

func TestDrainManager_WaitUntilEmpty(t *testing.T) {
	dm := shutdown.NewDrainManager(&shutdown.DrainConfig{
		Timeout:      2 * time.Second,
		PollInterval: 20 * time.Millisecond,
		LogProgress:  false,
	})

	// Simulate channel that empties after a short delay
	var count int32 = 5
	go func() {
		time.Sleep(100 * time.Millisecond)
		atomic.StoreInt32(&count, 0)
	}()

	ch := shutdown.DrainableChannel{
		Name: "draining",
		Len:  func() int { return int(atomic.LoadInt32(&count)) },
	}
	result := dm.WaitUntilEmpty(context.Background(), ch)
	if result.TimedOut {
		t.Error("expected drain to complete before timeout")
	}
}

func TestDrainManager_DrainTimeout(t *testing.T) {
	dm := shutdown.NewDrainManager(&shutdown.DrainConfig{
		Timeout:      50 * time.Millisecond,
		PollInterval: 10 * time.Millisecond,
		LogProgress:  false,
	})

	// Channel never empties
	ch := shutdown.DrainableChannel{
		Name: "stuck",
		Len:  func() int { return 10 },
	}
	result := dm.DrainOne(context.Background(), ch)
	if !result.TimedOut {
		t.Error("expected timeout on stuck channel")
	}
	if result.ItemsRemaining == 0 {
		t.Error("expected items remaining after timeout")
	}
}

func TestDrainManager_MultipleChannels(t *testing.T) {
	dm := shutdown.NewDrainManager(&shutdown.DrainConfig{
		Timeout:      1 * time.Second,
		PollInterval: 10 * time.Millisecond,
		LogProgress:  false,
	})
	for i := 0; i < 3; i++ {
		dm.Register(shutdown.DrainableChannel{
			Name: "ch",
			Len:  func() int { return 0 },
		})
	}
	results := dm.DrainAll(context.Background())
	if len(results) != 3 {
		t.Errorf("expected 3 results, got %d", len(results))
	}
}

func TestDrainManager_DrainAll(t *testing.T) {
	dm := shutdown.NewDrainManager(&shutdown.DrainConfig{
		Timeout:      2 * time.Second,
		PollInterval: 10 * time.Millisecond,
		LogProgress:  false,
	})

	var counter int32 = 3
	go func() {
		time.Sleep(50 * time.Millisecond)
		atomic.StoreInt32(&counter, 0)
	}()

	dm.Register(shutdown.DrainableChannel{
		Name: "events",
		Len:  func() int { return int(atomic.LoadInt32(&counter)) },
	})

	results := dm.DrainAll(context.Background())
	if len(results) != 1 {
		t.Fatalf("expected 1 result")
	}
	if results[0].TimedOut {
		t.Error("expected drain before timeout")
	}
}
