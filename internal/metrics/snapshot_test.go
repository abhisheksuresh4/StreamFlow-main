// internal/metrics/snapshot_test.go
package metrics

import (
	"sync"
	"testing"
	"time"
)

func TestNewSnapshotHistory(t *testing.T) {
	sh := NewSnapshotHistory(10)
	if sh == nil {
		t.Fatal("expected non-nil snapshot history")
	}
	if sh.Count() != 0 {
		t.Errorf("expected 0 snapshots, got %d", sh.Count())
	}
}

func TestNewSnapshotHistory_DefaultSize(t *testing.T) {
	sh := NewSnapshotHistory(0)
	if sh.maxSize != 360 {
		t.Errorf("expected default max size 360, got %d", sh.maxSize)
	}
}

func TestSnapshotHistory_Add(t *testing.T) {
	sh := NewSnapshotHistory(10)
	snap := &Snapshot{Timestamp: time.Now()}
	sh.Add(snap)

	if sh.Count() != 1 {
		t.Errorf("expected 1 snapshot, got %d", sh.Count())
	}
}

func TestSnapshotHistory_Latest(t *testing.T) {
	sh := NewSnapshotHistory(10)

	if sh.Latest() != nil {
		t.Error("expected nil for empty history")
	}

	snap1 := &Snapshot{Timestamp: time.Now()}
	snap2 := &Snapshot{Timestamp: time.Now().Add(time.Second)}
	sh.Add(snap1)
	sh.Add(snap2)

	latest := sh.Latest()
	if latest != snap2 {
		t.Error("expected latest to be snap2")
	}
}

func TestSnapshotHistory_GetAll(t *testing.T) {
	sh := NewSnapshotHistory(10)
	if sh.GetAll() != nil {
		t.Error("expected nil for empty history")
	}

	for i := 0; i < 5; i++ {
		sh.Add(&Snapshot{Timestamp: time.Now().Add(time.Duration(i) * time.Second)})
	}

	all := sh.GetAll()
	if len(all) != 5 {
		t.Errorf("expected 5 snapshots, got %d", len(all))
	}

	// Verify chronological order
	for i := 1; i < len(all); i++ {
		if all[i].Timestamp.Before(all[i-1].Timestamp) {
			t.Error("snapshots not in chronological order")
		}
	}
}

func TestSnapshotHistory_GetLast(t *testing.T) {
	sh := NewSnapshotHistory(10)

	for i := 0; i < 5; i++ {
		sh.Add(&Snapshot{Timestamp: time.Now().Add(time.Duration(i) * time.Second)})
	}

	last3 := sh.GetLast(3)
	if len(last3) != 3 {
		t.Errorf("expected 3 snapshots, got %d", len(last3))
	}

	// Request more than available
	last10 := sh.GetLast(10)
	if len(last10) != 5 {
		t.Errorf("expected 5 snapshots (all), got %d", len(last10))
	}

	// Request 0 or negative
	if sh.GetLast(0) != nil {
		t.Error("expected nil for n=0")
	}
	if sh.GetLast(-1) != nil {
		t.Error("expected nil for n=-1")
	}
}

func TestSnapshotHistory_GetSince(t *testing.T) {
	sh := NewSnapshotHistory(10)

	base := time.Now()
	for i := 0; i < 5; i++ {
		sh.Add(&Snapshot{Timestamp: base.Add(time.Duration(i) * time.Second)})
	}

	// Get snapshots since base + 2.5 seconds → should get last 2
	since := base.Add(2500 * time.Millisecond)
	result := sh.GetSince(since)
	if len(result) != 2 {
		t.Errorf("expected 2 snapshots since %v, got %d", since, len(result))
	}
}

func TestSnapshotHistory_RingBuffer(t *testing.T) {
	sh := NewSnapshotHistory(3) // Small buffer

	for i := 0; i < 5; i++ {
		sh.Add(&Snapshot{
			Timestamp: time.Now().Add(time.Duration(i) * time.Second),
			System:    SystemSnapshot{Goroutines: i + 1},
		})
	}

	if sh.Count() != 3 {
		t.Errorf("expected 3 (buffer full), got %d", sh.Count())
	}

	all := sh.GetAll()
	if len(all) != 3 {
		t.Fatalf("expected 3 snapshots, got %d", len(all))
	}

	// Should have the last 3 (goroutines 3, 4, 5)
	if all[0].System.Goroutines != 3 {
		t.Errorf("expected oldest remaining to have goroutines=3, got %d", all[0].System.Goroutines)
	}
	if all[2].System.Goroutines != 5 {
		t.Errorf("expected newest to have goroutines=5, got %d", all[2].System.Goroutines)
	}
}

func TestSnapshotHistory_Clear(t *testing.T) {
	sh := NewSnapshotHistory(10)
	sh.Add(&Snapshot{Timestamp: time.Now()})
	sh.Add(&Snapshot{Timestamp: time.Now()})

	sh.Clear()

	if sh.Count() != 0 {
		t.Errorf("expected 0 after clear, got %d", sh.Count())
	}
	if sh.Latest() != nil {
		t.Error("expected nil latest after clear")
	}
}

func TestComputeDerived(t *testing.T) {
	prev := &Snapshot{
		Timestamp: time.Now(),
		Ingestion: IngestionSnapshot{EventsTotal: 100},
		Broker:    BrokerSnapshot{EventsRouted: 100, EventsDropped: 2},
		Processor: ProcessorSnapshot{EventsProcessed: 95, EventsFailed: 1},
	}

	curr := &Snapshot{
		Timestamp: prev.Timestamp.Add(10 * time.Second),
		Ingestion: IngestionSnapshot{
			EventsTotal:       200,
			RequestLatencyP50: 5.0,
		},
		Broker:    BrokerSnapshot{EventsRouted: 200, EventsDropped: 4},
		Processor: ProcessorSnapshot{EventsProcessed: 195, EventsFailed: 2},
	}

	derived := ComputeDerived(curr, prev)

	// Throughput: (200-100)/10 = 10/s
	if derived.ThroughputPerSecond != 10 {
		t.Errorf("expected throughput 10/s, got %f", derived.ThroughputPerSecond)
	}

	// Pipeline: (195-95)/10 = 10/s
	if derived.PipelineThroughput != 10 {
		t.Errorf("expected pipeline throughput 10/s, got %f", derived.PipelineThroughput)
	}

	// Error rate: 2/195 * 100
	expectedError := (2.0 / 195.0) * 100
	if derived.ErrorRatePercent < expectedError-0.1 || derived.ErrorRatePercent > expectedError+0.1 {
		t.Errorf("expected error rate ~%f, got %f", expectedError, derived.ErrorRatePercent)
	}

	// Drop rate: 4/200 * 100 = 2%
	if derived.DropRatePercent != 2 {
		t.Errorf("expected drop rate 2%%, got %f", derived.DropRatePercent)
	}
}

func TestComputeDerived_NilInputs(t *testing.T) {
	d := ComputeDerived(nil, nil)
	if d.ThroughputPerSecond != 0 {
		t.Error("expected 0 throughput for nil inputs")
	}

	d = ComputeDerived(&Snapshot{}, nil)
	if d.ThroughputPerSecond != 0 {
		t.Error("expected 0 throughput for nil previous")
	}
}

func TestComputeDerived_ZeroTimeDelta(t *testing.T) {
	now := time.Now()
	snap := &Snapshot{Timestamp: now}
	d := ComputeDerived(snap, snap)
	if d.ThroughputPerSecond != 0 {
		t.Error("expected 0 throughput for zero time delta")
	}
}

func TestTakeSnapshot(t *testing.T) {
	c := NewCollector(&CollectorConfig{
		Prefix:              "test",
		CollectInterval:     time.Second,
		EnableSystemMetrics: true,
	})

	// Register some metrics (matching names used by TakeSnapshot)
	c.GetRegistry().RegisterGauge("ingestion_events_total", "", nil).Set(100)
	c.GetRegistry().RegisterGauge("broker_active_streams", "", nil).Set(5)
	c.GetRegistry().RegisterGauge("system_goroutines", "", nil).Set(42)

	snap := TakeSnapshot(c)

	if snap == nil {
		t.Fatal("expected non-nil snapshot")
	}
	if snap.Ingestion.EventsTotal != 100 {
		t.Errorf("expected events_total=100, got %d", snap.Ingestion.EventsTotal)
	}
	if snap.Broker.ActiveStreams != 5 {
		t.Errorf("expected active_streams=5, got %d", snap.Broker.ActiveStreams)
	}
	if snap.System.Goroutines != 42 {
		t.Errorf("expected goroutines=42, got %d", snap.System.Goroutines)
	}
}

func TestSnapshot_ConcurrentAccess(t *testing.T) {
	sh := NewSnapshotHistory(100)
	var wg sync.WaitGroup

	// Concurrent writes
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			sh.Add(&Snapshot{
				Timestamp: time.Now(),
				System:    SystemSnapshot{Goroutines: n},
			})
		}(i)
	}

	// Concurrent reads
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sh.Latest()
			sh.GetAll()
			sh.Count()
		}()
	}

	wg.Wait()

	if sh.Count() != 50 {
		t.Errorf("expected 50 snapshots, got %d", sh.Count())
	}
}
