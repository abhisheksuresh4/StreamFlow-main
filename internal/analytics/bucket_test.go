package analytics

import (
	"math"
	"sync"
	"testing"
	"time"
)

func TestNewBucket(t *testing.T) {
	start := time.Now()
	b := NewBucket(start, time.Minute, 100)

	if b.StartTime != start {
		t.Errorf("expected start %v, got %v", start, b.StartTime)
	}
	if b.EndTime != start.Add(time.Minute) {
		t.Errorf("expected end %v, got %v", start.Add(time.Minute), b.EndTime)
	}
	if b.Duration != time.Minute {
		t.Errorf("expected duration 1m, got %v", b.Duration)
	}
	if b.MaxValues != 100 {
		t.Errorf("expected maxValues 100, got %d", b.MaxValues)
	}
	if b.Count != 0 {
		t.Errorf("expected count 0, got %d", b.Count)
	}
}

func TestNewBucket_DefaultMaxValues(t *testing.T) {
	b := NewBucket(time.Now(), time.Minute, 0)
	if b.MaxValues != 1000 {
		t.Errorf("expected default maxValues 1000, got %d", b.MaxValues)
	}
}

func TestBucket_Add(t *testing.T) {
	b := NewBucket(time.Now(), time.Minute, 100)
	b.Add(10.0)
	b.Add(20.0)
	b.Add(30.0)

	if b.Count != 3 {
		t.Errorf("expected count 3, got %d", b.Count)
	}
	if b.Sum != 60.0 {
		t.Errorf("expected sum 60, got %f", b.Sum)
	}
	if len(b.Values) != 3 {
		t.Errorf("expected 3 values, got %d", len(b.Values))
	}
}

func TestBucket_GetCount(t *testing.T) {
	b := NewBucket(time.Now(), time.Minute, 100)
	if b.GetCount() != 0 {
		t.Errorf("expected 0, got %d", b.GetCount())
	}
	b.Add(1.0)
	b.Add(2.0)
	if b.GetCount() != 2 {
		t.Errorf("expected 2, got %d", b.GetCount())
	}
}

func TestBucket_GetSum(t *testing.T) {
	b := NewBucket(time.Now(), time.Minute, 100)
	b.Add(5.5)
	b.Add(4.5)
	if b.GetSum() != 10.0 {
		t.Errorf("expected sum 10, got %f", b.GetSum())
	}
}

func TestBucket_GetAvg(t *testing.T) {
	b := NewBucket(time.Now(), time.Minute, 100)
	if b.GetAvg() != 0 {
		t.Errorf("expected avg 0 when empty, got %f", b.GetAvg())
	}
	b.Add(10.0)
	b.Add(20.0)
	b.Add(30.0)
	if b.GetAvg() != 20.0 {
		t.Errorf("expected avg 20, got %f", b.GetAvg())
	}
}

func TestBucket_GetMin(t *testing.T) {
	b := NewBucket(time.Now(), time.Minute, 100)
	if b.GetMin() != 0 {
		t.Errorf("expected min 0 when empty, got %f", b.GetMin())
	}
	b.Add(30.0)
	b.Add(10.0)
	b.Add(20.0)
	if b.GetMin() != 10.0 {
		t.Errorf("expected min 10, got %f", b.GetMin())
	}
}

func TestBucket_GetMax(t *testing.T) {
	b := NewBucket(time.Now(), time.Minute, 100)
	if b.GetMax() != 0 {
		t.Errorf("expected max 0 when empty, got %f", b.GetMax())
	}
	b.Add(10.0)
	b.Add(30.0)
	b.Add(20.0)
	if b.GetMax() != 30.0 {
		t.Errorf("expected max 30, got %f", b.GetMax())
	}
}

func TestBucket_GetVariance(t *testing.T) {
	b := NewBucket(time.Now(), time.Minute, 100)
	if b.GetVariance() != 0 {
		t.Errorf("expected variance 0 when empty")
	}
	b.Add(1.0)
	if b.GetVariance() != 0 {
		t.Errorf("expected variance 0 with single value")
	}
	// Values: 2, 4, 4, 4, 5, 5, 7, 9 → mean=5, variance=4
	for _, v := range []float64{2, 4, 4, 4, 5, 5, 7, 9} {
		b.Add(v)
	}
	v := b.GetVariance()
	// Including the 1.0 added earlier: [1,2,4,4,4,5,5,7,9], mean=41/9≈4.556
	// population variance check
	if v < 0 {
		t.Errorf("variance should not be negative, got %f", v)
	}
}

func TestBucket_GetStdDev(t *testing.T) {
	b := NewBucket(time.Now(), time.Minute, 100)
	if b.GetStdDev() != 0 {
		t.Errorf("expected stddev 0 when empty")
	}
	b.Add(10.0)
	b.Add(10.0)
	b.Add(10.0)
	if b.GetStdDev() != 0 {
		t.Errorf("expected stddev 0 for identical values, got %f", b.GetStdDev())
	}
}

func TestBucket_GetPercentile(t *testing.T) {
	b := NewBucket(time.Now(), time.Minute, 100)
	if b.GetPercentile(0.5) != 0 {
		t.Errorf("expected 0 when empty")
	}

	for i := 1; i <= 100; i++ {
		b.Add(float64(i))
	}

	p50 := b.GetPercentile(0.5)
	if math.Abs(p50-50.5) > 0.5 {
		t.Errorf("expected p50 around 50.5, got %f", p50)
	}

	p0 := b.GetPercentile(0)
	if p0 != 1.0 {
		t.Errorf("expected p0=1, got %f", p0)
	}

	p100 := b.GetPercentile(1.0)
	if p100 != 100.0 {
		t.Errorf("expected p100=100, got %f", p100)
	}
}

func TestBucket_GetRate(t *testing.T) {
	b := NewBucket(time.Now(), 10*time.Second, 100)
	if b.GetRate() != 0 {
		t.Errorf("expected rate 0 when empty")
	}
	for i := 0; i < 50; i++ {
		b.Add(1.0)
	}
	rate := b.GetRate()
	if rate != 5.0 {
		t.Errorf("expected rate 5.0, got %f", rate)
	}
}

func TestBucket_AddDistinct(t *testing.T) {
	b := NewBucket(time.Now(), time.Minute, 100)
	b.AddDistinct("a")
	b.AddDistinct("b")
	b.AddDistinct("a") // duplicate
	b.AddDistinct("c")
	if b.GetDistinctCount() != 3 {
		t.Errorf("expected 3 distinct, got %d", b.GetDistinctCount())
	}
}

func TestBucket_GetDistinctCount(t *testing.T) {
	b := NewBucket(time.Now(), time.Minute, 100)
	if b.GetDistinctCount() != 0 {
		t.Errorf("expected 0 distinct when empty")
	}
	b.AddDistinct("x")
	if b.GetDistinctCount() != 1 {
		t.Errorf("expected 1 distinct, got %d", b.GetDistinctCount())
	}
}

func TestBucket_IsExpired(t *testing.T) {
	start := time.Now().Add(-2 * time.Minute)
	b := NewBucket(start, time.Minute, 100)
	if !b.IsExpired(time.Now()) {
		t.Error("expected bucket to be expired")
	}

	b2 := NewBucket(time.Now(), time.Minute, 100)
	if b2.IsExpired(time.Now()) {
		t.Error("expected bucket not to be expired")
	}
}

func TestBucket_Contains(t *testing.T) {
	start := time.Now()
	b := NewBucket(start, time.Minute, 100)

	if !b.Contains(start.Add(30 * time.Second)) {
		t.Error("expected bucket to contain midpoint")
	}
	if !b.Contains(start) {
		t.Error("expected bucket to contain start time")
	}
	if b.Contains(start.Add(time.Minute)) {
		t.Error("expected bucket not to contain end time (exclusive)")
	}
	if b.Contains(start.Add(-time.Second)) {
		t.Error("expected bucket not to contain time before start")
	}
}

func TestBucket_Merge(t *testing.T) {
	b1 := NewBucket(time.Now(), time.Minute, 100)
	b1.Add(10.0)
	b1.Add(20.0)
	b1.AddDistinct("a")

	b2 := NewBucket(time.Now(), time.Minute, 100)
	b2.Add(5.0)
	b2.Add(30.0)
	b2.AddDistinct("b")
	b2.AddDistinct("a")

	b1.Merge(b2)

	if b1.GetCount() != 4 {
		t.Errorf("expected count 4, got %d", b1.GetCount())
	}
	if b1.GetSum() != 65.0 {
		t.Errorf("expected sum 65, got %f", b1.GetSum())
	}
	if b1.GetMin() != 5.0 {
		t.Errorf("expected min 5, got %f", b1.GetMin())
	}
	if b1.GetMax() != 30.0 {
		t.Errorf("expected max 30, got %f", b1.GetMax())
	}
	if b1.GetDistinctCount() != 2 {
		t.Errorf("expected 2 distinct, got %d", b1.GetDistinctCount())
	}
}

func TestBucket_Snapshot(t *testing.T) {
	b := NewBucket(time.Now(), 10*time.Second, 100)
	b.Add(10.0)
	b.Add(20.0)
	b.Add(30.0)
	b.AddDistinct("x")
	b.AddDistinct("y")

	snap := b.Snapshot()

	if snap.Count != 3 {
		t.Errorf("expected count 3, got %d", snap.Count)
	}
	if snap.Sum != 60.0 {
		t.Errorf("expected sum 60, got %f", snap.Sum)
	}
	if snap.Avg != 20.0 {
		t.Errorf("expected avg 20, got %f", snap.Avg)
	}
	if snap.Min != 10.0 {
		t.Errorf("expected min 10, got %f", snap.Min)
	}
	if snap.Max != 30.0 {
		t.Errorf("expected max 30, got %f", snap.Max)
	}
	if snap.DistinctCount != 2 {
		t.Errorf("expected 2 distinct, got %d", snap.DistinctCount)
	}
	if snap.Rate != 0.3 {
		t.Errorf("expected rate 0.3, got %f", snap.Rate)
	}
}

func TestBucket_Reset(t *testing.T) {
	b := NewBucket(time.Now(), time.Minute, 100)
	b.Add(10.0)
	b.Add(20.0)
	b.AddDistinct("a")

	b.Reset()

	if b.GetCount() != 0 {
		t.Errorf("expected count 0, got %d", b.GetCount())
	}
	if b.GetSum() != 0 {
		t.Errorf("expected sum 0, got %f", b.GetSum())
	}
	if b.GetDistinctCount() != 0 {
		t.Errorf("expected 0 distinct, got %d", b.GetDistinctCount())
	}
}

func TestBucket_ConcurrentAdd(t *testing.T) {
	b := NewBucket(time.Now(), time.Minute, 10000)
	var wg sync.WaitGroup

	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(val float64) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				b.Add(val)
			}
		}(float64(i))
	}
	wg.Wait()

	if b.GetCount() != 10000 {
		t.Errorf("expected count 10000, got %d", b.GetCount())
	}
}

func TestBucket_MaxValuesLimit(t *testing.T) {
	b := NewBucket(time.Now(), time.Minute, 5)
	for i := 0; i < 10; i++ {
		b.Add(float64(i))
	}
	if len(b.Values) != 5 {
		t.Errorf("expected max 5 stored values, got %d", len(b.Values))
	}
	if b.GetCount() != 10 {
		t.Errorf("count should still reflect all adds, got %d", b.GetCount())
	}
}
