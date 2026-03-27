package analytics

import (
	"math"
	"sort"
	"sync"
	"time"
)

// Bucket stores aggregation state for a fixed time interval.
type Bucket struct {
	StartTime    time.Time
	EndTime      time.Time
	Duration     time.Duration
	Count        int64
	Sum          float64
	Min          float64
	Max          float64
	SumOfSquares float64
	Values       []float64
	MaxValues    int
	DistinctSet  map[string]bool
	FirstEvent   time.Time
	LastEvent    time.Time
	mu           sync.Mutex
}

// BucketSnapshot is a thread-safe copy of bucket state.
type BucketSnapshot struct {
	StartTime     time.Time `json:"start_time"`
	EndTime       time.Time `json:"end_time"`
	Count         int64     `json:"count"`
	Sum           float64   `json:"sum"`
	Avg           float64   `json:"avg"`
	Min           float64   `json:"min"`
	Max           float64   `json:"max"`
	Rate          float64   `json:"rate"`
	DistinctCount int       `json:"distinct_count"`
}

// NewBucket creates a new time bucket.
func NewBucket(startTime time.Time, duration time.Duration, maxValues int) *Bucket {
	if maxValues <= 0 {
		maxValues = 1000
	}
	return &Bucket{
		StartTime:   startTime,
		EndTime:     startTime.Add(duration),
		Duration:    duration,
		Min:         math.MaxFloat64,
		Max:         -math.MaxFloat64,
		Values:      make([]float64, 0, maxValues),
		MaxValues:   maxValues,
		DistinctSet: make(map[string]bool),
	}
}

// Add adds a numeric value to the bucket.
func (b *Bucket) Add(value float64) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.Count++
	b.Sum += value
	b.SumOfSquares += value * value

	if value < b.Min {
		b.Min = value
	}
	if value > b.Max {
		b.Max = value
	}

	now := time.Now()
	if b.FirstEvent.IsZero() {
		b.FirstEvent = now
	}
	b.LastEvent = now

	if len(b.Values) < b.MaxValues {
		b.Values = append(b.Values, value)
	}
}

// AddDistinct adds a key to the distinct set.
func (b *Bucket) AddDistinct(key string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.DistinctSet[key] = true
}

// GetCount returns the event count.
func (b *Bucket) GetCount() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.Count
}

// GetSum returns the sum of values.
func (b *Bucket) GetSum() float64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.Sum
}

// GetAvg returns the average value.
func (b *Bucket) GetAvg() float64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.Count == 0 {
		return 0
	}
	return b.Sum / float64(b.Count)
}

// GetMin returns the minimum value.
func (b *Bucket) GetMin() float64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.Count == 0 {
		return 0
	}
	return b.Min
}

// GetMax returns the maximum value.
func (b *Bucket) GetMax() float64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.Count == 0 {
		return 0
	}
	return b.Max
}

// GetVariance returns the variance of added values.
func (b *Bucket) GetVariance() float64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.Count < 2 {
		return 0
	}
	mean := b.Sum / float64(b.Count)
	return (b.SumOfSquares / float64(b.Count)) - (mean * mean)
}

// GetStdDev returns the standard deviation.
func (b *Bucket) GetStdDev() float64 {
	v := b.GetVariance()
	if v <= 0 {
		return 0
	}
	return math.Sqrt(v)
}

// GetDistinctCount returns the number of distinct values tracked.
func (b *Bucket) GetDistinctCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.DistinctSet)
}

// GetPercentile returns the p-th percentile (0.0 to 1.0) from stored raw values.
func (b *Bucket) GetPercentile(p float64) float64 {
	b.mu.Lock()
	defer b.mu.Unlock()

	if len(b.Values) == 0 {
		return 0
	}

	sorted := make([]float64, len(b.Values))
	copy(sorted, b.Values)
	sort.Float64s(sorted)

	if p <= 0 {
		return sorted[0]
	}
	if p >= 1 {
		return sorted[len(sorted)-1]
	}

	index := p * float64(len(sorted)-1)
	lower := int(math.Floor(index))
	upper := int(math.Ceil(index))

	if lower == upper {
		return sorted[lower]
	}

	fraction := index - float64(lower)
	return sorted[lower]*(1-fraction) + sorted[upper]*fraction
}

// GetRate returns events per second over the bucket duration.
func (b *Bucket) GetRate() float64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.Count == 0 {
		return 0
	}
	seconds := b.Duration.Seconds()
	if seconds <= 0 {
		return 0
	}
	return float64(b.Count) / seconds
}

// IsExpired returns true if the bucket end time is before now.
func (b *Bucket) IsExpired(now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return now.After(b.EndTime)
}

// Contains returns true if the given time falls within the bucket.
func (b *Bucket) Contains(t time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return !t.Before(b.StartTime) && t.Before(b.EndTime)
}

// Merge merges another bucket into this one.
func (b *Bucket) Merge(other *Bucket) {
	b.mu.Lock()
	other.mu.Lock()
	defer other.mu.Unlock()
	defer b.mu.Unlock()

	b.Count += other.Count
	b.Sum += other.Sum
	b.SumOfSquares += other.SumOfSquares

	if other.Count > 0 {
		if other.Min < b.Min {
			b.Min = other.Min
		}
		if other.Max > b.Max {
			b.Max = other.Max
		}
	}

	if !other.FirstEvent.IsZero() && (b.FirstEvent.IsZero() || other.FirstEvent.Before(b.FirstEvent)) {
		b.FirstEvent = other.FirstEvent
	}
	if other.LastEvent.After(b.LastEvent) {
		b.LastEvent = other.LastEvent
	}

	remaining := b.MaxValues - len(b.Values)
	if remaining > 0 {
		if remaining >= len(other.Values) {
			b.Values = append(b.Values, other.Values...)
		} else {
			b.Values = append(b.Values, other.Values[:remaining]...)
		}
	}

	for k := range other.DistinctSet {
		b.DistinctSet[k] = true
	}
}

// Reset clears all bucket state.
func (b *Bucket) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.Count = 0
	b.Sum = 0
	b.Min = math.MaxFloat64
	b.Max = -math.MaxFloat64
	b.SumOfSquares = 0
	b.Values = b.Values[:0]
	b.DistinctSet = make(map[string]bool)
	b.FirstEvent = time.Time{}
	b.LastEvent = time.Time{}
}

// Snapshot returns a thread-safe copy of the bucket's state.
func (b *Bucket) Snapshot() BucketSnapshot {
	b.mu.Lock()
	defer b.mu.Unlock()

	snap := BucketSnapshot{
		StartTime:     b.StartTime,
		EndTime:       b.EndTime,
		Count:         b.Count,
		Sum:           b.Sum,
		DistinctCount: len(b.DistinctSet),
	}

	if b.Count > 0 {
		snap.Avg = b.Sum / float64(b.Count)
		snap.Min = b.Min
		snap.Max = b.Max
		seconds := b.Duration.Seconds()
		if seconds > 0 {
			snap.Rate = float64(b.Count) / seconds
		}
	}
	return snap
}
