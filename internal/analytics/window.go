package analytics

import (
	"streaming-platform-go/internal/models"
	"sync"
	"time"
)

// WindowType represents the type of time window.
type WindowType string

const (
	WindowTumbling WindowType = "tumbling"
	WindowSliding  WindowType = "sliding"
	WindowSession  WindowType = "session"
)

// Window is the interface for all window types.
type Window interface {
	Name() string
	Type() WindowType
	Add(event *models.Event, value float64, distinctKey string)
	GetResult() WindowResult
	GetResultForGroup(key GroupKey) WindowResult
	GetAllGroupResults() map[string]WindowResult
	GetTimeSeries(steps int) []TimeSeriesPoint
	Expire(now time.Time)
	Reset()
}

// WindowConfig defines window configuration.
type WindowConfig struct {
	Name               string        `json:"name" yaml:"name"`
	Type               WindowType    `json:"type" yaml:"type"`
	Duration           time.Duration `json:"duration" yaml:"duration"`
	BucketSize         time.Duration `json:"bucket_size" yaml:"bucket_size"`
	MaxGroups          int           `json:"max_groups,omitempty" yaml:"max_groups,omitempty"`
	MaxValuesPerBucket int           `json:"max_values_per_bucket,omitempty" yaml:"max_values_per_bucket,omitempty"`
	SessionIdleTimeout time.Duration `json:"session_idle_timeout,omitempty" yaml:"session_idle_timeout,omitempty"`
}

// WindowResult holds aggregated results for a window.
type WindowResult struct {
	WindowName    string        `json:"window_name"`
	WindowType    WindowType    `json:"window_type"`
	Duration      time.Duration `json:"duration"`
	StartTime     time.Time     `json:"start_time"`
	EndTime       time.Time     `json:"end_time"`
	Count         int64         `json:"count"`
	Sum           float64       `json:"sum"`
	Avg           float64       `json:"avg"`
	Min           float64       `json:"min"`
	Max           float64       `json:"max"`
	Rate          float64       `json:"rate"`
	DistinctCount int           `json:"distinct_count"`
	P50           float64       `json:"p50"`
	P95           float64       `json:"p95"`
	P99           float64       `json:"p99"`
	StdDev        float64       `json:"stddev"`
	BucketCount   int           `json:"bucket_count"`
	GroupKey      GroupKey      `json:"group_key,omitempty"`
}

// TimeSeriesPoint represents a single data point in a time series.
type TimeSeriesPoint struct {
	Timestamp time.Time `json:"timestamp"`
	Value     float64   `json:"value"`
	Count     int64     `json:"count"`
	Rate      float64   `json:"rate"`
}

// --- SlidingWindow ---

// SlidingWindow implements overlapping windows using sub-buckets.
type SlidingWindow struct {
	config        WindowConfig
	globalBuckets []*Bucket
	groupBuckets  map[string][]*Bucket
	grouper       *Grouper
	mu            sync.RWMutex
}

// NewSlidingWindow creates a new sliding window.
func NewSlidingWindow(config WindowConfig, grouper *Grouper) *SlidingWindow {
	if config.BucketSize <= 0 {
		config.BucketSize = config.Duration / 6
	}
	if config.MaxValuesPerBucket <= 0 {
		config.MaxValuesPerBucket = 1000
	}
	if config.MaxGroups <= 0 {
		config.MaxGroups = 1000
	}
	return &SlidingWindow{
		config:        config,
		globalBuckets: make([]*Bucket, 0),
		groupBuckets:  make(map[string][]*Bucket),
		grouper:       grouper,
	}
}

func (w *SlidingWindow) Name() string     { return w.config.Name }
func (w *SlidingWindow) Type() WindowType { return WindowSliding }

// Add adds an event value to the current bucket.
func (w *SlidingWindow) Add(event *models.Event, value float64, distinctKey string) {
	w.mu.Lock()
	defer w.mu.Unlock()

	now := time.Now()
	bucket := w.getCurrentBucket(now)
	bucket.Add(value)
	if distinctKey != "" {
		bucket.AddDistinct(distinctKey)
	}

	if w.grouper != nil {
		key := w.grouper.GetGroupKey(event)
		if len(w.groupBuckets) < w.config.MaxGroups || w.groupBuckets[key.Hash] != nil {
			gb := w.getCurrentBucketForGroup(key.Hash, now)
			gb.Add(value)
			if distinctKey != "" {
				gb.AddDistinct(distinctKey)
			}
		}
	}
}

// GetResult returns aggregated result across all buckets in the window.
func (w *SlidingWindow) GetResult() WindowResult {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.aggregateBuckets(w.globalBuckets)
}

// GetResultForGroup returns the result for a specific group.
func (w *SlidingWindow) GetResultForGroup(key GroupKey) WindowResult {
	w.mu.RLock()
	defer w.mu.RUnlock()

	buckets, ok := w.groupBuckets[key.Hash]
	if !ok {
		return WindowResult{WindowName: w.config.Name, WindowType: WindowSliding}
	}
	result := w.aggregateBuckets(buckets)
	result.GroupKey = key
	return result
}

// GetAllGroupResults returns results for all groups.
func (w *SlidingWindow) GetAllGroupResults() map[string]WindowResult {
	w.mu.RLock()
	defer w.mu.RUnlock()

	results := make(map[string]WindowResult, len(w.groupBuckets))
	for hash, buckets := range w.groupBuckets {
		result := w.aggregateBuckets(buckets)
		result.GroupKey = GroupKey{Hash: hash}
		results[hash] = result
	}
	return results
}

// GetTimeSeries returns time series data points.
func (w *SlidingWindow) GetTimeSeries(steps int) []TimeSeriesPoint {
	w.mu.RLock()
	defer w.mu.RUnlock()

	if len(w.globalBuckets) == 0 || steps <= 0 {
		return nil
	}

	points := make([]TimeSeriesPoint, 0, len(w.globalBuckets))
	for _, b := range w.globalBuckets {
		snap := b.Snapshot()
		points = append(points, TimeSeriesPoint{
			Timestamp: snap.StartTime,
			Value:     float64(snap.Count),
			Count:     snap.Count,
			Rate:      snap.Rate,
		})
	}

	if steps > 0 && len(points) > steps {
		points = points[len(points)-steps:]
	}
	return points
}

// Expire removes buckets that are outside the window duration.
func (w *SlidingWindow) Expire(now time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()

	cutoff := now.Add(-w.config.Duration)

	w.globalBuckets = filterBuckets(w.globalBuckets, cutoff)

	for hash, buckets := range w.groupBuckets {
		filtered := filterBuckets(buckets, cutoff)
		if len(filtered) == 0 {
			delete(w.groupBuckets, hash)
		} else {
			w.groupBuckets[hash] = filtered
		}
	}
}

// Reset clears all data.
func (w *SlidingWindow) Reset() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.globalBuckets = make([]*Bucket, 0)
	w.groupBuckets = make(map[string][]*Bucket)
}

func (w *SlidingWindow) getCurrentBucket(now time.Time) *Bucket {
	if len(w.globalBuckets) > 0 {
		last := w.globalBuckets[len(w.globalBuckets)-1]
		if last.Contains(now) {
			return last
		}
	}
	bucketStart := now.Truncate(w.config.BucketSize)
	b := NewBucket(bucketStart, w.config.BucketSize, w.config.MaxValuesPerBucket)
	w.globalBuckets = append(w.globalBuckets, b)
	return b
}

func (w *SlidingWindow) getCurrentBucketForGroup(hash string, now time.Time) *Bucket {
	buckets := w.groupBuckets[hash]
	if len(buckets) > 0 {
		last := buckets[len(buckets)-1]
		if last.Contains(now) {
			return last
		}
	}
	bucketStart := now.Truncate(w.config.BucketSize)
	b := NewBucket(bucketStart, w.config.BucketSize, w.config.MaxValuesPerBucket)
	w.groupBuckets[hash] = append(w.groupBuckets[hash], b)
	return b
}

func (w *SlidingWindow) aggregateBuckets(buckets []*Bucket) WindowResult {
	result := WindowResult{
		WindowName: w.config.Name,
		WindowType: WindowSliding,
		Duration:   w.config.Duration,
	}

	if len(buckets) == 0 {
		return result
	}

	merged := NewBucket(buckets[0].StartTime, w.config.Duration, w.config.MaxValuesPerBucket)
	for _, b := range buckets {
		merged.Merge(b)
	}

	result.StartTime = buckets[0].StartTime
	result.EndTime = buckets[len(buckets)-1].EndTime
	result.Count = merged.GetCount()
	result.Sum = merged.GetSum()
	result.Avg = merged.GetAvg()
	result.Min = merged.GetMin()
	result.Max = merged.GetMax()
	result.Rate = float64(merged.GetCount()) / w.config.Duration.Seconds()
	result.DistinctCount = merged.GetDistinctCount()
	result.P50 = merged.GetPercentile(0.50)
	result.P95 = merged.GetPercentile(0.95)
	result.P99 = merged.GetPercentile(0.99)
	result.StdDev = merged.GetStdDev()
	result.BucketCount = len(buckets)

	return result
}

// --- TumblingWindow ---

// TumblingWindow implements fixed, non-overlapping windows.
type TumblingWindow struct {
	config           WindowConfig
	currentBucket    *Bucket
	previousBucket   *Bucket
	groupBuckets     map[string]*Bucket
	prevGroupBuckets map[string]*Bucket
	grouper          *Grouper
	mu               sync.RWMutex
}

// NewTumblingWindow creates a new tumbling window.
func NewTumblingWindow(config WindowConfig, grouper *Grouper) *TumblingWindow {
	if config.MaxValuesPerBucket <= 0 {
		config.MaxValuesPerBucket = 1000
	}
	if config.MaxGroups <= 0 {
		config.MaxGroups = 1000
	}
	now := time.Now()
	bucketStart := now.Truncate(config.Duration)
	return &TumblingWindow{
		config:           config,
		currentBucket:    NewBucket(bucketStart, config.Duration, config.MaxValuesPerBucket),
		groupBuckets:     make(map[string]*Bucket),
		prevGroupBuckets: make(map[string]*Bucket),
		grouper:          grouper,
	}
}

func (w *TumblingWindow) Name() string     { return w.config.Name }
func (w *TumblingWindow) Type() WindowType { return WindowTumbling }

func (w *TumblingWindow) Add(event *models.Event, value float64, distinctKey string) {
	w.mu.Lock()
	defer w.mu.Unlock()

	now := time.Now()
	w.rotateIfNeeded(now)

	w.currentBucket.Add(value)
	if distinctKey != "" {
		w.currentBucket.AddDistinct(distinctKey)
	}

	if w.grouper != nil {
		key := w.grouper.GetGroupKey(event)
		if len(w.groupBuckets) < w.config.MaxGroups || w.groupBuckets[key.Hash] != nil {
			gb := w.getGroupBucket(key.Hash, now)
			gb.Add(value)
			if distinctKey != "" {
				gb.AddDistinct(distinctKey)
			}
		}
	}
}

func (w *TumblingWindow) GetResult() WindowResult {
	w.mu.RLock()
	defer w.mu.RUnlock()

	return w.bucketToResult(w.currentBucket)
}

func (w *TumblingWindow) GetResultForGroup(key GroupKey) WindowResult {
	w.mu.RLock()
	defer w.mu.RUnlock()

	b, ok := w.groupBuckets[key.Hash]
	if !ok {
		return WindowResult{WindowName: w.config.Name, WindowType: WindowTumbling}
	}
	result := w.bucketToResult(b)
	result.GroupKey = key
	return result
}

func (w *TumblingWindow) GetAllGroupResults() map[string]WindowResult {
	w.mu.RLock()
	defer w.mu.RUnlock()

	results := make(map[string]WindowResult, len(w.groupBuckets))
	for hash, b := range w.groupBuckets {
		result := w.bucketToResult(b)
		result.GroupKey = GroupKey{Hash: hash}
		results[hash] = result
	}
	return results
}

func (w *TumblingWindow) GetTimeSeries(steps int) []TimeSeriesPoint {
	w.mu.RLock()
	defer w.mu.RUnlock()

	points := make([]TimeSeriesPoint, 0, 2)
	if w.previousBucket != nil {
		snap := w.previousBucket.Snapshot()
		points = append(points, TimeSeriesPoint{
			Timestamp: snap.StartTime,
			Value:     float64(snap.Count),
			Count:     snap.Count,
			Rate:      snap.Rate,
		})
	}
	snap := w.currentBucket.Snapshot()
	points = append(points, TimeSeriesPoint{
		Timestamp: snap.StartTime,
		Value:     float64(snap.Count),
		Count:     snap.Count,
		Rate:      snap.Rate,
	})
	return points
}

func (w *TumblingWindow) Expire(now time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.rotateIfNeeded(now)
}

func (w *TumblingWindow) Reset() {
	w.mu.Lock()
	defer w.mu.Unlock()
	now := time.Now()
	bucketStart := now.Truncate(w.config.Duration)
	w.currentBucket = NewBucket(bucketStart, w.config.Duration, w.config.MaxValuesPerBucket)
	w.previousBucket = nil
	w.groupBuckets = make(map[string]*Bucket)
	w.prevGroupBuckets = make(map[string]*Bucket)
}

func (w *TumblingWindow) rotateIfNeeded(now time.Time) {
	if now.Before(w.currentBucket.EndTime) {
		return
	}
	w.previousBucket = w.currentBucket
	w.prevGroupBuckets = w.groupBuckets

	bucketStart := now.Truncate(w.config.Duration)
	w.currentBucket = NewBucket(bucketStart, w.config.Duration, w.config.MaxValuesPerBucket)
	w.groupBuckets = make(map[string]*Bucket)
}

func (w *TumblingWindow) getGroupBucket(hash string, now time.Time) *Bucket {
	if b, ok := w.groupBuckets[hash]; ok {
		return b
	}
	bucketStart := now.Truncate(w.config.Duration)
	b := NewBucket(bucketStart, w.config.Duration, w.config.MaxValuesPerBucket)
	w.groupBuckets[hash] = b
	return b
}

func (w *TumblingWindow) bucketToResult(b *Bucket) WindowResult {
	return WindowResult{
		WindowName:    w.config.Name,
		WindowType:    WindowTumbling,
		Duration:      w.config.Duration,
		StartTime:     b.StartTime,
		EndTime:       b.EndTime,
		Count:         b.GetCount(),
		Sum:           b.GetSum(),
		Avg:           b.GetAvg(),
		Min:           b.GetMin(),
		Max:           b.GetMax(),
		Rate:          b.GetRate(),
		DistinctCount: b.GetDistinctCount(),
		P50:           b.GetPercentile(0.50),
		P95:           b.GetPercentile(0.95),
		P99:           b.GetPercentile(0.99),
		StdDev:        b.GetStdDev(),
		BucketCount:   1,
	}
}

// --- SessionWindow ---

// SessionState tracks an active session.
type SessionState struct {
	Key          GroupKey
	Bucket       *Bucket
	LastActivity time.Time
	StartTime    time.Time
}

// SessionWindow implements activity-based windows.
type SessionWindow struct {
	config      WindowConfig
	sessions    map[string]*SessionState
	idleTimeout time.Duration
	grouper     *Grouper
	mu          sync.RWMutex
}

// NewSessionWindow creates a new session window.
func NewSessionWindow(config WindowConfig, grouper *Grouper) *SessionWindow {
	if config.SessionIdleTimeout <= 0 {
		config.SessionIdleTimeout = 5 * time.Minute
	}
	if config.MaxValuesPerBucket <= 0 {
		config.MaxValuesPerBucket = 1000
	}
	if config.MaxGroups <= 0 {
		config.MaxGroups = 1000
	}
	return &SessionWindow{
		config:      config,
		sessions:    make(map[string]*SessionState),
		idleTimeout: config.SessionIdleTimeout,
		grouper:     grouper,
	}
}

func (w *SessionWindow) Name() string     { return w.config.Name }
func (w *SessionWindow) Type() WindowType { return WindowSession }

func (w *SessionWindow) Add(event *models.Event, value float64, distinctKey string) {
	w.mu.Lock()
	defer w.mu.Unlock()

	now := time.Now()
	var hash string
	var key GroupKey
	if w.grouper != nil {
		key = w.grouper.GetGroupKey(event)
		hash = key.Hash
	} else {
		hash = "_global"
	}

	session, ok := w.sessions[hash]
	if !ok {
		if len(w.sessions) >= w.config.MaxGroups {
			return
		}
		session = &SessionState{
			Key:          key,
			Bucket:       NewBucket(now, w.config.Duration, w.config.MaxValuesPerBucket),
			StartTime:    now,
			LastActivity: now,
		}
		w.sessions[hash] = session
	}

	session.Bucket.Add(value)
	if distinctKey != "" {
		session.Bucket.AddDistinct(distinctKey)
	}
	session.LastActivity = now
}

func (w *SessionWindow) GetResult() WindowResult {
	w.mu.RLock()
	defer w.mu.RUnlock()

	result := WindowResult{
		WindowName: w.config.Name,
		WindowType: WindowSession,
		Duration:   w.config.Duration,
	}

	if len(w.sessions) == 0 {
		return result
	}

	merged := NewBucket(time.Now(), w.config.Duration, w.config.MaxValuesPerBucket)
	for _, s := range w.sessions {
		merged.Merge(s.Bucket)
	}

	result.Count = merged.GetCount()
	result.Sum = merged.GetSum()
	result.Avg = merged.GetAvg()
	result.Min = merged.GetMin()
	result.Max = merged.GetMax()
	result.Rate = merged.GetRate()
	result.DistinctCount = merged.GetDistinctCount()
	result.BucketCount = len(w.sessions)
	return result
}

func (w *SessionWindow) GetResultForGroup(key GroupKey) WindowResult {
	w.mu.RLock()
	defer w.mu.RUnlock()

	session, ok := w.sessions[key.Hash]
	if !ok {
		return WindowResult{WindowName: w.config.Name, WindowType: WindowSession}
	}
	return WindowResult{
		WindowName:    w.config.Name,
		WindowType:    WindowSession,
		Duration:      w.config.Duration,
		StartTime:     session.StartTime,
		EndTime:       session.LastActivity,
		Count:         session.Bucket.GetCount(),
		Sum:           session.Bucket.GetSum(),
		Avg:           session.Bucket.GetAvg(),
		Min:           session.Bucket.GetMin(),
		Max:           session.Bucket.GetMax(),
		Rate:          session.Bucket.GetRate(),
		DistinctCount: session.Bucket.GetDistinctCount(),
		BucketCount:   1,
		GroupKey:      key,
	}
}

func (w *SessionWindow) GetAllGroupResults() map[string]WindowResult {
	w.mu.RLock()
	defer w.mu.RUnlock()

	results := make(map[string]WindowResult, len(w.sessions))
	for hash, session := range w.sessions {
		results[hash] = WindowResult{
			WindowName:    w.config.Name,
			WindowType:    WindowSession,
			Duration:      w.config.Duration,
			StartTime:     session.StartTime,
			EndTime:       session.LastActivity,
			Count:         session.Bucket.GetCount(),
			Sum:           session.Bucket.GetSum(),
			Avg:           session.Bucket.GetAvg(),
			Min:           session.Bucket.GetMin(),
			Max:           session.Bucket.GetMax(),
			DistinctCount: session.Bucket.GetDistinctCount(),
			BucketCount:   1,
			GroupKey:      GroupKey{Hash: hash},
		}
	}
	return results
}

func (w *SessionWindow) GetTimeSeries(steps int) []TimeSeriesPoint {
	w.mu.RLock()
	defer w.mu.RUnlock()

	points := make([]TimeSeriesPoint, 0, len(w.sessions))
	for _, s := range w.sessions {
		points = append(points, TimeSeriesPoint{
			Timestamp: s.StartTime,
			Value:     float64(s.Bucket.GetCount()),
			Count:     s.Bucket.GetCount(),
			Rate:      s.Bucket.GetRate(),
		})
	}
	return points
}

func (w *SessionWindow) Expire(now time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()

	for hash, session := range w.sessions {
		if now.Sub(session.LastActivity) > w.idleTimeout {
			delete(w.sessions, hash)
		}
	}
}

func (w *SessionWindow) Reset() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.sessions = make(map[string]*SessionState)
}

// GetActiveSessions returns the number of active sessions.
func (w *SessionWindow) GetActiveSessions() int {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return len(w.sessions)
}

// --- Helpers ---

func filterBuckets(buckets []*Bucket, cutoff time.Time) []*Bucket {
	result := make([]*Bucket, 0, len(buckets))
	for _, b := range buckets {
		if !b.EndTime.Before(cutoff) {
			result = append(result, b)
		}
	}
	return result
}
