package benchmark_test

import (
	"sync"
	"sync/atomic"
	"testing"
)

// BenchmarkMutexLock measures mutex lock+unlock overhead.
func BenchmarkMutexLock(b *testing.B) {
	var mu sync.Mutex
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		mu.Lock()
		mu.Unlock()
	}
}

// BenchmarkRWMutexRead measures RWMutex read lock overhead.
func BenchmarkRWMutexRead(b *testing.B) {
	var mu sync.RWMutex
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		mu.RLock()
		mu.RUnlock()
	}
}

// BenchmarkRWMutexWrite measures RWMutex write lock overhead.
func BenchmarkRWMutexWrite(b *testing.B) {
	var mu sync.RWMutex
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		mu.Lock()
		mu.Unlock()
	}
}

// BenchmarkAtomicIncrement measures atomic Add64 performance.
func BenchmarkAtomicIncrement(b *testing.B) {
	var counter int64
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		atomic.AddInt64(&counter, 1)
	}
}

// BenchmarkAtomicLoad measures atomic Load64 performance.
func BenchmarkAtomicLoad(b *testing.B) {
	var counter int64
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = atomic.LoadInt64(&counter)
	}
}

// BenchmarkAtomicBoolLoad measures atomic.Bool Load performance.
func BenchmarkAtomicBoolLoad(b *testing.B) {
	var flag atomic.Bool
	flag.Store(true)
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = flag.Load()
	}
}

// BenchmarkMutexVsAtomic_Mutex shows mutex cost for a simple counter.
func BenchmarkMutexVsAtomic_Mutex(b *testing.B) {
	var mu sync.Mutex
	var counter int64
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		mu.Lock()
		counter++
		mu.Unlock()
	}
	_ = counter
}

// BenchmarkMutexVsAtomic_Atomic shows atomic cost for the same counter.
func BenchmarkMutexVsAtomic_Atomic(b *testing.B) {
	var counter int64
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		atomic.AddInt64(&counter, 1)
	}
}

// BenchmarkMapConcurrentRead_WithRWMutex measures concurrent reads on a map guarded by RWMutex.
func BenchmarkMapConcurrentRead_WithRWMutex(b *testing.B) {
	var mu sync.RWMutex
	m := map[string]int{"key": 1, "foo": 2, "bar": 3}

	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			mu.RLock()
			_ = m["key"]
			mu.RUnlock()
		}
	})
}

// BenchmarkSyncMap_Store measures sync.Map Store performance.
func BenchmarkSyncMap_Store(b *testing.B) {
	var m sync.Map
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		m.Store("key", i)
	}
}

// BenchmarkSyncMap_Load measures sync.Map Load performance.
func BenchmarkSyncMap_Load(b *testing.B) {
	var m sync.Map
	m.Store("key", 42)
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, _ = m.Load("key")
	}
}
