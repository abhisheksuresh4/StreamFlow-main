// internal/backpressure/rate_limiter_test.go
package backpressure

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestNewRateLimiter(t *testing.T) {
	rl := NewRateLimiter(RateLimiterConfig{
		Name:  "test",
		Rate:  100,
		Burst: 10,
	})

	if rl.name != "test" {
		t.Errorf("name = %q, want %q", rl.name, "test")
	}
	if rl.rate != 100 {
		t.Errorf("rate = %v, want 100", rl.rate)
	}
	if rl.burst != 10 {
		t.Errorf("burst = %d, want 10", rl.burst)
	}
}

func TestRateLimiter_Allow(t *testing.T) {
	rl := NewRateLimiter(RateLimiterConfig{
		Name:  "test",
		Rate:  1000,
		Burst: 5,
	})

	// Should allow up to burst
	for i := 0; i < 5; i++ {
		if !rl.Allow() {
			t.Errorf("expected Allow() to return true for request %d", i)
		}
	}
}

func TestRateLimiter_Deny(t *testing.T) {
	rl := NewRateLimiter(RateLimiterConfig{
		Name:  "test",
		Rate:  1, // Very slow refill
		Burst: 3,
	})

	// Exhaust burst
	for i := 0; i < 3; i++ {
		rl.Allow()
	}

	// Next should be denied
	if rl.Allow() {
		t.Error("expected Allow() to return false when exhausted")
	}
}

func TestRateLimiter_Refill(t *testing.T) {
	rl := NewRateLimiter(RateLimiterConfig{
		Name:  "test",
		Rate:  100, // 100 tokens/sec
		Burst: 10,
	})

	// Exhaust all tokens
	for i := 0; i < 10; i++ {
		rl.Allow()
	}

	// Wait for refill
	time.Sleep(60 * time.Millisecond)

	// Should have some tokens now
	if !rl.Allow() {
		t.Error("expected Allow() to return true after refill")
	}
}

func TestRateLimiter_Burst(t *testing.T) {
	rl := NewRateLimiter(RateLimiterConfig{
		Name:  "test",
		Rate:  10000,
		Burst: 20,
	})

	// All 20 burst should succeed
	count := 0
	for i := 0; i < 20; i++ {
		if rl.Allow() {
			count++
		}
	}

	if count != 20 {
		t.Errorf("expected 20 allowed, got %d", count)
	}
}

func TestRateLimiter_AllowN(t *testing.T) {
	rl := NewRateLimiter(RateLimiterConfig{
		Name:  "test",
		Rate:  1000,
		Burst: 10,
	})

	if !rl.AllowN(5) {
		t.Error("expected AllowN(5) to succeed")
	}

	if !rl.AllowN(5) {
		t.Error("expected second AllowN(5) to succeed")
	}

	if rl.AllowN(1) {
		t.Error("expected AllowN(1) to fail after exhausting burst")
	}
}

func TestRateLimiter_Wait(t *testing.T) {
	rl := NewRateLimiter(RateLimiterConfig{
		Name:  "test",
		Rate:  1000,
		Burst: 1,
	})

	// Use the first token
	rl.Allow()

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	err := rl.Wait(ctx)
	if err != nil {
		t.Errorf("expected Wait to succeed, got %v", err)
	}
}

func TestRateLimiter_WaitTimeout(t *testing.T) {
	rl := NewRateLimiter(RateLimiterConfig{
		Name:  "test",
		Rate:  0.1, // Very slow
		Burst: 1,
	})

	// Exhaust token
	rl.Allow()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	err := rl.Wait(ctx)
	if err == nil {
		t.Error("expected Wait to fail with timeout")
	}
}

func TestRateLimiter_SetRate(t *testing.T) {
	rl := NewRateLimiter(RateLimiterConfig{
		Name:  "test",
		Rate:  100,
		Burst: 10,
	})

	rl.SetRate(200)
	stats := rl.GetStats()
	if stats.Rate != 200 {
		t.Errorf("Rate = %v, want 200", stats.Rate)
	}
}

func TestRateLimiter_Reset(t *testing.T) {
	rl := NewRateLimiter(RateLimiterConfig{
		Name:  "test",
		Rate:  100,
		Burst: 5,
	})

	for i := 0; i < 5; i++ {
		rl.Allow()
	}
	if rl.Allow() {
		t.Error("expected exhausted after 5 allows")
	}

	rl.Reset()
	if !rl.Allow() {
		t.Error("expected Allow() to succeed after reset")
	}

	stats := rl.GetStats()
	if stats.TotalRequests != 1 {
		t.Errorf("TotalRequests = %d, want 1 after reset", stats.TotalRequests)
	}
}

func TestRateLimiter_Stats(t *testing.T) {
	rl := NewRateLimiter(RateLimiterConfig{
		Name:  "test-stats",
		Rate:  100,
		Burst: 3,
	})

	rl.Allow()
	rl.Allow()
	rl.Allow()
	rl.Allow() // This should be throttled

	stats := rl.GetStats()
	if stats.Name != "test-stats" {
		t.Errorf("Name = %q, want %q", stats.Name, "test-stats")
	}
	if stats.TotalRequests != 4 {
		t.Errorf("TotalRequests = %d, want 4", stats.TotalRequests)
	}
	if stats.AllowedRequests != 3 {
		t.Errorf("AllowedRequests = %d, want 3", stats.AllowedRequests)
	}
	if stats.ThrottledRequests != 1 {
		t.Errorf("ThrottledRequests = %d, want 1", stats.ThrottledRequests)
	}
}

func TestRateLimiter_ConcurrentAccess(t *testing.T) {
	rl := NewRateLimiter(RateLimiterConfig{
		Name:  "concurrent",
		Rate:  10000,
		Burst: 1000,
	})

	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rl.Allow()
		}()
	}
	wg.Wait()

	stats := rl.GetStats()
	if stats.TotalRequests != 100 {
		t.Errorf("TotalRequests = %d, want 100", stats.TotalRequests)
	}
}

func TestClientRateLimiter_PerClient(t *testing.T) {
	cl := NewClientRateLimiter(RateLimiterConfig{
		Rate:  1000,
		Burst: 5,
	}, 100, 60*time.Second)

	// Client A should get 5 allows
	for i := 0; i < 5; i++ {
		if !cl.Allow("clientA") {
			t.Errorf("expected clientA Allow() #%d to succeed", i)
		}
	}
	if cl.Allow("clientA") {
		t.Error("expected clientA to be throttled after burst")
	}

	// Client B should independently get 5 allows
	for i := 0; i < 5; i++ {
		if !cl.Allow("clientB") {
			t.Errorf("expected clientB Allow() #%d to succeed", i)
		}
	}
}

func TestClientRateLimiter_MaxClients(t *testing.T) {
	cl := NewClientRateLimiter(RateLimiterConfig{
		Rate:  1000,
		Burst: 5,
	}, 3, 60*time.Second)

	cl.Allow("a")
	cl.Allow("b")
	cl.Allow("c")

	if cl.ClientCount() != 3 {
		t.Errorf("ClientCount = %d, want 3", cl.ClientCount())
	}

	// Adding a 4th should evict the oldest
	cl.Allow("d")

	if cl.ClientCount() != 3 {
		t.Errorf("ClientCount after eviction = %d, want 3", cl.ClientCount())
	}
}

func TestClientRateLimiter_Cleanup(t *testing.T) {
	cl := NewClientRateLimiter(RateLimiterConfig{
		Rate:  1000,
		Burst: 5,
	}, 100, 50*time.Millisecond)

	cl.Allow("client1")
	cl.Allow("client2")

	time.Sleep(60 * time.Millisecond)

	cl.Cleanup()

	if cl.ClientCount() != 0 {
		t.Errorf("ClientCount after cleanup = %d, want 0", cl.ClientCount())
	}
}

func TestClientRateLimiter_CustomRate(t *testing.T) {
	cl := NewClientRateLimiter(RateLimiterConfig{
		Rate:  100,
		Burst: 5,
	}, 100, 60*time.Second)

	cl.SetClientRate("vip", 10000)

	limiter := cl.GetLimiter("vip")
	stats := limiter.GetStats()
	if stats.Rate != 10000 {
		t.Errorf("VIP rate = %v, want 10000", stats.Rate)
	}
}

func TestClientRateLimiter_RemoveClient(t *testing.T) {
	cl := NewClientRateLimiter(RateLimiterConfig{
		Rate:  1000,
		Burst: 5,
	}, 100, 60*time.Second)

	cl.Allow("client1")
	cl.RemoveClient("client1")

	if cl.ClientCount() != 0 {
		t.Errorf("ClientCount = %d, want 0 after remove", cl.ClientCount())
	}
}
