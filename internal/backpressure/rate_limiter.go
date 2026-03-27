// internal/backpressure/rate_limiter.go
package backpressure

import (
	"context"
	"sync"
	"time"
)

// ============================================================================
// Rate Limiter Config
// ============================================================================

// RateLimiterConfig holds configuration for a rate limiter
type RateLimiterConfig struct {
	Name    string
	Rate    float64 // Tokens per second
	Burst   int     // Maximum burst size
	Enabled bool
}

// ============================================================================
// Rate Limiter Stats
// ============================================================================

// RateLimiterStats holds statistics for a rate limiter
type RateLimiterStats struct {
	Name              string
	TotalRequests     int64
	AllowedRequests   int64
	ThrottledRequests int64
	CurrentTokens     float64
	Rate              float64
	Burst             int
}

// ============================================================================
// Reservation
// ============================================================================

// Reservation represents a reserved token
type Reservation struct {
	OK        bool
	Delay     time.Duration
	Tokens    int
	TimeToAct time.Time
}

// ============================================================================
// Rate Limiter (Token Bucket)
// ============================================================================

// RateLimiter implements a token bucket rate limiter
type RateLimiter struct {
	name       string
	rate       float64
	burst      int
	tokens     float64
	lastRefill time.Time
	mu         sync.Mutex

	// Stats
	totalRequests     int64
	allowedRequests   int64
	throttledRequests int64
}

// NewRateLimiter creates a new rate limiter
func NewRateLimiter(config RateLimiterConfig) *RateLimiter {
	if config.Rate <= 0 {
		config.Rate = 1000
	}
	if config.Burst <= 0 {
		config.Burst = 100
	}

	return &RateLimiter{
		name:       config.Name,
		rate:       config.Rate,
		burst:      config.Burst,
		tokens:     float64(config.Burst),
		lastRefill: time.Now(),
	}
}

// Allow checks if a single request is allowed (consumes 1 token)
func (rl *RateLimiter) Allow() bool {
	return rl.AllowN(1)
}

// AllowN checks if n tokens are available and consumes them
func (rl *RateLimiter) AllowN(n int) bool {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	rl.totalRequests++
	rl.refillTokens()

	if rl.tokens >= float64(n) {
		rl.tokens -= float64(n)
		rl.allowedRequests++
		return true
	}

	rl.throttledRequests++
	return false
}

// Wait blocks until a token is available or context is cancelled
func (rl *RateLimiter) Wait(ctx context.Context) error {
	return rl.WaitN(ctx, 1)
}

// WaitN blocks until n tokens are available or context is cancelled
func (rl *RateLimiter) WaitN(ctx context.Context, n int) error {
	for {
		if rl.AllowN(n) {
			return nil
		}

		// Calculate time to wait for tokens
		rl.mu.Lock()
		needed := float64(n) - rl.tokens
		waitTime := time.Duration(needed / rl.rate * float64(time.Second))
		if waitTime < time.Millisecond {
			waitTime = time.Millisecond
		}
		rl.mu.Unlock()

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(waitTime):
			// Try again
		}
	}
}

// Reserve reserves a token and returns reservation info
func (rl *RateLimiter) Reserve() Reservation {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	rl.refillTokens()

	if rl.tokens >= 1 {
		rl.tokens--
		return Reservation{
			OK:        true,
			Delay:     0,
			Tokens:    1,
			TimeToAct: time.Now(),
		}
	}

	// Calculate delay until token available
	needed := 1.0 - rl.tokens
	delay := time.Duration(needed / rl.rate * float64(time.Second))

	return Reservation{
		OK:        true,
		Delay:     delay,
		Tokens:    1,
		TimeToAct: time.Now().Add(delay),
	}
}

// SetRate updates the rate dynamically
func (rl *RateLimiter) SetRate(rate float64) {
	rl.mu.Lock()
	defer rl.mu.Unlock()
	rl.refillTokens()
	rl.rate = rate
}

// SetBurst updates the burst size dynamically
func (rl *RateLimiter) SetBurst(burst int) {
	rl.mu.Lock()
	defer rl.mu.Unlock()
	rl.burst = burst
	if rl.tokens > float64(burst) {
		rl.tokens = float64(burst)
	}
}

// GetStats returns rate limiter statistics
func (rl *RateLimiter) GetStats() RateLimiterStats {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	rl.refillTokens()

	return RateLimiterStats{
		Name:              rl.name,
		TotalRequests:     rl.totalRequests,
		AllowedRequests:   rl.allowedRequests,
		ThrottledRequests: rl.throttledRequests,
		CurrentTokens:     rl.tokens,
		Rate:              rl.rate,
		Burst:             rl.burst,
	}
}

// Reset resets the rate limiter
func (rl *RateLimiter) Reset() {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	rl.tokens = float64(rl.burst)
	rl.lastRefill = time.Now()
	rl.totalRequests = 0
	rl.allowedRequests = 0
	rl.throttledRequests = 0
}

// refillTokens adds tokens based on elapsed time (must be called with lock held)
func (rl *RateLimiter) refillTokens() {
	now := time.Now()
	elapsed := now.Sub(rl.lastRefill).Seconds()

	rl.tokens += elapsed * rl.rate
	if rl.tokens > float64(rl.burst) {
		rl.tokens = float64(rl.burst)
	}

	rl.lastRefill = now
}

// ============================================================================
// Client Rate Limiter (Per-Client)
// ============================================================================

// ClientRateLimiter manages per-client rate limiters
type ClientRateLimiter struct {
	limiters        map[string]*RateLimiter
	defaultConfig   RateLimiterConfig
	mu              sync.RWMutex
	maxClients      int
	cleanupInterval time.Duration
	lastAccess      map[string]time.Time
}

// NewClientRateLimiter creates a new per-client rate limiter
func NewClientRateLimiter(defaultConfig RateLimiterConfig, maxClients int, cleanupInterval time.Duration) *ClientRateLimiter {
	if maxClients <= 0 {
		maxClients = 10000
	}
	if cleanupInterval <= 0 {
		cleanupInterval = 60 * time.Second
	}

	return &ClientRateLimiter{
		limiters:        make(map[string]*RateLimiter),
		defaultConfig:   defaultConfig,
		maxClients:      maxClients,
		cleanupInterval: cleanupInterval,
		lastAccess:      make(map[string]time.Time),
	}
}

// Allow checks if a request from the given client is allowed
func (cl *ClientRateLimiter) Allow(clientID string) bool {
	limiter := cl.GetLimiter(clientID)

	cl.mu.Lock()
	cl.lastAccess[clientID] = time.Now()
	cl.mu.Unlock()

	return limiter.Allow()
}

// GetLimiter gets or creates a rate limiter for a client
func (cl *ClientRateLimiter) GetLimiter(clientID string) *RateLimiter {
	cl.mu.RLock()
	limiter, ok := cl.limiters[clientID]
	cl.mu.RUnlock()

	if ok {
		return limiter
	}

	cl.mu.Lock()
	defer cl.mu.Unlock()

	// Double-check after acquiring write lock
	if limiter, ok := cl.limiters[clientID]; ok {
		return limiter
	}

	// Enforce max clients - remove oldest if at limit
	if len(cl.limiters) >= cl.maxClients {
		cl.evictOldest()
	}

	config := cl.defaultConfig
	config.Name = "client-" + clientID
	limiter = NewRateLimiter(config)
	cl.limiters[clientID] = limiter
	cl.lastAccess[clientID] = time.Now()

	return limiter
}

// SetClientRate sets a custom rate for a specific client
func (cl *ClientRateLimiter) SetClientRate(clientID string, rate float64) {
	limiter := cl.GetLimiter(clientID)
	limiter.SetRate(rate)
}

// RemoveClient removes a client's rate limiter
func (cl *ClientRateLimiter) RemoveClient(clientID string) {
	cl.mu.Lock()
	defer cl.mu.Unlock()

	delete(cl.limiters, clientID)
	delete(cl.lastAccess, clientID)
}

// Cleanup removes stale client entries that haven't been accessed within the cleanup interval
func (cl *ClientRateLimiter) Cleanup() {
	cl.mu.Lock()
	defer cl.mu.Unlock()

	now := time.Now()
	for id, lastAccess := range cl.lastAccess {
		if now.Sub(lastAccess) > cl.cleanupInterval {
			delete(cl.limiters, id)
			delete(cl.lastAccess, id)
		}
	}
}

// GetStats returns statistics for all client limiters
func (cl *ClientRateLimiter) GetStats() map[string]RateLimiterStats {
	cl.mu.RLock()
	defer cl.mu.RUnlock()

	stats := make(map[string]RateLimiterStats, len(cl.limiters))
	for id, limiter := range cl.limiters {
		stats[id] = limiter.GetStats()
	}
	return stats
}

// ClientCount returns the number of tracked clients
func (cl *ClientRateLimiter) ClientCount() int {
	cl.mu.RLock()
	defer cl.mu.RUnlock()
	return len(cl.limiters)
}

// evictOldest removes the least recently accessed client (must be called with write lock)
func (cl *ClientRateLimiter) evictOldest() {
	var oldestID string
	var oldestTime time.Time

	for id, lastAccess := range cl.lastAccess {
		if oldestID == "" || lastAccess.Before(oldestTime) {
			oldestID = id
			oldestTime = lastAccess
		}
	}

	if oldestID != "" {
		delete(cl.limiters, oldestID)
		delete(cl.lastAccess, oldestID)
	}
}
