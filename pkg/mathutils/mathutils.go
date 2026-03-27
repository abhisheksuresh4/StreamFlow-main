// pkg/mathutils/mathutils.go
package mathutils

import (
	"math"
	"sort"
	"sync"
)

// ============================================================================
// Basic Statistical Functions
// ============================================================================

// Sum returns the sum of all values.
func Sum(vals []float64) float64 {
	var s float64
	for _, v := range vals {
		s += v
	}
	return s
}

// Mean returns the arithmetic mean.
func Mean(vals []float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	return Sum(vals) / float64(len(vals))
}

// Median returns the median value.
func Median(vals []float64) float64 {
	n := len(vals)
	if n == 0 {
		return 0
	}
	sorted := make([]float64, n)
	copy(sorted, vals)
	sort.Float64s(sorted)
	if n%2 == 0 {
		return (sorted[n/2-1] + sorted[n/2]) / 2
	}
	return sorted[n/2]
}

// Mode returns the most frequent value(s).
func Mode(vals []float64) []float64 {
	if len(vals) == 0 {
		return nil
	}
	freq := make(map[float64]int)
	maxFreq := 0
	for _, v := range vals {
		freq[v]++
		if freq[v] > maxFreq {
			maxFreq = freq[v]
		}
	}
	var modes []float64
	for v, c := range freq {
		if c == maxFreq {
			modes = append(modes, v)
		}
	}
	sort.Float64s(modes)
	return modes
}

// Variance returns the population variance.
func Variance(vals []float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	m := Mean(vals)
	var ss float64
	for _, v := range vals {
		d := v - m
		ss += d * d
	}
	return ss / float64(len(vals))
}

// StdDev returns the population standard deviation.
func StdDev(vals []float64) float64 {
	return math.Sqrt(Variance(vals))
}

// ============================================================================
// Percentile & Range
// ============================================================================

// Percentile returns the p-th percentile (0–100) using linear interpolation.
func Percentile(vals []float64, p float64) float64 {
	n := len(vals)
	if n == 0 {
		return 0
	}
	sorted := make([]float64, n)
	copy(sorted, vals)
	sort.Float64s(sorted)

	if p <= 0 {
		return sorted[0]
	}
	if p >= 100 {
		return sorted[n-1]
	}

	rank := (p / 100) * float64(n-1)
	lo := int(math.Floor(rank))
	hi := lo + 1
	if hi >= n {
		return sorted[lo]
	}
	frac := rank - float64(lo)
	return sorted[lo] + frac*(sorted[hi]-sorted[lo])
}

// Min returns the minimum value.
func Min(vals []float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	m := vals[0]
	for _, v := range vals[1:] {
		if v < m {
			m = v
		}
	}
	return m
}

// Max returns the maximum value.
func Max(vals []float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	m := vals[0]
	for _, v := range vals[1:] {
		if v > m {
			m = v
		}
	}
	return m
}

// Range returns Max − Min.
func Range(vals []float64) float64 {
	return Max(vals) - Min(vals)
}

// ============================================================================
// Moving Average (thread-safe, streaming-aligned)
// ============================================================================

// MovingAverage computes a simple moving average over a stream of values.
type MovingAverage struct {
	mu     sync.Mutex
	window int
	values []float64
}

// NewMovingAverage creates a MovingAverage with the given window size.
func NewMovingAverage(window int) *MovingAverage {
	if window <= 0 {
		window = 10
	}
	return &MovingAverage{window: window, values: make([]float64, 0, window)}
}

// Add appends a value and returns the current average.
func (ma *MovingAverage) Add(v float64) float64 {
	ma.mu.Lock()
	defer ma.mu.Unlock()

	ma.values = append(ma.values, v)
	if len(ma.values) > ma.window {
		ma.values = ma.values[1:]
	}
	return ma.avg()
}

// Value returns the current moving average without adding a new value.
func (ma *MovingAverage) Value() float64 {
	ma.mu.Lock()
	defer ma.mu.Unlock()
	return ma.avg()
}

// Count returns the number of values currently in the window.
func (ma *MovingAverage) Count() int {
	ma.mu.Lock()
	defer ma.mu.Unlock()
	return len(ma.values)
}

// Reset clears the window.
func (ma *MovingAverage) Reset() {
	ma.mu.Lock()
	defer ma.mu.Unlock()
	ma.values = ma.values[:0]
}

func (ma *MovingAverage) avg() float64 {
	if len(ma.values) == 0 {
		return 0
	}
	var s float64
	for _, v := range ma.values {
		s += v
	}
	return s / float64(len(ma.values))
}

// ============================================================================
// EWA – Exponentially Weighted Average
// ============================================================================

// EWA computes an exponentially weighted moving average.
type EWA struct {
	mu    sync.Mutex
	alpha float64
	value float64
	set   bool
}

// NewEWA creates an EWA with smoothing factor alpha (0 < alpha <= 1).
func NewEWA(alpha float64) *EWA {
	if alpha <= 0 || alpha > 1 {
		alpha = 0.5
	}
	return &EWA{alpha: alpha}
}

// Add incorporates a new value and returns the current EWA.
func (e *EWA) Add(v float64) float64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.set {
		e.value = v
		e.set = true
	} else {
		e.value = e.alpha*v + (1-e.alpha)*e.value
	}
	return e.value
}

// Value returns the current EWA.
func (e *EWA) Value() float64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.value
}

// ============================================================================
// Utility Functions
// ============================================================================

// Clamp restricts v to the range [lo, hi].
func Clamp(v, lo, hi float64) float64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

// Lerp performs linear interpolation between a and b at ratio t (0–1).
func Lerp(a, b, t float64) float64 {
	return a + t*(b-a)
}

// RoundTo rounds v to n decimal places.
func RoundTo(v float64, n int) float64 {
	pow := math.Pow(10, float64(n))
	return math.Round(v*pow) / pow
}

// Normalize scales vals to the range [0, 1].
func Normalize(vals []float64) []float64 {
	if len(vals) == 0 {
		return nil
	}
	mn, mx := Min(vals), Max(vals)
	r := mx - mn
	if r == 0 {
		out := make([]float64, len(vals))
		for i := range out {
			out[i] = 0
		}
		return out
	}
	out := make([]float64, len(vals))
	for i, v := range vals {
		out[i] = (v - mn) / r
	}
	return out
}

// GCD returns the greatest common divisor of a and b.
func GCD(a, b int) int {
	if a < 0 {
		a = -a
	}
	if b < 0 {
		b = -b
	}
	for b != 0 {
		a, b = b, a%b
	}
	return a
}

// LCM returns the least common multiple of a and b.
func LCM(a, b int) int {
	if a == 0 || b == 0 {
		return 0
	}
	return abs(a*b) / GCD(a, b)
}

func abs(x int) int {
	if x < 0 {
		return -x
	}
	return x
}

// Factorial returns n! (returns 1 for n <= 0).
func Factorial(n int) int {
	if n <= 0 {
		return 1
	}
	result := 1
	for i := 2; i <= n; i++ {
		result *= i
	}
	return result
}

// IsPrime checks if n is a prime number.
func IsPrime(n int) bool {
	if n < 2 {
		return false
	}
	if n < 4 {
		return true
	}
	if n%2 == 0 || n%3 == 0 {
		return false
	}
	for i := 5; i*i <= n; i += 6 {
		if n%i == 0 || n%(i+2) == 0 {
			return false
		}
	}
	return true
}

// Fibonacci returns the first n Fibonacci numbers.
func Fibonacci(n int) []int {
	if n <= 0 {
		return nil
	}
	if n == 1 {
		return []int{0}
	}
	fibs := make([]int, n)
	fibs[0] = 0
	fibs[1] = 1
	for i := 2; i < n; i++ {
		fibs[i] = fibs[i-1] + fibs[i-2]
	}
	return fibs
}
