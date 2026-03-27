// pkg/mathutils/mathutils_test.go
package mathutils

import (
	"math"
	"reflect"
	"testing"
)

func approx(a, b, eps float64) bool { return math.Abs(a-b) < eps }

func TestSum(t *testing.T) {
	if got := Sum([]float64{1, 2, 3}); got != 6 {
		t.Errorf("Sum = %f", got)
	}
}

func TestMean(t *testing.T) {
	if got := Mean([]float64{2, 4, 6}); got != 4 {
		t.Errorf("Mean = %f", got)
	}
	if got := Mean(nil); got != 0 {
		t.Errorf("Mean(nil) = %f", got)
	}
}

func TestMedian(t *testing.T) {
	if got := Median([]float64{3, 1, 2}); got != 2 {
		t.Errorf("Median odd = %f", got)
	}
	if got := Median([]float64{1, 2, 3, 4}); got != 2.5 {
		t.Errorf("Median even = %f", got)
	}
}

func TestMode(t *testing.T) {
	got := Mode([]float64{1, 2, 2, 3})
	if len(got) != 1 || got[0] != 2 {
		t.Errorf("Mode = %v", got)
	}
}

func TestVarianceStdDev(t *testing.T) {
	vals := []float64{2, 4, 4, 4, 5, 5, 7, 9}
	if !approx(Variance(vals), 4, 0.01) {
		t.Errorf("Variance = %f", Variance(vals))
	}
	if !approx(StdDev(vals), 2, 0.01) {
		t.Errorf("StdDev = %f", StdDev(vals))
	}
}

func TestPercentile(t *testing.T) {
	vals := []float64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
	if !approx(Percentile(vals, 50), 5.5, 0.01) {
		t.Errorf("P50 = %f", Percentile(vals, 50))
	}
	if Percentile(vals, 0) != 1 {
		t.Errorf("P0 = %f", Percentile(vals, 0))
	}
}

func TestMinMaxRange(t *testing.T) {
	vals := []float64{3, 1, 5}
	if Min(vals) != 1 || Max(vals) != 5 || Range(vals) != 4 {
		t.Error("Min/Max/Range failed")
	}
}

func TestMovingAverage(t *testing.T) {
	ma := NewMovingAverage(3)
	ma.Add(1)
	ma.Add(2)
	avg := ma.Add(3)
	if avg != 2 {
		t.Errorf("MA = %f", avg)
	}
	avg = ma.Add(6) // window: [2,3,6]
	if !approx(avg, 3.666, 0.01) {
		t.Errorf("MA after slide = %f", avg)
	}
	if ma.Count() != 3 {
		t.Errorf("Count = %d", ma.Count())
	}
}

func TestEWA(t *testing.T) {
	e := NewEWA(0.5)
	v := e.Add(10)
	if v != 10 {
		t.Errorf("EWA first = %f", v)
	}
	v = e.Add(20)
	if v != 15 {
		t.Errorf("EWA second = %f", v)
	}
}

func TestClamp(t *testing.T) {
	if Clamp(5, 0, 10) != 5 || Clamp(-1, 0, 10) != 0 || Clamp(11, 0, 10) != 10 {
		t.Error("Clamp failed")
	}
}

func TestLerp(t *testing.T) {
	if Lerp(0, 10, 0.5) != 5 {
		t.Errorf("Lerp = %f", Lerp(0, 10, 0.5))
	}
}

func TestRoundTo(t *testing.T) {
	if RoundTo(3.14159, 2) != 3.14 {
		t.Errorf("RoundTo = %f", RoundTo(3.14159, 2))
	}
}

func TestNormalize(t *testing.T) {
	got := Normalize([]float64{1, 5, 3})
	want := []float64{0, 1, 0.5}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Normalize = %v", got)
	}
}

func TestGCD(t *testing.T) {
	if GCD(12, 8) != 4 {
		t.Errorf("GCD = %d", GCD(12, 8))
	}
}

func TestLCM(t *testing.T) {
	if LCM(4, 6) != 12 {
		t.Errorf("LCM = %d", LCM(4, 6))
	}
}

func TestFactorial(t *testing.T) {
	if Factorial(5) != 120 {
		t.Errorf("Factorial = %d", Factorial(5))
	}
}

func TestIsPrime(t *testing.T) {
	if !IsPrime(17) || IsPrime(4) || IsPrime(1) {
		t.Error("IsPrime failed")
	}
}

func TestFibonacci(t *testing.T) {
	got := Fibonacci(7)
	want := []int{0, 1, 1, 2, 3, 5, 8}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Fibonacci = %v", got)
	}
}
