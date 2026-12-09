package saga

import (
	"math"
	"testing"
	"time"
)

// A Backoff doubles its wait after each failure up to its hi, however far
// that is: no doubling overflows.
// Guards I10.
func TestBackoffDoublesUpToHi(t *testing.T) {
	for _, tc := range []struct {
		lo, hi time.Duration
		want   []time.Duration // after 1, 2, ... failures
	}{
		{time.Second, 4 * time.Second, []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 4 * time.Second}},
		{time.Second, 3 * time.Second, []time.Duration{time.Second, 2 * time.Second, 3 * time.Second, 3 * time.Second}},
		{time.Second, time.Second, []time.Duration{time.Second, time.Second}},
		{1, 3, []time.Duration{1, 2, 3, 3}}, // 2 is not past 3/2's floor, and doubles
	} {
		var s step
		Backoff(tc.lo, tc.hi)(&s)
		for i, want := range tc.want {
			if got := s.wait(i + 1); got != want {
				t.Errorf("Backoff(%v, %v) after %d failures: %v, want %v", tc.lo, tc.hi, i+1, got, want)
			}
		}
	}
	var s step
	Backoff(time.Second, math.MaxInt64)(&s)
	last := time.Duration(0)
	for n := 1; n <= 100; n++ {
		if d := s.wait(n); d < last {
			t.Fatalf("Backoff(1s, MaxInt64) after %d failures: %v, after %v", n, d, last)
		} else {
			last = d
		}
	}
	if last != math.MaxInt64 {
		t.Fatalf("Backoff(1s, MaxInt64) after 100 failures: %v", last)
	}
}
