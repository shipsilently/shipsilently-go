package shipsilently

import (
	"testing"
	"time"
)

func TestNextBackoff_fullJitterBounds(t *testing.T) {
	base := 1 * time.Second
	max := 60 * time.Second

	// intn returning n-1 (the maximum) pins delay to the ceiling.
	maxRand := func(n int64) int64 { return n - 1 }
	// intn returning 0 pins delay to the floor.
	minRand := func(n int64) int64 { return 0 }

	cases := []struct {
		attempt int
		ceiling time.Duration
	}{
		{0, 1 * time.Second},
		{1, 2 * time.Second},
		{2, 4 * time.Second},
		{5, 32 * time.Second},
		{6, 60 * time.Second},  // 64s exceeds max → capped
		{20, 60 * time.Second}, // deep into the ladder stays capped
		{63, 60 * time.Second}, // shift clamp: no overflow into negatives
	}
	for _, tc := range cases {
		if got := nextBackoff(tc.attempt, base, max, maxRand); got != tc.ceiling {
			t.Errorf("attempt %d: expected ceiling %v, got %v", tc.attempt, tc.ceiling, got)
		}
		if got := nextBackoff(tc.attempt, base, max, minRand); got != 0 {
			t.Errorf("attempt %d: expected floor 0, got %v", tc.attempt, got)
		}
	}
}

func TestNextBackoff_passesCeilingToRandomSource(t *testing.T) {
	var seen int64
	spy := func(n int64) int64 {
		seen = n
		return 0
	}
	nextBackoff(2, time.Second, time.Minute, spy)
	if want := int64(4*time.Second) + 1; seen != want {
		t.Errorf("expected random range %d, got %d", want, seen)
	}
}

func TestNextBackoff_largeBaseNeverOverflows(t *testing.T) {
	// A large configured base must never wrap int64 into a near-zero (or
	// negative) ceiling — the delay is always in [0, max].
	base := 60 * time.Second
	max := 60 * time.Second
	maxRand := func(n int64) int64 { return n - 1 }
	for attempt := 0; attempt < 200; attempt++ {
		d := nextBackoff(attempt, base, max, maxRand)
		if d < 0 || d > max {
			t.Fatalf("attempt %d: delay %v out of [0, %v]", attempt, d, max)
		}
	}
}

func TestResetAttempt(t *testing.T) {
	healthy := 30 * time.Second
	if got := resetAttempt(5, 31*time.Second, healthy); got != 0 {
		t.Errorf("healthy connection must reset the ladder, got %d", got)
	}
	if got := resetAttempt(5, 30*time.Second, healthy); got != 0 {
		t.Errorf("exactly-healthy connection must reset the ladder, got %d", got)
	}
	if got := resetAttempt(5, 100*time.Millisecond, healthy); got != 5 {
		t.Errorf("accept-then-drop connection must NOT reset the ladder, got %d", got)
	}
}
