package retry

import (
	"testing"
	"time"
)

func TestNextDelay(t *testing.T) {
	tests := []struct {
		desc    string
		attempt int
		wantMin time.Duration
		wantMax time.Duration
	}{
		{
			desc:    "first attempt",
			attempt: 0,
			wantMin: 1 * time.Second,
			wantMax: 1*time.Second + 1*time.Second/4,
		},
		{
			desc:    "second attempt",
			attempt: 1,
			wantMin: 2 * time.Second,
			wantMax: 2*time.Second + 2*time.Second/4,
		},
		{
			desc:    "third attempt",
			attempt: 2,
			wantMin: 4 * time.Second,
			wantMax: 4*time.Second + 4*time.Second/4,
		},
		{
			desc:    "high attempt caps at max",
			attempt: 20,
			wantMin: 5 * time.Minute,
			wantMax: 5*time.Minute + 5*time.Minute/4,
		},
	}

	for _, tc := range tests {
		t.Run(tc.desc, func(t *testing.T) {
			got := NextDelay(tc.attempt)
			if got < tc.wantMin || got > tc.wantMax {
				t.Errorf("%s: got: %v, want: between %v and %v", tc.desc, got, tc.wantMin, tc.wantMax)
			}
		})
	}
}

func TestShouldRetry(t *testing.T) {
	tests := []struct {
		desc       string
		attempts   int
		maxRetries int
		want       bool
	}{
		{desc: "first attempt with retries", attempts: 0, maxRetries: 3, want: true},
		{desc: "mid retry", attempts: 2, maxRetries: 3, want: true},
		{desc: "exhausted", attempts: 3, maxRetries: 3, want: false},
		{desc: "over max", attempts: 5, maxRetries: 3, want: false},
		{desc: "no retries configured", attempts: 0, maxRetries: 0, want: false},
	}

	for _, tc := range tests {
		t.Run(tc.desc, func(t *testing.T) {
			got := ShouldRetry(tc.attempts, tc.maxRetries)
			if got != tc.want {
				t.Errorf("%s: got: %v, want: %v", tc.desc, got, tc.want)
			}
		})
	}
}
