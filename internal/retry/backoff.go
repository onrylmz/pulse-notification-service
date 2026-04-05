// Package retry provides exponential backoff logic for failed notifications.
package retry

import (
	"math/rand/v2"
	"time"
)

const (
	baseDelay = 1 * time.Second
	maxDelay  = 5 * time.Minute
)

// NextDelay returns the delay before the next retry using exponential backoff
// with jitter. The delay is capped at 5 minutes.
func NextDelay(attempt int) time.Duration {
	d := baseDelay * time.Duration(1<<uint(attempt))
	if d > maxDelay {
		d = maxDelay
	}
	// Add up to 25% jitter.
	jitter := time.Duration(rand.Int64N(int64(d) / 4))
	return d + jitter
}

// ShouldRetry returns true if the notification has remaining retry attempts.
func ShouldRetry(attempts, maxRetries int) bool {
	return attempts < maxRetries
}
