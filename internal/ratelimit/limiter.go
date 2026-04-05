// Package ratelimit provides a Redis-based sliding window rate limiter.
package ratelimit

import (
	"context"
	"fmt"
	"time"

	"github.com/onrylmz/pulse-notification-service/internal/domain"

	"github.com/redis/go-redis/v9"
)

// slidingWindowScript is a Lua script that implements a sliding window counter.
// It adds the current timestamp, removes expired entries, and returns the count.
var slidingWindowScript = redis.NewScript(`
local key = KEYS[1]
local now = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])

redis.call('ZREMRANGEBYSCORE', key, 0, now - window)
local count = redis.call('ZCARD', key)
if count < limit then
    redis.call('ZADD', key, now, now .. '-' .. math.random(1000000))
    redis.call('EXPIRE', key, math.ceil(window / 1000000000))
    return 1
end
return 0
`)

// Limiter enforces per-channel rate limits using a Redis sorted set.
type Limiter struct {
	rdb        *redis.Client
	ratePerSec int
}

// NewLimiter creates a new rate limiter with the given per-channel rate.
func NewLimiter(rdb *redis.Client, ratePerSec int) *Limiter {
	return &Limiter{rdb: rdb, ratePerSec: ratePerSec}
}

// Allow returns true if a message on the given channel is within the rate limit.
func (l *Limiter) Allow(ctx context.Context, ch domain.Channel) (bool, error) {
	key := fmt.Sprintf("ratelimit:%s", ch)
	now := time.Now().UnixNano()
	window := int64(time.Second)

	res, err := slidingWindowScript.Run(ctx, l.rdb, []string{key}, now, window, l.ratePerSec).Int()
	if err != nil {
		return false, fmt.Errorf("running rate limit script: %w", err)
	}
	return res == 1, nil
}
