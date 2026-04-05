package worker

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/onrylmz/pulse-notification-service/internal/domain"
	"github.com/onrylmz/pulse-notification-service/internal/queue"

	"github.com/redis/go-redis/v9"
)

// RedisDeadLetter writes failed notifications to Redis dead letter streams.
type RedisDeadLetter struct {
	rdb *redis.Client
}

// NewRedisDeadLetter creates a new dead letter writer backed by Redis.
func NewRedisDeadLetter(rdb *redis.Client) *RedisDeadLetter {
	return &RedisDeadLetter{rdb: rdb}
}

// Write sends a notification to the dead letter stream for its channel.
func (r *RedisDeadLetter) Write(ctx context.Context, n *domain.Notification) error {
	data, err := json.Marshal(map[string]string{
		"notification_id": n.ID,
		"channel":         string(n.Channel),
	})
	if err != nil {
		return fmt.Errorf("marshalling dead letter: %w", err)
	}

	stream := queue.DeadLetterStream(n.Channel)
	_, err = r.rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: stream,
		Values: map[string]any{"data": string(data)},
	}).Result()
	if err != nil {
		return fmt.Errorf("publishing to dead letter %s: %w", stream, err)
	}
	return nil
}
