// Package queue provides Redis Streams based message publishing and consuming.
package queue

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/onrylmz/pulse-notification-service/internal/domain"

	"github.com/redis/go-redis/v9"
)

// Publisher enqueues notifications onto Redis Streams by channel and priority.
type Publisher struct {
	rdb *redis.Client
}

// NewPublisher creates a new Redis Streams publisher.
func NewPublisher(rdb *redis.Client) *Publisher {
	return &Publisher{rdb: rdb}
}

// Publish adds a notification ID to the appropriate priority stream.
func (p *Publisher) Publish(ctx context.Context, n *domain.Notification) error {
	data, err := json.Marshal(queueMessage{
		NotificationID: n.ID,
		Attempts:       n.Attempts,
	})
	if err != nil {
		return fmt.Errorf("marshalling queue message: %w", err)
	}

	stream := StreamName(n.Channel, n.Priority)
	_, err = p.rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: stream,
		Values: map[string]any{"data": string(data)},
	}).Result()
	if err != nil {
		return fmt.Errorf("publishing to stream %s: %w", stream, err)
	}
	return nil
}

type queueMessage struct {
	NotificationID string `json:"notification_id"`
	Attempts       int    `json:"attempts"`
}

// StreamName returns the Redis Stream key for a given channel and priority.
func StreamName(ch domain.Channel, pri domain.Priority) string {
	return fmt.Sprintf("notifications:%s:%s", ch, pri)
}

// DeadLetterStream returns the dead letter stream key for a channel.
func DeadLetterStream(ch domain.Channel) string {
	return fmt.Sprintf("deadletter:%s", ch)
}
