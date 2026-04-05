package queue

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/onrylmz/pulse-notification-service/internal/domain"

	"github.com/redis/go-redis/v9"
)

const (
	consumerGroup = "workers"
	blockTimeout  = 2 * time.Second
)

// Message represents a consumed queue message.
type Message struct {
	StreamMsgID    string
	NotificationID string
	Attempts       int
	Channel        domain.Channel
	Priority       domain.Priority
}

// Consumer reads from Redis Streams with strict priority ordering.
type Consumer struct {
	rdb          *redis.Client
	consumerName string
}

// NewConsumer creates a new priority-aware consumer.
func NewConsumer(rdb *redis.Client, consumerName string) *Consumer {
	return &Consumer{rdb: rdb, consumerName: consumerName}
}

// EnsureGroups creates consumer groups for all channel+priority streams.
func (c *Consumer) EnsureGroups(ctx context.Context) error {
	for _, ch := range domain.AllChannels() {
		pris := []domain.Priority{domain.PriorityHigh, domain.PriorityNormal, domain.PriorityLow}
		for _, pri := range pris {
			stream := StreamName(ch, pri)
			err := c.rdb.XGroupCreateMkStream(ctx, stream, consumerGroup, "0").Err()
			if err != nil && !isGroupExistsErr(err) {
				return fmt.Errorf("creating consumer group for %s: %w", stream, err)
			}
		}
	}
	return nil
}

// ReadNext reads the next message from the highest priority stream for the
// given channel. It checks high, then normal, then low. If no messages are
// available, it blocks briefly on the high stream before returning.
func (c *Consumer) ReadNext(ctx context.Context, ch domain.Channel) (*Message, bool, error) {
	pris := []domain.Priority{domain.PriorityHigh, domain.PriorityNormal, domain.PriorityLow}

	// Non-blocking check across priorities.
	for _, pri := range pris {
		msg, ok, err := c.read(ctx, ch, pri, 0)
		if err != nil {
			return nil, false, err
		}
		if ok {
			return msg, true, nil
		}
	}

	// Block on high priority stream to avoid busy-looping.
	msg, ok, err := c.read(ctx, ch, domain.PriorityHigh, blockTimeout)
	if err != nil {
		return nil, false, err
	}
	return msg, ok, nil
}

// Ack acknowledges a message so it is not re-delivered.
func (c *Consumer) Ack(ctx context.Context, ch domain.Channel, pri domain.Priority, streamMsgID string) error {
	stream := StreamName(ch, pri)
	_, err := c.rdb.XAck(ctx, stream, consumerGroup, streamMsgID).Result()
	if err != nil {
		return fmt.Errorf("acknowledging message %s on %s: %w", streamMsgID, stream, err)
	}
	return nil
}

func (c *Consumer) read(ctx context.Context, ch domain.Channel, pri domain.Priority, block time.Duration) (*Message, bool, error) {
	stream := StreamName(ch, pri)
	res, err := c.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    consumerGroup,
		Consumer: c.consumerName,
		Streams:  []string{stream, ">"},
		Count:    1,
		Block:    block,
	}).Result()

	if err == redis.Nil {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("reading from %s: %w", stream, err)
	}

	if len(res) == 0 || len(res[0].Messages) == 0 {
		return nil, false, nil
	}

	raw := res[0].Messages[0]
	data, ok := raw.Values["data"].(string)
	if !ok {
		return nil, false, fmt.Errorf("unexpected message format on %s", stream)
	}

	var qm queueMessage
	if err := json.Unmarshal([]byte(data), &qm); err != nil {
		return nil, false, fmt.Errorf("unmarshalling queue message: %w", err)
	}

	return &Message{
		StreamMsgID:    raw.ID,
		NotificationID: qm.NotificationID,
		Attempts:       qm.Attempts,
		Channel:        ch,
		Priority:       pri,
	}, true, nil
}

func isGroupExistsErr(err error) bool {
	return err != nil && err.Error() == "BUSYGROUP Consumer Group name already exists"
}
