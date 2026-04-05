// Package worker consumes queued notifications and orchestrates delivery.
package worker

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/onrylmz/pulse-notification-service/internal/domain"
	"github.com/onrylmz/pulse-notification-service/internal/metrics"
	"github.com/onrylmz/pulse-notification-service/internal/queue"
	"github.com/onrylmz/pulse-notification-service/internal/retry"
)

// Store provides notification persistence for workers.
type Store interface {
	Get(ctx context.Context, id string) (*domain.Notification, bool, error)
	UpdateStatus(ctx context.Context, id string, status domain.Status, fields map[string]any) error
}

// Provider delivers a notification to the external service.
type Provider interface {
	Send(ctx context.Context, n *domain.Notification) (domain.DeliveryResult, error)
}

// Limiter checks rate limit tokens.
type Limiter interface {
	Allow(ctx context.Context, ch domain.Channel) (bool, error)
}

// QueueReader reads and acknowledges messages from the queue.
type QueueReader interface {
	ReadNext(ctx context.Context, ch domain.Channel) (*queue.Message, bool, error)
	Ack(ctx context.Context, ch domain.Channel, pri domain.Priority, msgID string) error
}

// QueueWriter publishes notifications to the queue.
type QueueWriter interface {
	Publish(ctx context.Context, n *domain.Notification) error
}

// DeadLetterWriter sends failed notifications to the dead letter stream.
type DeadLetterWriter interface {
	Write(ctx context.Context, n *domain.Notification) error
}

// Dispatcher runs worker loops that consume, rate-limit, deliver, and update.
type Dispatcher struct {
	store      Store
	reader     QueueReader
	writer     QueueWriter
	provider   Provider
	limiter    Limiter
	deadLetter DeadLetterWriter
	metrics    *metrics.Collector
	channels   []domain.Channel
	logger     *slog.Logger
	stop       chan struct{}
	stopped    chan struct{}
	wg         sync.WaitGroup
}

// Config holds dispatcher configuration.
type Config struct {
	Store      Store
	Reader     QueueReader
	Writer     QueueWriter
	Provider   Provider
	Limiter    Limiter
	DeadLetter DeadLetterWriter
	Metrics    *metrics.Collector
	Channels   []domain.Channel
	Logger     *slog.Logger
}

// NewDispatcher creates a new worker dispatcher.
func NewDispatcher(cfg Config) *Dispatcher {
	return &Dispatcher{
		store:      cfg.Store,
		reader:     cfg.Reader,
		writer:     cfg.Writer,
		provider:   cfg.Provider,
		limiter:    cfg.Limiter,
		deadLetter: cfg.DeadLetter,
		metrics:    cfg.Metrics,
		channels:   cfg.Channels,
		logger:     cfg.Logger,
		stop:       make(chan struct{}),
		stopped:    make(chan struct{}),
	}
}

// Start launches worker goroutines for each channel.
func (d *Dispatcher) Start(ctx context.Context, workersPerChannel int) {
	for _, ch := range d.channels {
		for i := range workersPerChannel {
			d.wg.Add(1)
			go d.run(ctx, ch, i)
		}
	}
	go func() {
		d.wg.Wait()
		close(d.stopped)
	}()
}

// Stop signals all workers to shut down and waits for completion.
func (d *Dispatcher) Stop() {
	close(d.stop)
	<-d.stopped
}

func (d *Dispatcher) run(ctx context.Context, ch domain.Channel, workerID int) {
	defer d.wg.Done()
	lg := d.logger.With("channel", ch, "worker", workerID)

	for {
		select {
		case <-d.stop:
			lg.Info("worker stopping")
			return
		default:
		}

		msg, ok, err := d.reader.ReadNext(ctx, ch)
		if err != nil {
			lg.Error("reading from queue", "error", err)
			d.sleepOrStop(100 * time.Millisecond)
			continue
		}
		if !ok {
			continue
		}

		d.process(ctx, lg, msg)
	}
}

func (d *Dispatcher) process(ctx context.Context, lg *slog.Logger, msg *queue.Message) {
	lg = lg.With("notification_id", msg.NotificationID)
	start := time.Now()

	n, ok, err := d.store.Get(ctx, msg.NotificationID)
	if err != nil {
		lg.Error("fetching notification", "error", err)
		return
	}
	if !ok {
		lg.Warn("notification not found, acking message")
		d.ack(ctx, lg, msg)
		return
	}

	if n.Status == domain.StatusCancelled {
		lg.Info("notification cancelled, skipping")
		d.ack(ctx, lg, msg)
		return
	}

	// Rate limit.
	if err := d.waitForRateLimit(ctx, msg.Channel); err != nil {
		lg.Error("rate limit error", "error", err)
		return
	}

	// Mark as sending.
	if err := d.store.UpdateStatus(ctx, n.ID, domain.StatusSending, nil); err != nil {
		lg.Error("updating status to sending", "error", err)
		return
	}

	// Deliver.
	result, err := d.provider.Send(ctx, n)
	latency := time.Since(start)

	if err != nil || !result.Success {
		d.handleFailure(ctx, lg, msg, n, result.Error)
		return
	}

	// Success.
	fields := map[string]any{
		"provider_message_id": result.ProviderMessageID,
		"attempts":            n.Attempts + 1,
	}
	if err := d.store.UpdateStatus(ctx, n.ID, domain.StatusSent, fields); err != nil {
		lg.Error("updating status to sent", "error", err)
		return
	}

	d.metrics.RecordSent(msg.Channel)
	d.metrics.RecordLatency(msg.Channel, latency)
	d.ack(ctx, lg, msg)
	lg.Info("notification sent", "provider_message_id", result.ProviderMessageID)
}

func (d *Dispatcher) handleFailure(ctx context.Context, lg *slog.Logger, msg *queue.Message, n *domain.Notification, errMsg string) {
	attempts := n.Attempts + 1
	lg.Warn("delivery failed", "attempt", attempts, "error", errMsg)

	fields := map[string]any{
		"attempts":   attempts,
		"last_error": errMsg,
	}

	if retry.ShouldRetry(attempts, n.MaxRetries) {
		// Re-queue after backoff.
		if err := d.store.UpdateStatus(ctx, n.ID, domain.StatusQueued, fields); err != nil {
			lg.Error("updating status for retry", "error", err)
			return
		}

		delay := retry.NextDelay(attempts)
		lg.Info("scheduling retry", "delay", delay, "attempt", attempts)

		go func() {
			d.sleepOrStop(delay)
			retryN := &domain.Notification{
				ID:       n.ID,
				Channel:  n.Channel,
				Priority: n.Priority,
				Attempts: attempts,
			}
			if err := d.writer.Publish(ctx, retryN); err != nil {
				lg.Error("re-publishing for retry", "error", err)
			}
		}()
	} else {
		// Exhausted retries — dead letter.
		if err := d.store.UpdateStatus(ctx, n.ID, domain.StatusFailed, fields); err != nil {
			lg.Error("updating status to failed", "error", err)
			return
		}
		if err := d.deadLetter.Write(ctx, n); err != nil {
			lg.Error("writing to dead letter", "error", err)
		}
		lg.Warn("notification moved to dead letter")
		d.metrics.RecordFailed(msg.Channel)
	}

	d.ack(ctx, lg, msg)
}

func (d *Dispatcher) waitForRateLimit(ctx context.Context, ch domain.Channel) error {
	for {
		select {
		case <-d.stop:
			return fmt.Errorf("worker stopped")
		default:
		}

		ok, err := d.limiter.Allow(ctx, ch)
		if err != nil {
			return err
		}
		if ok {
			return nil
		}
		d.sleepOrStop(10 * time.Millisecond)
	}
}

func (d *Dispatcher) ack(ctx context.Context, lg *slog.Logger, msg *queue.Message) {
	if err := d.reader.Ack(ctx, msg.Channel, msg.Priority, msg.StreamMsgID); err != nil {
		lg.Error("acknowledging message", "error", err)
	}
}

func (d *Dispatcher) sleepOrStop(dur time.Duration) {
	t := time.NewTimer(dur)
	defer t.Stop()
	select {
	case <-t.C:
	case <-d.stop:
	}
}
