package worker

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/onrylmz/pulse-notification-service/internal/domain"
	"github.com/onrylmz/pulse-notification-service/internal/metrics"
	"github.com/onrylmz/pulse-notification-service/internal/queue"

	"github.com/google/go-cmp/cmp"
)

// --- mocks ---

type mockStore struct {
	mu       sync.Mutex
	records  map[string]*domain.Notification
	statuses []statusUpdate
}

type statusUpdate struct {
	ID     string
	Status domain.Status
	Fields map[string]any
}

func newMockStore() *mockStore {
	return &mockStore{records: make(map[string]*domain.Notification)}
}

func (m *mockStore) Get(_ context.Context, id string) (*domain.Notification, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	n, ok := m.records[id]
	if !ok {
		return nil, false, nil
	}
	cp := *n
	return &cp, true, nil
}

func (m *mockStore) UpdateStatus(_ context.Context, id string, status domain.Status, fields map[string]any) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.statuses = append(m.statuses, statusUpdate{ID: id, Status: status, Fields: fields})
	if n, ok := m.records[id]; ok {
		n.Status = status
	}
	return nil
}

func (m *mockStore) getStatuses() []statusUpdate {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := make([]statusUpdate, len(m.statuses))
	copy(cp, m.statuses)
	return cp
}

type mockProvider struct {
	mu     sync.Mutex
	calls  int
	sendFn func(ctx context.Context, n *domain.Notification) (domain.DeliveryResult, error)
}

func (m *mockProvider) Send(ctx context.Context, n *domain.Notification) (domain.DeliveryResult, error) {
	m.mu.Lock()
	m.calls++
	m.mu.Unlock()
	return m.sendFn(ctx, n)
}

func (m *mockProvider) callCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls
}

type mockReader struct {
	mu       sync.Mutex
	ackCalls int
}

func (m *mockReader) ReadNext(_ context.Context, _ domain.Channel) (*queue.Message, bool, error) {
	return nil, false, nil
}

func (m *mockReader) Ack(_ context.Context, _ domain.Channel, _ domain.Priority, _ string) error {
	m.mu.Lock()
	m.ackCalls++
	m.mu.Unlock()
	return nil
}

func (m *mockReader) ackCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.ackCalls
}

type mockWriter struct {
	mu    sync.Mutex
	calls int
}

func (m *mockWriter) Publish(_ context.Context, _ *domain.Notification) error {
	m.mu.Lock()
	m.calls++
	m.mu.Unlock()
	return nil
}

func (m *mockWriter) publishCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls
}

type mockLimiter struct{}

func (m *mockLimiter) Allow(_ context.Context, _ domain.Channel) (bool, error) {
	return true, nil
}

type mockDeadLetter struct {
	mu    sync.Mutex
	calls int
}

func (m *mockDeadLetter) Write(_ context.Context, _ *domain.Notification) error {
	m.mu.Lock()
	m.calls++
	m.mu.Unlock()
	return nil
}

func (m *mockDeadLetter) writeCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls
}

// --- tests ---

func TestProcess(t *testing.T) {
	tests := []struct {
		desc             string
		notification     *domain.Notification
		sendResult       domain.DeliveryResult
		wantStatuses     []domain.Status
		wantSendCalls    int
		wantAckCalls     int
		wantDLCalls      int
		wantPublishCalls int
		wantMetricSent   int64
		wantMetricFail   int64
	}{
		{
			desc: "successful delivery",
			notification: &domain.Notification{
				ID:         "n-1",
				Channel:    domain.ChannelSMS,
				Priority:   domain.PriorityHigh,
				Status:     domain.StatusQueued,
				MaxRetries: 3,
			},
			sendResult:     domain.DeliveryResult{Success: true, ProviderMessageID: "msg-1"},
			wantStatuses:   []domain.Status{domain.StatusSending, domain.StatusSent},
			wantSendCalls:  1,
			wantAckCalls:   1,
			wantMetricSent: 1,
		},
		{
			desc:         "notification not found",
			notification: nil,
			wantAckCalls: 1,
		},
		{
			desc: "cancelled notification skipped",
			notification: &domain.Notification{
				ID:       "n-3",
				Channel:  domain.ChannelSMS,
				Priority: domain.PriorityLow,
				Status:   domain.StatusCancelled,
			},
			wantAckCalls: 1,
		},
		{
			desc: "failure with retries remaining re-queues",
			notification: &domain.Notification{
				ID:         "n-4",
				Channel:    domain.ChannelEmail,
				Priority:   domain.PriorityNormal,
				Status:     domain.StatusQueued,
				Attempts:   0,
				MaxRetries: 3,
			},
			sendResult:       domain.DeliveryResult{Success: false, Error: "timeout"},
			wantStatuses:     []domain.Status{domain.StatusSending, domain.StatusQueued},
			wantSendCalls:    1,
			wantAckCalls:     1,
			wantPublishCalls: 1,
		},
		{
			desc: "failure with retries exhausted marks failed",
			notification: &domain.Notification{
				ID:         "n-5",
				Channel:    domain.ChannelEmail,
				Priority:   domain.PriorityNormal,
				Status:     domain.StatusQueued,
				Attempts:   2,
				MaxRetries: 3,
			},
			sendResult:     domain.DeliveryResult{Success: false, Error: "timeout"},
			wantStatuses:   []domain.Status{domain.StatusSending, domain.StatusFailed},
			wantSendCalls:  1,
			wantAckCalls:   1,
			wantDLCalls:    1,
			wantMetricFail: 1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.desc, func(t *testing.T) {
			store := newMockStore()
			reader := &mockReader{}
			writer := &mockWriter{}
			dl := &mockDeadLetter{}
			mc := metrics.New()

			prov := &mockProvider{
				sendFn: func(_ context.Context, _ *domain.Notification) (domain.DeliveryResult, error) {
					return tc.sendResult, nil
				},
			}

			d := &Dispatcher{
				store:      store,
				reader:     reader,
				writer:     writer,
				provider:   prov,
				limiter:    &mockLimiter{},
				deadLetter: dl,
				metrics:    mc,
				logger:     slog.Default(),
				stop:       make(chan struct{}),
				stopped:    make(chan struct{}),
			}

			nID := "n-missing"
			if tc.notification != nil {
				store.records[tc.notification.ID] = tc.notification
				nID = tc.notification.ID
			}

			msg := &queue.Message{
				StreamMsgID:    "1-0",
				NotificationID: nID,
				Channel:        domain.ChannelSMS,
				Priority:       domain.PriorityHigh,
			}

			d.process(context.Background(), slog.Default(), msg)

			// For retry cases, close stop so the async goroutine finishes.
			close(d.stop)
			time.Sleep(50 * time.Millisecond)

			// Check status transitions.
			var gotStatuses []domain.Status
			for _, s := range store.getStatuses() {
				gotStatuses = append(gotStatuses, s.Status)
			}
			if diff := cmp.Diff(tc.wantStatuses, gotStatuses); diff != "" {
				t.Errorf("%s: status transitions mismatch (-want, +got): %s", tc.desc, diff)
			}

			// Check provider calls.
			if prov.callCount() != tc.wantSendCalls {
				t.Errorf("%s: send calls: got: %d, want: %d", tc.desc, prov.callCount(), tc.wantSendCalls)
			}

			// Check ack calls.
			if reader.ackCount() != tc.wantAckCalls {
				t.Errorf("%s: ack calls: got: %d, want: %d", tc.desc, reader.ackCount(), tc.wantAckCalls)
			}

			// Check publish calls (retry re-queue).
			if writer.publishCount() != tc.wantPublishCalls {
				t.Errorf("%s: publish calls: got: %d, want: %d", tc.desc, writer.publishCount(), tc.wantPublishCalls)
			}

			// Check dead letter calls.
			if dl.writeCount() != tc.wantDLCalls {
				t.Errorf("%s: dead letter calls: got: %d, want: %d", tc.desc, dl.writeCount(), tc.wantDLCalls)
			}

			// Check metrics.
			snap := mc.Snapshot()
			ch := snap.Channels[domain.ChannelSMS]
			if ch.Sent != tc.wantMetricSent {
				t.Errorf("%s: metric sent: got: %d, want: %d", tc.desc, ch.Sent, tc.wantMetricSent)
			}
			if ch.Failed != tc.wantMetricFail {
				t.Errorf("%s: metric failed: got: %d, want: %d", tc.desc, ch.Failed, tc.wantMetricFail)
			}
		})
	}
}

func TestProcessSuccessRecordsProviderMessageID(t *testing.T) {
	store := newMockStore()
	store.records["n-1"] = &domain.Notification{
		ID: "n-1", Channel: domain.ChannelSMS, Priority: domain.PriorityHigh,
		Status: domain.StatusQueued, MaxRetries: 3,
	}

	prov := &mockProvider{
		sendFn: func(_ context.Context, _ *domain.Notification) (domain.DeliveryResult, error) {
			return domain.DeliveryResult{Success: true, ProviderMessageID: "ext-123"}, nil
		},
	}

	d := &Dispatcher{
		store: store, reader: &mockReader{}, writer: &mockWriter{},
		provider: prov, limiter: &mockLimiter{}, deadLetter: &mockDeadLetter{},
		metrics: metrics.New(), logger: slog.Default(),
		stop: make(chan struct{}), stopped: make(chan struct{}),
	}

	msg := &queue.Message{StreamMsgID: "1-0", NotificationID: "n-1", Channel: domain.ChannelSMS, Priority: domain.PriorityHigh}
	d.process(context.Background(), slog.Default(), msg)

	statuses := store.getStatuses()
	if len(statuses) < 2 {
		t.Fatalf("status updates: got: %d, want: >= 2", len(statuses))
	}
	wantFields := map[string]any{
		"provider_message_id": "ext-123",
		"attempts":            1,
	}
	if diff := cmp.Diff(wantFields, statuses[1].Fields); diff != "" {
		t.Errorf("sent fields mismatch (-want, +got): %s", diff)
	}
}

func TestDispatcherStopSignal(t *testing.T) {
	d := &Dispatcher{
		stop:    make(chan struct{}),
		stopped: make(chan struct{}),
	}

	go func() {
		close(d.stopped)
	}()

	done := make(chan struct{})
	go func() {
		d.Stop()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(1 * time.Second):
		t.Error("Stop did not return within timeout")
	}
}

func TestWaitForRateLimitRespectsStop(t *testing.T) {
	d := &Dispatcher{
		limiter: &denyLimiter{},
		stop:    make(chan struct{}),
	}

	close(d.stop)

	err := d.waitForRateLimit(context.Background(), domain.ChannelSMS)
	if err == nil {
		t.Error("expected error from waitForRateLimit when stopped")
	}
}

// denyLimiter always denies, forcing the worker to wait and respect stop.
type denyLimiter struct{}

func (d *denyLimiter) Allow(_ context.Context, _ domain.Channel) (bool, error) {
	return false, nil
}
