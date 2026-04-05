package api

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/onrylmz/pulse-notification-service/internal/domain"

	"github.com/go-chi/chi/v5"
)

type mockStore struct {
	createFn      func(ctx context.Context, n *domain.Notification) (bool, error)
	createBatchFn func(ctx context.Context, ns []*domain.Notification) error
	getFn         func(ctx context.Context, id string) (*domain.Notification, bool, error)
	getBatchFn    func(ctx context.Context, batchID string) ([]*domain.Notification, error)
	cancelFn      func(ctx context.Context, id string) (bool, error)
	listFn        func(ctx context.Context, f domain.ListFilter) ([]*domain.Notification, int, error)
}

func (m *mockStore) Create(ctx context.Context, n *domain.Notification) (bool, error) {
	return m.createFn(ctx, n)
}

func (m *mockStore) CreateBatch(ctx context.Context, ns []*domain.Notification) error {
	return m.createBatchFn(ctx, ns)
}

func (m *mockStore) Get(ctx context.Context, id string) (*domain.Notification, bool, error) {
	return m.getFn(ctx, id)
}

func (m *mockStore) GetByBatchID(ctx context.Context, batchID string) ([]*domain.Notification, error) {
	return m.getBatchFn(ctx, batchID)
}

func (m *mockStore) Cancel(ctx context.Context, id string) (bool, error) {
	return m.cancelFn(ctx, id)
}

func (m *mockStore) List(ctx context.Context, f domain.ListFilter) ([]*domain.Notification, int, error) {
	return m.listFn(ctx, f)
}

type mockPublisher struct {
	published []*domain.Notification
}

func (m *mockPublisher) Publish(_ context.Context, n *domain.Notification) error {
	m.published = append(m.published, n)
	return nil
}

func TestHandleCreateSingle(t *testing.T) {
	pub := &mockPublisher{}
	store := &mockStore{
		createFn: func(_ context.Context, n *domain.Notification) (bool, error) {
			return false, nil
		},
	}

	h := NewNotificationHandler(NotificationHandlerConfig{
		Store:      store,
		Publisher:  pub,
		MaxRetries: 3,
		Logger:     slog.Default(),
	})

	body := `{"recipient":"+905551234567","channel":"sms","content":"Hello","priority":"high"}`
	req := httptest.NewRequest(http.MethodPost, "/api/v1/notifications", bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	h.HandleCreate(w, req)

	if w.Code != http.StatusAccepted {
		t.Errorf("status code: got: %d, want: %d", w.Code, http.StatusAccepted)
	}
	if len(pub.published) != 1 {
		t.Fatalf("published count: got: %d, want: 1", len(pub.published))
	}
	if pub.published[0].Recipient != "+905551234567" {
		t.Errorf("recipient: got: %s, want: +905551234567", pub.published[0].Recipient)
	}
}

func TestHandleCreateBatch(t *testing.T) {
	pub := &mockPublisher{}
	store := &mockStore{
		createBatchFn: func(_ context.Context, ns []*domain.Notification) error {
			return nil
		},
	}

	h := NewNotificationHandler(NotificationHandlerConfig{
		Store:      store,
		Publisher:  pub,
		MaxRetries: 3,
		Logger:     slog.Default(),
	})

	body := `[
		{"recipient":"a@b.com","channel":"email","content":"Hi","priority":"normal"},
		{"recipient":"c@d.com","channel":"email","content":"Hey","priority":"low"}
	]`
	req := httptest.NewRequest(http.MethodPost, "/api/v1/notifications", bytes.NewBufferString(body))
	w := httptest.NewRecorder()

	h.HandleCreate(w, req)

	if w.Code != http.StatusAccepted {
		t.Errorf("status code: got: %d, want: %d", w.Code, http.StatusAccepted)
	}

	var resp map[string]any
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("decoding response: %v", err)
	}
	if resp["batch_id"] == nil || resp["batch_id"] == "" {
		t.Error("batch_id: got: empty, want: non-empty")
	}
	if count, ok := resp["count"].(float64); !ok || count != 2 {
		t.Errorf("count: got: %v, want: 2", resp["count"])
	}
	if len(pub.published) != 2 {
		t.Errorf("published count: got: %d, want: 2", len(pub.published))
	}
}

func TestHandleCreateValidationError(t *testing.T) {
	tests := []struct {
		desc string
		body string
		want int
	}{
		{desc: "empty body", body: "", want: http.StatusBadRequest},
		{desc: "invalid json", body: "{bad", want: http.StatusBadRequest},
		{desc: "missing recipient", body: `{"channel":"sms","content":"Hi","priority":"normal"}`, want: http.StatusBadRequest},
		{desc: "invalid channel", body: `{"recipient":"a","channel":"telegram","content":"Hi","priority":"normal"}`, want: http.StatusBadRequest},
		{desc: "missing content", body: `{"recipient":"a","channel":"sms","priority":"normal"}`, want: http.StatusBadRequest},
	}

	h := NewNotificationHandler(NotificationHandlerConfig{
		Store:      &mockStore{},
		Publisher:  &mockPublisher{},
		MaxRetries: 3,
		Logger:     slog.Default(),
	})

	for _, tc := range tests {
		t.Run(tc.desc, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/api/v1/notifications", bytes.NewBufferString(tc.body))
			w := httptest.NewRecorder()

			h.HandleCreate(w, req)

			if w.Code != tc.want {
				t.Errorf("%s: status code: got: %d, want: %d", tc.desc, w.Code, tc.want)
			}
		})
	}
}

func TestHandleGet(t *testing.T) {
	store := &mockStore{
		getFn: func(_ context.Context, id string) (*domain.Notification, bool, error) {
			if id == "found" {
				return &domain.Notification{
					ID:        "found",
					Recipient: "user@example.com",
					Channel:   domain.ChannelEmail,
					Content:   "Test",
					Priority:  domain.PriorityNormal,
					Status:    domain.StatusSent,
				}, true, nil
			}
			return nil, false, nil
		},
	}

	h := NewNotificationHandler(NotificationHandlerConfig{
		Store:  store,
		Logger: slog.Default(),
	})

	tests := []struct {
		desc     string
		id       string
		wantCode int
	}{
		{desc: "found", id: "found", wantCode: http.StatusOK},
		{desc: "not found", id: "missing", wantCode: http.StatusNotFound},
	}

	for _, tc := range tests {
		t.Run(tc.desc, func(t *testing.T) {
			r := chi.NewRouter()
			r.Get("/api/v1/notifications/{id}", h.HandleGet)

			req := httptest.NewRequest(http.MethodGet, "/api/v1/notifications/"+tc.id, nil)
			w := httptest.NewRecorder()
			r.ServeHTTP(w, req)

			if w.Code != tc.wantCode {
				t.Errorf("%s: status code: got: %d, want: %d", tc.desc, w.Code, tc.wantCode)
			}
		})
	}
}

func TestHandleCancel(t *testing.T) {
	store := &mockStore{
		cancelFn: func(_ context.Context, id string) (bool, error) {
			return id == "pending-1", nil
		},
	}

	h := NewNotificationHandler(NotificationHandlerConfig{
		Store:  store,
		Logger: slog.Default(),
	})

	tests := []struct {
		desc     string
		id       string
		wantCode int
	}{
		{desc: "cancel pending", id: "pending-1", wantCode: http.StatusOK},
		{desc: "cannot cancel non-pending", id: "sent-1", wantCode: http.StatusConflict},
	}

	for _, tc := range tests {
		t.Run(tc.desc, func(t *testing.T) {
			r := chi.NewRouter()
			r.Delete("/api/v1/notifications/{id}", h.HandleCancel)

			req := httptest.NewRequest(http.MethodDelete, "/api/v1/notifications/"+tc.id, nil)
			w := httptest.NewRecorder()
			r.ServeHTTP(w, req)

			if w.Code != tc.wantCode {
				t.Errorf("%s: status code: got: %d, want: %d", tc.desc, w.Code, tc.wantCode)
			}
		})
	}
}
