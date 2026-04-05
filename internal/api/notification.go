package api

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/onrylmz/pulse-notification-service/internal/domain"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
)

// NotificationStore provides notification persistence for the API layer.
type NotificationStore interface {
	Create(ctx context.Context, n *domain.Notification) (bool, error)
	CreateBatch(ctx context.Context, ns []*domain.Notification) error
	Get(ctx context.Context, id string) (*domain.Notification, bool, error)
	GetByBatchID(ctx context.Context, batchID string) ([]*domain.Notification, error)
	Cancel(ctx context.Context, id string) (bool, error)
	List(ctx context.Context, f domain.ListFilter) ([]*domain.Notification, int, error)
}

// EventPublisher publishes notifications to the processing queue.
type EventPublisher interface {
	Publish(ctx context.Context, n *domain.Notification) error
}

// NotificationHandler serves notification API endpoints.
type NotificationHandler struct {
	store      NotificationStore
	publisher  EventPublisher
	maxRetries int
	logger     *slog.Logger
}

// NotificationHandlerConfig holds dependencies for the notification handler.
type NotificationHandlerConfig struct {
	Store      NotificationStore
	Publisher  EventPublisher
	MaxRetries int
	Logger     *slog.Logger
}

// NewNotificationHandler creates a new notification handler.
func NewNotificationHandler(cfg NotificationHandlerConfig) *NotificationHandler {
	return &NotificationHandler{
		store:      cfg.Store,
		publisher:  cfg.Publisher,
		maxRetries: cfg.MaxRetries,
		logger:     cfg.Logger,
	}
}

// HandleCreate handles POST /api/v1/notifications.
// It accepts either a single JSON object or an array for batch creation.
//
//	@Summary		Create notification(s)
//	@Description	Create a single notification or a batch (up to 1000)
//	@Tags			notifications
//	@Accept			json
//	@Produce		json
//	@Param			body	body	domain.CreateRequest	true	"Notification request (or array of)"
//	@Success		202
//	@Failure		400	{object}	map[string]string
//	@Router			/api/v1/notifications [post]
func (h *NotificationHandler) HandleCreate(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		writeError(w, http.StatusBadRequest, "failed to read request body")
		return
	}

	// Detect batch vs single by checking if the body starts with '['.
	body = bytes.TrimLeft(body, " \t\n\r")
	if len(body) == 0 {
		writeError(w, http.StatusBadRequest, "empty request body")
		return
	}

	if body[0] == '[' {
		h.handleBatch(r.Context(), w, body)
		return
	}
	h.handleSingle(r.Context(), w, body)
}

func (h *NotificationHandler) handleSingle(ctx context.Context, w http.ResponseWriter, body []byte) {
	var req domain.CreateRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json: "+err.Error())
		return
	}
	if err := req.Validate(); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	n := h.toNotification(req, "")
	dup, err := h.store.Create(ctx, n)
	if err != nil {
		h.logger.Error("creating notification", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to create notification")
		return
	}

	if !dup {
		if err := h.publisher.Publish(ctx, n); err != nil {
			h.logger.Error("publishing notification", "error", err)
			writeError(w, http.StatusInternalServerError, "failed to queue notification")
			return
		}
	}

	writeJSON(w, http.StatusAccepted, notificationResponse(n))
}

func (h *NotificationHandler) handleBatch(ctx context.Context, w http.ResponseWriter, body []byte) {
	var reqs []domain.CreateRequest
	if err := json.Unmarshal(body, &reqs); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json: "+err.Error())
		return
	}
	if err := domain.ValidateBatchSize(len(reqs)); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	for i, req := range reqs {
		if err := req.Validate(); err != nil {
			writeError(w, http.StatusBadRequest, "item "+strconv.Itoa(i)+": "+err.Error())
			return
		}
	}

	batchID := uuid.New().String()
	ns := make([]*domain.Notification, len(reqs))
	for i, req := range reqs {
		ns[i] = h.toNotification(req, batchID)
	}

	if err := h.store.CreateBatch(ctx, ns); err != nil {
		h.logger.Error("creating batch", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to create batch")
		return
	}

	for _, n := range ns {
		if err := h.publisher.Publish(ctx, n); err != nil {
			h.logger.Error("publishing batch notification", "notification_id", n.ID, "error", err)
		}
	}

	ids := make([]string, len(ns))
	for i, n := range ns {
		ids[i] = n.ID
	}
	writeJSON(w, http.StatusAccepted, map[string]any{
		"batch_id":         batchID,
		"notification_ids": ids,
		"count":            len(ns),
	})
}

// HandleGet handles GET /api/v1/notifications/{id}.
//
//	@Summary		Get notification
//	@Description	Get a notification by ID
//	@Tags			notifications
//	@Produce		json
//	@Param			id	path		string	true	"Notification ID"
//	@Success		200	{object}	domain.Notification
//	@Failure		404	{object}	map[string]string
//	@Router			/api/v1/notifications/{id} [get]
func (h *NotificationHandler) HandleGet(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	n, ok, err := h.store.Get(r.Context(), id)
	if err != nil {
		h.logger.Error("getting notification", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to get notification")
		return
	}
	if !ok {
		writeError(w, http.StatusNotFound, "notification not found")
		return
	}
	writeJSON(w, http.StatusOK, notificationResponse(n))
}

// HandleGetBatch handles GET /api/v1/notifications/batch/{batchID}.
//
//	@Summary		Get batch
//	@Description	Get all notifications in a batch
//	@Tags			notifications
//	@Produce		json
//	@Param			batchID	path		string	true	"Batch ID"
//	@Success		200		{array}		domain.Notification
//	@Failure		404		{object}	map[string]string
//	@Router			/api/v1/notifications/batch/{batchID} [get]
func (h *NotificationHandler) HandleGetBatch(w http.ResponseWriter, r *http.Request) {
	batchID := chi.URLParam(r, "batchID")
	ns, err := h.store.GetByBatchID(r.Context(), batchID)
	if err != nil {
		h.logger.Error("getting batch", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to get batch")
		return
	}
	if len(ns) == 0 {
		writeError(w, http.StatusNotFound, "batch not found")
		return
	}

	resp := make([]map[string]any, len(ns))
	for i, n := range ns {
		resp[i] = notificationResponse(n)
	}
	writeJSON(w, http.StatusOK, resp)
}

// HandleCancel handles DELETE /api/v1/notifications/{id}.
//
//	@Summary		Cancel notification
//	@Description	Cancel a pending notification
//	@Tags			notifications
//	@Param			id	path	string	true	"Notification ID"
//	@Success		200
//	@Failure		404		{object}	map[string]string
//	@Failure		409		{object}	map[string]string
//	@Router			/api/v1/notifications/{id} [delete]
func (h *NotificationHandler) HandleCancel(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	cancelled, err := h.store.Cancel(r.Context(), id)
	if err != nil {
		h.logger.Error("cancelling notification", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to cancel notification")
		return
	}
	if !cancelled {
		writeError(w, http.StatusConflict, "notification cannot be cancelled (not in pending status)")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "cancelled"})
}

// HandleList handles GET /api/v1/notifications.
//
//	@Summary		List notifications
//	@Description	List notifications with filtering and pagination
//	@Tags			notifications
//	@Produce		json
//	@Param			status		query	string	false	"Filter by status"
//	@Param			channel		query	string	false	"Filter by channel"
//	@Param			from		query	string	false	"Filter from date (RFC3339)"
//	@Param			to			query	string	false	"Filter to date (RFC3339)"
//	@Param			page		query	int		false	"Page number"
//	@Param			per_page	query	int		false	"Items per page"
//	@Success		200
//	@Router			/api/v1/notifications [get]
func (h *NotificationHandler) HandleList(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	f := domain.ListFilter{
		Status:  domain.Status(q.Get("status")),
		Channel: domain.Channel(q.Get("channel")),
	}

	if v := q.Get("from"); v != "" {
		t, err := time.Parse(time.RFC3339, v)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid 'from' date format")
			return
		}
		f.From = t
	}
	if v := q.Get("to"); v != "" {
		t, err := time.Parse(time.RFC3339, v)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid 'to' date format")
			return
		}
		f.To = t
	}
	if v := q.Get("page"); v != "" {
		p, err := strconv.Atoi(v)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid 'page' value")
			return
		}
		f.Page = p
	}
	if v := q.Get("per_page"); v != "" {
		p, err := strconv.Atoi(v)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid 'per_page' value")
			return
		}
		f.PerPage = p
	}

	ns, total, err := h.store.List(r.Context(), f)
	if err != nil {
		h.logger.Error("listing notifications", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to list notifications")
		return
	}

	items := make([]map[string]any, len(ns))
	for i, n := range ns {
		items[i] = notificationResponse(n)
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"data":  items,
		"total": total,
		"page":  f.Page,
	})
}

func (h *NotificationHandler) toNotification(req domain.CreateRequest, batchID string) *domain.Notification {
	mr := h.maxRetries
	if req.MaxRetries > 0 {
		mr = req.MaxRetries
	}
	pri := req.Priority
	if pri == "" {
		pri = domain.PriorityNormal
	}
	return &domain.Notification{
		ID:             uuid.New().String(),
		BatchID:        batchID,
		IdempotencyKey: req.IdempotencyKey,
		Recipient:      req.Recipient,
		Channel:        req.Channel,
		Content:        req.Content,
		Subject:        req.Subject,
		Priority:       pri,
		Status:         domain.StatusPending,
		MaxRetries:     mr,
	}
}

func notificationResponse(n *domain.Notification) map[string]any {
	resp := map[string]any{
		"id":          n.ID,
		"recipient":   n.Recipient,
		"channel":     n.Channel,
		"content":     n.Content,
		"priority":    n.Priority,
		"status":      n.Status,
		"attempts":    n.Attempts,
		"max_retries": n.MaxRetries,
		"created_at":  n.CreatedAt,
		"updated_at":  n.UpdatedAt,
	}
	if n.BatchID != "" {
		resp["batch_id"] = n.BatchID
	}
	if n.IdempotencyKey != "" {
		resp["idempotency_key"] = n.IdempotencyKey
	}
	if n.Subject != "" {
		resp["subject"] = n.Subject
	}
	if n.LastError != "" {
		resp["last_error"] = n.LastError
	}
	if n.ProviderMessageID != "" {
		resp["provider_message_id"] = n.ProviderMessageID
	}
	return resp
}
