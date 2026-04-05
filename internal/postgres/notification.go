package postgres

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/onrylmz/pulse-notification-service/internal/domain"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Store persists notifications in PostgreSQL.
type Store struct {
	pool *pgxpool.Pool
}

// NewStore creates a new notification store.
func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

// Create inserts a single notification. If an idempotency key conflict occurs,
// it returns the existing notification and true.
func (s *Store) Create(ctx context.Context, n *domain.Notification) (bool, error) {
	q := `INSERT INTO notifications (id, batch_id, idempotency_key, recipient, channel, content, subject, priority, status, max_retries)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		ON CONFLICT (idempotency_key) DO NOTHING
		RETURNING created_at, updated_at`

	err := s.pool.QueryRow(ctx, q,
		n.ID, nilIfEmpty(n.BatchID), nilIfEmpty(n.IdempotencyKey),
		n.Recipient, n.Channel, n.Content, nilIfEmpty(n.Subject),
		n.Priority, n.Status, n.MaxRetries,
	).Scan(&n.CreatedAt, &n.UpdatedAt)

	if err == pgx.ErrNoRows {
		return true, s.getByIdempotencyKey(ctx, n)
	}
	if err != nil {
		return false, fmt.Errorf("inserting notification: %w", err)
	}
	return false, nil
}

func (s *Store) getByIdempotencyKey(ctx context.Context, n *domain.Notification) error {
	q := `SELECT id, batch_id, recipient, channel, content, subject, priority,
		status, attempts, max_retries, last_error, provider_message_id, created_at, updated_at
		FROM notifications WHERE idempotency_key = $1`

	var batchID, subject, lastErr, providerMsgID *string
	err := s.pool.QueryRow(ctx, q, n.IdempotencyKey).Scan(
		&n.ID, &batchID, &n.Recipient, &n.Channel, &n.Content, &subject,
		&n.Priority, &n.Status, &n.Attempts, &n.MaxRetries,
		&lastErr, &providerMsgID, &n.CreatedAt, &n.UpdatedAt,
	)
	if err != nil {
		return fmt.Errorf("fetching existing notification: %w", err)
	}
	n.BatchID = deref(batchID)
	n.Subject = deref(subject)
	n.LastError = deref(lastErr)
	n.ProviderMessageID = deref(providerMsgID)
	return nil
}

// CreateBatch inserts multiple notifications in a single round-trip.
func (s *Store) CreateBatch(ctx context.Context, ns []*domain.Notification) error {
	b := &pgx.Batch{}
	q := `INSERT INTO notifications (id, batch_id, idempotency_key, recipient, channel, content, subject, priority, status, max_retries)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		ON CONFLICT (idempotency_key) DO NOTHING
		RETURNING created_at, updated_at`

	for _, n := range ns {
		b.Queue(q,
			n.ID, nilIfEmpty(n.BatchID), nilIfEmpty(n.IdempotencyKey),
			n.Recipient, n.Channel, n.Content, nilIfEmpty(n.Subject),
			n.Priority, n.Status, n.MaxRetries,
		)
	}

	br := s.pool.SendBatch(ctx, b)
	defer br.Close()

	now := time.Now()
	for _, n := range ns {
		err := br.QueryRow().Scan(&n.CreatedAt, &n.UpdatedAt)
		if err == pgx.ErrNoRows {
			n.CreatedAt = now
			n.UpdatedAt = now
			continue
		}
		if err != nil {
			return fmt.Errorf("inserting batch notification: %w", err)
		}
	}
	return nil
}

// Get retrieves a notification by ID.
func (s *Store) Get(ctx context.Context, id string) (*domain.Notification, bool, error) {
	q := `SELECT id, batch_id, idempotency_key, recipient, channel, content, subject, priority,
		status, attempts, max_retries, last_error, provider_message_id, created_at, updated_at
		FROM notifications WHERE id = $1`

	n, err := s.scanOne(ctx, q, id)
	if err == pgx.ErrNoRows {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("getting notification: %w", err)
	}
	return n, true, nil
}

// GetByBatchID retrieves all notifications belonging to a batch.
func (s *Store) GetByBatchID(ctx context.Context, batchID string) ([]*domain.Notification, error) {
	q := `SELECT id, batch_id, idempotency_key, recipient, channel, content, subject, priority,
		status, attempts, max_retries, last_error, provider_message_id, created_at, updated_at
		FROM notifications WHERE batch_id = $1 ORDER BY created_at`

	rows, err := s.pool.Query(ctx, q, batchID)
	if err != nil {
		return nil, fmt.Errorf("querying batch: %w", err)
	}
	defer rows.Close()

	return s.scanMany(rows)
}

// Cancel marks a pending notification as cancelled. Returns true if the
// notification was actually cancelled.
func (s *Store) Cancel(ctx context.Context, id string) (bool, error) {
	q := `UPDATE notifications SET status = 'cancelled', updated_at = now()
		WHERE id = $1 AND status = 'pending'`

	ct, err := s.pool.Exec(ctx, q, id)
	if err != nil {
		return false, fmt.Errorf("cancelling notification: %w", err)
	}
	return ct.RowsAffected() > 0, nil
}

// List returns notifications matching the filter with pagination.
func (s *Store) List(ctx context.Context, f domain.ListFilter) ([]*domain.Notification, int, error) {
	where, args := buildWhere(f)

	countQ := "SELECT COUNT(*) FROM notifications" + where
	var total int
	if err := s.pool.QueryRow(ctx, countQ, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("counting notifications: %w", err)
	}

	perPage := f.PerPage
	if perPage <= 0 {
		perPage = 20
	}
	page := f.Page
	if page <= 0 {
		page = 1
	}
	offset := (page - 1) * perPage

	q := `SELECT id, batch_id, idempotency_key, recipient, channel, content, subject, priority,
		status, attempts, max_retries, last_error, provider_message_id, created_at, updated_at
		FROM notifications` + where + fmt.Sprintf(" ORDER BY created_at DESC LIMIT %d OFFSET %d", perPage, offset)

	rows, err := s.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, 0, fmt.Errorf("listing notifications: %w", err)
	}
	defer rows.Close()

	ns, err := s.scanMany(rows)
	if err != nil {
		return nil, 0, err
	}
	return ns, total, nil
}

// UpdateStatus updates the status and optional fields of a notification.
func (s *Store) UpdateStatus(ctx context.Context, id string, status domain.Status, fields map[string]any) error {
	sets := []string{"status = @status", "updated_at = now()"}
	args := pgx.NamedArgs{"status": status, "id": id}

	for k, v := range fields {
		sets = append(sets, fmt.Sprintf("%s = @%s", k, k))
		args[k] = v
	}

	q := "UPDATE notifications SET " + strings.Join(sets, ", ") + " WHERE id = @id"
	_, err := s.pool.Exec(ctx, q, args)
	if err != nil {
		return fmt.Errorf("updating notification status: %w", err)
	}
	return nil
}

func buildWhere(f domain.ListFilter) (string, []any) {
	var conds []string
	var args []any
	idx := 1

	if f.Status != "" {
		conds = append(conds, fmt.Sprintf("status = $%d", idx))
		args = append(args, f.Status)
		idx++
	}
	if f.Channel != "" {
		conds = append(conds, fmt.Sprintf("channel = $%d", idx))
		args = append(args, f.Channel)
		idx++
	}
	if !f.From.IsZero() {
		conds = append(conds, fmt.Sprintf("created_at >= $%d", idx))
		args = append(args, f.From)
		idx++
	}
	if !f.To.IsZero() {
		conds = append(conds, fmt.Sprintf("created_at <= $%d", idx))
		args = append(args, f.To)
		idx++
	}

	if len(conds) == 0 {
		return "", nil
	}
	return " WHERE " + strings.Join(conds, " AND "), args
}

func (s *Store) scanOne(ctx context.Context, q string, args ...any) (*domain.Notification, error) {
	var n domain.Notification
	var batchID, idemKey, subject, lastErr, providerMsgID *string

	err := s.pool.QueryRow(ctx, q, args...).Scan(
		&n.ID, &batchID, &idemKey, &n.Recipient, &n.Channel, &n.Content, &subject,
		&n.Priority, &n.Status, &n.Attempts, &n.MaxRetries,
		&lastErr, &providerMsgID, &n.CreatedAt, &n.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}
	n.BatchID = deref(batchID)
	n.IdempotencyKey = deref(idemKey)
	n.Subject = deref(subject)
	n.LastError = deref(lastErr)
	n.ProviderMessageID = deref(providerMsgID)
	return &n, nil
}

func (s *Store) scanMany(rows pgx.Rows) ([]*domain.Notification, error) {
	var ns []*domain.Notification
	for rows.Next() {
		var n domain.Notification
		var batchID, idemKey, subject, lastErr, providerMsgID *string

		err := rows.Scan(
			&n.ID, &batchID, &idemKey, &n.Recipient, &n.Channel, &n.Content, &subject,
			&n.Priority, &n.Status, &n.Attempts, &n.MaxRetries,
			&lastErr, &providerMsgID, &n.CreatedAt, &n.UpdatedAt,
		)
		if err != nil {
			return nil, fmt.Errorf("scanning notification: %w", err)
		}
		n.BatchID = deref(batchID)
		n.IdempotencyKey = deref(idemKey)
		n.Subject = deref(subject)
		n.LastError = deref(lastErr)
		n.ProviderMessageID = deref(providerMsgID)
		ns = append(ns, &n)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterating rows: %w", err)
	}
	return ns, nil
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func nilIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}
