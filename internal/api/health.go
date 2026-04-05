package api

import (
	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

// HealthHandler checks database and Redis connectivity.
type HealthHandler struct {
	pool *pgxpool.Pool
	rdb  *redis.Client
}

// ServeHTTP responds with the health status of dependent services.
func (h *HealthHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	status := map[string]string{"status": "ok"}
	code := http.StatusOK

	if err := h.pool.Ping(ctx); err != nil {
		status["postgres"] = "unhealthy"
		code = http.StatusServiceUnavailable
	} else {
		status["postgres"] = "healthy"
	}

	if err := h.rdb.Ping(ctx).Err(); err != nil {
		status["redis"] = "unhealthy"
		code = http.StatusServiceUnavailable
	} else {
		status["redis"] = "healthy"
	}

	if code != http.StatusOK {
		status["status"] = "degraded"
	}

	writeJSON(w, code, status)
}

// compile-time check.
var _ http.Handler = (*HealthHandler)(nil)
