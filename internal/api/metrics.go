package api

import (
	"net/http"

	"github.com/onrylmz/pulse-notification-service/internal/metrics"
)

// MetricsHandler serves real-time notification metrics.
type MetricsHandler struct {
	collector *metrics.Collector
}

// ServeHTTP responds with a JSON snapshot of current metrics.
func (h *MetricsHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, h.collector.Snapshot())
}
