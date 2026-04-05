package api

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"

	"github.com/onrylmz/pulse-notification-service/internal/metrics"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	httpSwagger "github.com/swaggo/http-swagger/v2"
)

// ServerConfig holds dependencies for the API server.
type ServerConfig struct {
	Store      NotificationStore
	Publisher  EventPublisher
	Metrics    *metrics.Collector
	Pool       *pgxpool.Pool
	RDB        *redis.Client
	MaxRetries int
	Logger     *slog.Logger
}

// Server is the HTTP API server.
type Server struct {
	router chi.Router
	srv    *http.Server
	logger *slog.Logger
}

// NewServer creates a new API server with all routes configured.
func NewServer(cfg ServerConfig) *Server {
	r := chi.NewRouter()

	r.Use(RequestID)
	r.Use(Logger(cfg.Logger))
	r.Use(Recoverer(cfg.Logger))

	nh := NewNotificationHandler(NotificationHandlerConfig{
		Store:      cfg.Store,
		Publisher:  cfg.Publisher,
		MaxRetries: cfg.MaxRetries,
		Logger:     cfg.Logger,
	})

	r.Post("/api/v1/notifications", nh.HandleCreate)
	r.Get("/api/v1/notifications", nh.HandleList)
	r.Get("/api/v1/notifications/{id}", nh.HandleGet)
	r.Get("/api/v1/notifications/batch/{batchID}", nh.HandleGetBatch)
	r.Delete("/api/v1/notifications/{id}", nh.HandleCancel)

	r.Get("/api/v1/metrics", (&MetricsHandler{collector: cfg.Metrics}).ServeHTTP)
	r.Get("/healthz", (&HealthHandler{pool: cfg.Pool, rdb: cfg.RDB}).ServeHTTP)

	r.Get("/docs/*", httpSwagger.WrapHandler)

	return &Server{router: r, logger: cfg.Logger}
}

// Start begins listening on the given address.
func (s *Server) Start(addr string) error {
	s.srv = &http.Server{
		Addr:    addr,
		Handler: s.router,
	}
	s.logger.Info("starting server", "addr", addr)
	if err := s.srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return fmt.Errorf("server error: %w", err)
	}
	return nil
}

// Shutdown gracefully stops the server.
func (s *Server) Shutdown(ctx context.Context) error {
	return s.srv.Shutdown(ctx)
}
