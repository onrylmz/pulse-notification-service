// Package main is the entry point for the pulse notification service.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/onrylmz/pulse-notification-service/internal/api"
	"github.com/onrylmz/pulse-notification-service/internal/config"
	"github.com/onrylmz/pulse-notification-service/internal/domain"
	"github.com/onrylmz/pulse-notification-service/internal/metrics"
	"github.com/onrylmz/pulse-notification-service/internal/migration"
	"github.com/onrylmz/pulse-notification-service/internal/postgres"
	"github.com/onrylmz/pulse-notification-service/internal/provider"
	"github.com/onrylmz/pulse-notification-service/internal/queue"
	"github.com/onrylmz/pulse-notification-service/internal/ratelimit"
	"github.com/onrylmz/pulse-notification-service/internal/worker"

	"github.com/redis/go-redis/v9"

	_ "github.com/onrylmz/pulse-notification-service/docs"
)

// @title			Pulse Notification Service
// @version		1.0
// @description	Event-driven notification system with multi-channel delivery.
// @host			localhost:8080
// @BasePath		/
func main() {
	cfg, err := config.Load()
	if err != nil {
		slog.Error("loading config", "error", err)
		os.Exit(1)
	}

	var level slog.Level
	if err := level.UnmarshalText([]byte(cfg.LogLevel)); err != nil {
		slog.Error("invalid log level", "level", cfg.LogLevel, "error", err)
		os.Exit(1)
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level}))

	ctx := context.Background()

	// Database.
	pool, err := postgres.NewPool(ctx, cfg.DatabaseURL)
	if err != nil {
		logger.Error("connecting to database", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	logger.Info("running database migrations")
	if err := migration.Run(cfg.DatabaseURL); err != nil {
		logger.Error("running migrations", "error", err)
		os.Exit(1)
	}

	// Redis.
	opts, err := redis.ParseURL(cfg.RedisURL)
	if err != nil {
		logger.Error("parsing redis url", "error", err)
		os.Exit(1)
	}
	rdb := redis.NewClient(opts)
	defer rdb.Close()

	if err := rdb.Ping(ctx).Err(); err != nil {
		logger.Error("connecting to redis", "error", err)
		os.Exit(1)
	}

	// Components.
	store := postgres.NewStore(pool)
	pub := queue.NewPublisher(rdb)
	hostname, _ := os.Hostname()
	cons := queue.NewConsumer(rdb, hostname)
	prov := provider.NewClient(cfg.WebhookBaseURL)
	lim := ratelimit.NewLimiter(rdb, cfg.RateLimitPerSec)
	mc := metrics.New()

	// Ensure consumer groups.
	if err := cons.EnsureGroups(ctx); err != nil {
		logger.Error("creating consumer groups", "error", err)
		os.Exit(1)
	}

	// Worker dispatcher.
	disp := worker.NewDispatcher(worker.Config{
		Store:      store,
		Reader:     cons,
		Writer:     pub,
		Provider:   prov,
		Limiter:    lim,
		DeadLetter: worker.NewRedisDeadLetter(rdb),
		Metrics:    mc,
		Channels:   domain.AllChannels(),
		Logger:     logger.With("component", "worker"),
	})
	disp.Start(ctx, cfg.WorkerCount)

	// API server.
	srv := api.NewServer(api.ServerConfig{
		Store:      store,
		Publisher:  pub,
		Metrics:    mc,
		Pool:       pool,
		RDB:        rdb,
		MaxRetries: cfg.MaxRetries,
		Logger:     logger.With("component", "api"),
	})

	// Start server in a goroutine.
	go func() {
		addr := fmt.Sprintf(":%d", cfg.Port)
		if err := srv.Start(addr); err != nil {
			logger.Error("server error", "error", err)
		}
	}()

	logger.Info("pulse notification service started", "port", cfg.Port)

	// Graceful shutdown.
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig

	logger.Info("shutting down")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	disp.Stop()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("server shutdown error", "error", err)
	}

	logger.Info("shutdown complete")
}
