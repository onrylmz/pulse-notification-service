// Package config loads application configuration from environment variables.
package config

import (
	"fmt"
	"os"
	"strconv"
)

const (
	defaultPort            = 8080
	defaultWorkerCount     = 2
	defaultMaxRetries      = 3
	defaultRateLimitPerSec = 100
	defaultLogLevel        = "info"
)

// Config holds all application configuration.
type Config struct {
	Port            int
	DatabaseURL     string
	RedisURL        string
	WebhookBaseURL  string
	WorkerCount     int
	MaxRetries      int
	RateLimitPerSec int
	LogLevel        string
}

// Load reads configuration from environment variables with sensible defaults.
func Load() (*Config, error) {
	c := &Config{
		Port:            defaultPort,
		WorkerCount:     defaultWorkerCount,
		MaxRetries:      defaultMaxRetries,
		RateLimitPerSec: defaultRateLimitPerSec,
		LogLevel:        defaultLogLevel,
	}

	if v := os.Getenv("PORT"); v != "" {
		p, err := strconv.Atoi(v)
		if err != nil {
			return nil, fmt.Errorf("invalid PORT: %w", err)
		}
		c.Port = p
	}

	c.DatabaseURL = os.Getenv("DATABASE_URL")
	if c.DatabaseURL == "" {
		return nil, fmt.Errorf("DATABASE_URL is required")
	}

	c.RedisURL = os.Getenv("REDIS_URL")
	if c.RedisURL == "" {
		return nil, fmt.Errorf("REDIS_URL is required")
	}

	c.WebhookBaseURL = os.Getenv("WEBHOOK_BASE_URL")
	if c.WebhookBaseURL == "" {
		return nil, fmt.Errorf("WEBHOOK_BASE_URL is required")
	}

	if v := os.Getenv("WORKER_COUNT"); v != "" {
		w, err := strconv.Atoi(v)
		if err != nil {
			return nil, fmt.Errorf("invalid WORKER_COUNT: %w", err)
		}
		c.WorkerCount = w
	}

	if v := os.Getenv("MAX_RETRIES"); v != "" {
		m, err := strconv.Atoi(v)
		if err != nil {
			return nil, fmt.Errorf("invalid MAX_RETRIES: %w", err)
		}
		c.MaxRetries = m
	}

	if v := os.Getenv("RATE_LIMIT_PER_SEC"); v != "" {
		r, err := strconv.Atoi(v)
		if err != nil {
			return nil, fmt.Errorf("invalid RATE_LIMIT_PER_SEC: %w", err)
		}
		c.RateLimitPerSec = r
	}

	if v := os.Getenv("LOG_LEVEL"); v != "" {
		c.LogLevel = v
	}

	return c, nil
}
