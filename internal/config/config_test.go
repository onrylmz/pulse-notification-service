package config

import (
	"os"
	"testing"
)

func TestLoadDefaults(t *testing.T) {
	setRequiredEnv(t)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	tests := []struct {
		desc string
		got  any
		want any
	}{
		{desc: "port", got: cfg.Port, want: defaultPort},
		{desc: "worker count", got: cfg.WorkerCount, want: defaultWorkerCount},
		{desc: "max retries", got: cfg.MaxRetries, want: defaultMaxRetries},
		{desc: "rate limit", got: cfg.RateLimitPerSec, want: defaultRateLimitPerSec},
		{desc: "log level", got: cfg.LogLevel, want: defaultLogLevel},
	}

	for _, tc := range tests {
		t.Run(tc.desc, func(t *testing.T) {
			if tc.got != tc.want {
				t.Errorf("%s: got: %v, want: %v", tc.desc, tc.got, tc.want)
			}
		})
	}
}

func TestLoadMissingRequired(t *testing.T) {
	tests := []struct {
		desc    string
		unset   string
		wantErr string
	}{
		{desc: "missing DATABASE_URL", unset: "DATABASE_URL", wantErr: "DATABASE_URL is required"},
		{desc: "missing REDIS_URL", unset: "REDIS_URL", wantErr: "REDIS_URL is required"},
		{desc: "missing WEBHOOK_BASE_URL", unset: "WEBHOOK_BASE_URL", wantErr: "WEBHOOK_BASE_URL is required"},
	}

	for _, tc := range tests {
		t.Run(tc.desc, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv(tc.unset, "")
			// Unset fully to trigger the missing check.
			os.Unsetenv(tc.unset)

			_, err := Load()
			if err == nil {
				t.Errorf("%s: expected error, got nil", tc.desc)
				return
			}
			if err.Error() != tc.wantErr {
				t.Errorf("%s: got: %v, want: %v", tc.desc, err, tc.wantErr)
			}
		})
	}
}

func TestLoadCustomValues(t *testing.T) {
	tests := []struct {
		desc  string
		env   map[string]string
		check func(t *testing.T, cfg *Config)
	}{
		{
			desc: "custom port",
			env:  map[string]string{"PORT": "9090"},
			check: func(t *testing.T, cfg *Config) {
				t.Helper()
				if cfg.Port != 9090 {
					t.Errorf("port: got: %d, want: 9090", cfg.Port)
				}
			},
		},
		{
			desc: "custom worker count",
			env:  map[string]string{"WORKER_COUNT": "4"},
			check: func(t *testing.T, cfg *Config) {
				t.Helper()
				if cfg.WorkerCount != 4 {
					t.Errorf("worker count: got: %d, want: 4", cfg.WorkerCount)
				}
			},
		},
		{
			desc: "custom max retries",
			env:  map[string]string{"MAX_RETRIES": "5"},
			check: func(t *testing.T, cfg *Config) {
				t.Helper()
				if cfg.MaxRetries != 5 {
					t.Errorf("max retries: got: %d, want: 5", cfg.MaxRetries)
				}
			},
		},
		{
			desc: "custom rate limit",
			env:  map[string]string{"RATE_LIMIT_PER_SEC": "200"},
			check: func(t *testing.T, cfg *Config) {
				t.Helper()
				if cfg.RateLimitPerSec != 200 {
					t.Errorf("rate limit: got: %d, want: 200", cfg.RateLimitPerSec)
				}
			},
		},
		{
			desc: "custom log level",
			env:  map[string]string{"LOG_LEVEL": "debug"},
			check: func(t *testing.T, cfg *Config) {
				t.Helper()
				if cfg.LogLevel != "debug" {
					t.Errorf("log level: got: %s, want: debug", cfg.LogLevel)
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.desc, func(t *testing.T) {
			setRequiredEnv(t)
			for k, v := range tc.env {
				t.Setenv(k, v)
			}

			cfg, err := Load()
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			tc.check(t, cfg)
		})
	}
}

func setRequiredEnv(t *testing.T) {
	t.Helper()
	t.Setenv("DATABASE_URL", "postgres://test:test@localhost:5432/test")
	t.Setenv("REDIS_URL", "redis://localhost:6379")
	t.Setenv("WEBHOOK_BASE_URL", "https://webhook.site/test")
}
