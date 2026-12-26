// SPDX-License-Identifier: AGPL-3.0-or-later

package config

import (
	"strings"
	"testing"
	"time"
)

func envMap(values map[string]string) func(string) string {
	return func(key string) string { return values[key] }
}

func TestLoadDefaults(t *testing.T) {
	cfg, err := Load(envMap(map[string]string{"ICODE_NODE_ID": "node-1"}))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.DatabaseURL != "" {
		t.Errorf("DatabaseURL = %q, want empty", cfg.DatabaseURL)
	}
	if cfg.Log.Level != DefaultLogLevel || cfg.Log.Format != DefaultLogFormat {
		t.Errorf("Log = %+v", cfg.Log)
	}
	if cfg.Worker.NodeID != "node-1" {
		t.Errorf("NodeID = %q", cfg.Worker.NodeID)
	}
	if cfg.Worker.Concurrency != DefaultWorkerConcurrency ||
		cfg.Worker.LeaseTTL != DefaultLeaseTTL ||
		cfg.Worker.HeartbeatInterval != DefaultHeartbeatInterval ||
		cfg.Worker.PollInterval != DefaultClaimPollInterval ||
		cfg.Worker.ShutdownGrace != DefaultShutdownGrace ||
		cfg.Worker.RetryBaseDelay != DefaultRetryBaseDelay ||
		cfg.Worker.RetryMaxDelay != DefaultRetryMaxDelay {
		t.Errorf("Worker defaults = %+v", cfg.Worker)
	}
	if cfg.Model.Provider != DefaultModelProvider || cfg.Model.BaseURL != "" || cfg.Model.APIKey != "" || cfg.Model.BearerAuth {
		t.Errorf("Model defaults = %+v", cfg.Model)
	}
	if cfg.API.HTTPAddr != DefaultHTTPAddr || cfg.API.ShutdownGrace != DefaultShutdownGrace {
		t.Errorf("API defaults = %+v", cfg.API)
	}
	if err := cfg.ValidateDatabase(); err == nil {
		t.Fatal("ValidateDatabase should require ICODE_DATABASE_URL")
	}
	if err := cfg.ValidateWorker(); err == nil {
		t.Fatal("ValidateWorker should require database and model URL")
	}
	if err := cfg.ValidateAPI(); err == nil {
		t.Fatal("ValidateAPI should require ICODE_DATABASE_URL")
	}
}

func TestLoadParsesValues(t *testing.T) {
	cfg, err := Load(envMap(map[string]string{
		"ICODE_DATABASE_URL":        "postgres://localhost/icode",
		"ICODE_LOG_LEVEL":           "debug",
		"ICODE_LOG_FORMAT":          "text",
		"ICODE_NODE_ID":             "node-a",
		"ICODE_HTTP_ADDR":           "127.0.0.1:9090",
		"ICODE_WORKER_CONCURRENCY":  "8",
		"ICODE_LEASE_TTL":           "45s",
		"ICODE_HEARTBEAT_INTERVAL":  "15s",
		"ICODE_CLAIM_POLL_INTERVAL": "500ms",
		"ICODE_SHUTDOWN_GRACE":      "5s",
		"ICODE_RETRY_BASE_DELAY":    "250ms",
		"ICODE_RETRY_MAX_DELAY":     "10s",
		"ICODE_MODEL_PROVIDER":      "anthropic",
		"ICODE_MODEL_BASE_URL":      "https://anthropic.example.test",
		"ICODE_MODEL_API_KEY":       "secret",
		"ICODE_ANTHROPIC_VERSION":   "2024-01-01",
		"ICODE_MODEL_BEARER_AUTH":   "true",
	}))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.DatabaseURL != "postgres://localhost/icode" {
		t.Errorf("DatabaseURL = %q", cfg.DatabaseURL)
	}
	if cfg.Log.Level != "debug" || cfg.Log.Format != "text" {
		t.Errorf("Log = %+v", cfg.Log)
	}
	w := cfg.Worker
	if w.NodeID != "node-a" || w.Concurrency != 8 || w.LeaseTTL != 45*time.Second ||
		w.HeartbeatInterval != 15*time.Second || w.PollInterval != 500*time.Millisecond ||
		w.ShutdownGrace != 5*time.Second || w.RetryBaseDelay != 250*time.Millisecond ||
		w.RetryMaxDelay != 10*time.Second {
		t.Errorf("Worker = %+v", w)
	}
	m := cfg.Model
	if m.Provider != ProviderAnthropic || m.BaseURL != "https://anthropic.example.test" ||
		m.APIKey != "secret" || m.AnthropicVersion != "2024-01-01" || !m.BearerAuth {
		t.Errorf("Model = %+v", m)
	}
	if err := cfg.ValidateWorker(); err != nil {
		t.Errorf("ValidateWorker: %v", err)
	}
	if cfg.API.HTTPAddr != "127.0.0.1:9090" {
		t.Errorf("API HTTPAddr = %q", cfg.API.HTTPAddr)
	}
	if cfg.API.ShutdownGrace != cfg.Worker.ShutdownGrace {
		t.Errorf("API ShutdownGrace = %v, want %v", cfg.API.ShutdownGrace, cfg.Worker.ShutdownGrace)
	}
	if err := cfg.ValidateAPI(); err != nil {
		t.Errorf("ValidateAPI: %v", err)
	}
}

func TestValidateAPI(t *testing.T) {
	valid := func() Config {
		return Config{
			DatabaseURL: "postgres://localhost/icode",
			API: APIConfig{
				HTTPAddr:      ":8080",
				ShutdownGrace: 10 * time.Second,
			},
		}
	}
	if err := valid().ValidateAPI(); err != nil {
		t.Fatalf("valid API config rejected: %v", err)
	}
	cases := []struct {
		name   string
		mutate func(*Config)
	}{
		{"missing database", func(c *Config) { c.DatabaseURL = "" }},
		{"empty addr", func(c *Config) { c.API.HTTPAddr = " " }},
		{"shutdown grace", func(c *Config) { c.API.ShutdownGrace = 0 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid()
			tc.mutate(&cfg)
			if err := cfg.ValidateAPI(); err == nil {
				t.Fatalf("expected validation error for %+v", cfg)
			}
		})
	}
}

func TestLoadRejectsInvalidValues(t *testing.T) {
	cases := []struct {
		key string
		val string
	}{
		{"ICODE_WORKER_CONCURRENCY", "many"},
		{"ICODE_LEASE_TTL", "soon"},
		{"ICODE_HEARTBEAT_INTERVAL", "later"},
		{"ICODE_CLAIM_POLL_INTERVAL", "never"},
		{"ICODE_SHUTDOWN_GRACE", "eventually"},
		{"ICODE_RETRY_BASE_DELAY", "shortly"},
		{"ICODE_RETRY_MAX_DELAY", "longer"},
		{"ICODE_MODEL_BEARER_AUTH", "maybe"},
	}
	for _, tc := range cases {
		t.Run(tc.key, func(t *testing.T) {
			_, err := Load(envMap(map[string]string{tc.key: tc.val}))
			if err == nil || !strings.Contains(err.Error(), tc.key) {
				t.Fatalf("Load error = %v, want error naming %s", err, tc.key)
			}
		})
	}
}

func TestValidateWorker(t *testing.T) {
	valid := func() Config {
		return Config{
			DatabaseURL: "postgres://localhost/icode",
			Log:         LogConfig{Level: "info", Format: "json"},
			Worker: WorkerConfig{
				NodeID:            "node-1",
				Concurrency:       4,
				LeaseTTL:          30 * time.Second,
				HeartbeatInterval: 10 * time.Second,
				PollInterval:      time.Second,
				ShutdownGrace:     10 * time.Second,
				RetryBaseDelay:    time.Second,
				RetryMaxDelay:     30 * time.Second,
			},
			Model: ModelConfig{Provider: ProviderOpenAICompatible, BaseURL: "http://localhost:11434/v1"},
		}
	}
	if err := valid().ValidateWorker(); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}

	cases := []struct {
		name   string
		mutate func(*Config)
	}{
		{"missing database", func(c *Config) { c.DatabaseURL = "" }},
		{"empty node id", func(c *Config) { c.Worker.NodeID = " " }},
		{"concurrency low", func(c *Config) { c.Worker.Concurrency = 0 }},
		{"concurrency high", func(c *Config) { c.Worker.Concurrency = MaxWorkerConcurrency + 1 }},
		{"lease ttl", func(c *Config) { c.Worker.LeaseTTL = 0 }},
		{"heartbeat interval", func(c *Config) { c.Worker.HeartbeatInterval = 0 }},
		{"heartbeat not less than lease", func(c *Config) { c.Worker.HeartbeatInterval = c.Worker.LeaseTTL }},
		{"poll interval", func(c *Config) { c.Worker.PollInterval = 0 }},
		{"shutdown grace", func(c *Config) { c.Worker.ShutdownGrace = 0 }},
		{"retry base", func(c *Config) { c.Worker.RetryBaseDelay = 0 }},
		{"retry max", func(c *Config) { c.Worker.RetryMaxDelay = 0 }},
		{"retry max below base", func(c *Config) { c.Worker.RetryMaxDelay = time.Millisecond }},
		{"provider", func(c *Config) { c.Model.Provider = "unknown" }},
		{"model base URL", func(c *Config) { c.Model.BaseURL = "" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid()
			tc.mutate(&cfg)
			if err := cfg.ValidateWorker(); err == nil {
				t.Fatalf("expected validation error for %+v", cfg)
			}
		})
	}
}
