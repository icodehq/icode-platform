// SPDX-License-Identifier: AGPL-3.0-or-later

// Package config loads and validates process configuration from environment
// variables. Secrets are read from the environment only and never logged.
package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	DefaultWorkerConcurrency = 4
	MaxWorkerConcurrency     = 64
	DefaultLeaseTTL          = 30 * time.Second
	DefaultHeartbeatInterval = 10 * time.Second
	DefaultClaimPollInterval = time.Second
	DefaultShutdownGrace     = 10 * time.Second
	DefaultRetryBaseDelay    = time.Second
	DefaultRetryMaxDelay     = 30 * time.Second
	DefaultModelProvider     = "openai_compatible"
	ProviderOpenAICompatible = "openai_compatible"
	ProviderAnthropic        = "anthropic"
	DefaultLogLevel          = "info"
	DefaultLogFormat         = "json"
	DefaultHTTPAddr          = ":8080"
)

// Config is the process configuration shared by icoded subcommands.
type Config struct {
	DatabaseURL string
	Log         LogConfig
	Worker      WorkerConfig
	Model       ModelConfig
	API         APIConfig
}

// LogConfig configures structured logging.
type LogConfig struct {
	Level  string
	Format string
}

// WorkerConfig configures the worker runtime.
type WorkerConfig struct {
	NodeID            string
	Concurrency       int
	LeaseTTL          time.Duration
	HeartbeatInterval time.Duration
	PollInterval      time.Duration
	ShutdownGrace     time.Duration
	RetryBaseDelay    time.Duration
	RetryMaxDelay     time.Duration
}

// ModelConfig configures the worker-side model gateway.
type ModelConfig struct {
	Provider         string
	BaseURL          string
	APIKey           string
	AnthropicVersion string
	BearerAuth       bool
}

// APIConfig configures the HTTP/SSE API server.
type APIConfig struct {
	HTTPAddr      string
	ShutdownGrace time.Duration
}

// Load reads configuration from getenv (os.Getenv when nil) and applies
// defaults. It validates syntax of parsed values but does not require
// subcommand-specific values; callers use ValidateDatabase or ValidateWorker.
func Load(getenv func(string) string) (Config, error) {
	if getenv == nil {
		getenv = os.Getenv
	}

	nodeID := strings.TrimSpace(getenv("ICODE_NODE_ID"))
	if nodeID == "" {
		nodeID = defaultNodeID()
	}

	cfg := Config{
		DatabaseURL: strings.TrimSpace(getenv("ICODE_DATABASE_URL")),
		Log: LogConfig{
			Level:  envString(getenv, "ICODE_LOG_LEVEL", DefaultLogLevel),
			Format: envString(getenv, "ICODE_LOG_FORMAT", DefaultLogFormat),
		},
		Worker: WorkerConfig{
			NodeID: nodeID,
		},
		Model: ModelConfig{
			Provider:         strings.ToLower(envString(getenv, "ICODE_MODEL_PROVIDER", DefaultModelProvider)),
			BaseURL:          strings.TrimSpace(getenv("ICODE_MODEL_BASE_URL")),
			APIKey:           getenv("ICODE_MODEL_API_KEY"),
			AnthropicVersion: envString(getenv, "ICODE_ANTHROPIC_VERSION", ""),
		},
		API: APIConfig{
			HTTPAddr: envString(getenv, "ICODE_HTTP_ADDR", DefaultHTTPAddr),
		},
	}

	var err error
	if cfg.Worker.Concurrency, err = envInt(getenv, "ICODE_WORKER_CONCURRENCY", DefaultWorkerConcurrency); err != nil {
		return Config{}, err
	}
	if cfg.Worker.LeaseTTL, err = envDuration(getenv, "ICODE_LEASE_TTL", DefaultLeaseTTL); err != nil {
		return Config{}, err
	}
	if cfg.Worker.HeartbeatInterval, err = envDuration(getenv, "ICODE_HEARTBEAT_INTERVAL", DefaultHeartbeatInterval); err != nil {
		return Config{}, err
	}
	if cfg.Worker.PollInterval, err = envDuration(getenv, "ICODE_CLAIM_POLL_INTERVAL", DefaultClaimPollInterval); err != nil {
		return Config{}, err
	}
	if cfg.Worker.ShutdownGrace, err = envDuration(getenv, "ICODE_SHUTDOWN_GRACE", DefaultShutdownGrace); err != nil {
		return Config{}, err
	}
	cfg.API.ShutdownGrace = cfg.Worker.ShutdownGrace
	if cfg.Worker.RetryBaseDelay, err = envDuration(getenv, "ICODE_RETRY_BASE_DELAY", DefaultRetryBaseDelay); err != nil {
		return Config{}, err
	}
	if cfg.Worker.RetryMaxDelay, err = envDuration(getenv, "ICODE_RETRY_MAX_DELAY", DefaultRetryMaxDelay); err != nil {
		return Config{}, err
	}
	if cfg.Model.BearerAuth, err = envBool(getenv, "ICODE_MODEL_BEARER_AUTH", false); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// ValidateDatabase reports whether configuration required by migrate is
// present.
func (c Config) ValidateDatabase() error {
	if strings.TrimSpace(c.DatabaseURL) == "" {
		return errors.New("ICODE_DATABASE_URL is required")
	}
	return nil
}

// ValidateAPI reports whether configuration required by the HTTP API server is
// present and internally consistent.
func (c Config) ValidateAPI() error {
	if err := c.ValidateDatabase(); err != nil {
		return err
	}
	if strings.TrimSpace(c.API.HTTPAddr) == "" {
		return errors.New("ICODE_HTTP_ADDR must not be empty")
	}
	if c.API.ShutdownGrace <= 0 {
		return errors.New("ICODE_SHUTDOWN_GRACE must be positive")
	}
	return nil
}

// ValidateWorker reports whether configuration required by the worker runtime
// is present and internally consistent.
func (c Config) ValidateWorker() error {
	if err := c.ValidateDatabase(); err != nil {
		return err
	}
	w := c.Worker
	if strings.TrimSpace(w.NodeID) == "" {
		return errors.New("ICODE_NODE_ID must not be empty")
	}
	if w.Concurrency < 1 || w.Concurrency > MaxWorkerConcurrency {
		return fmt.Errorf("ICODE_WORKER_CONCURRENCY must be between 1 and %d", MaxWorkerConcurrency)
	}
	if w.LeaseTTL <= 0 {
		return errors.New("ICODE_LEASE_TTL must be positive")
	}
	if w.HeartbeatInterval <= 0 {
		return errors.New("ICODE_HEARTBEAT_INTERVAL must be positive")
	}
	if w.HeartbeatInterval >= w.LeaseTTL {
		return errors.New("ICODE_HEARTBEAT_INTERVAL must be less than ICODE_LEASE_TTL")
	}
	if w.PollInterval <= 0 {
		return errors.New("ICODE_CLAIM_POLL_INTERVAL must be positive")
	}
	if w.ShutdownGrace <= 0 {
		return errors.New("ICODE_SHUTDOWN_GRACE must be positive")
	}
	if w.RetryBaseDelay <= 0 {
		return errors.New("ICODE_RETRY_BASE_DELAY must be positive")
	}
	if w.RetryMaxDelay <= 0 {
		return errors.New("ICODE_RETRY_MAX_DELAY must be positive")
	}
	if w.RetryMaxDelay < w.RetryBaseDelay {
		return errors.New("ICODE_RETRY_MAX_DELAY must not be less than ICODE_RETRY_BASE_DELAY")
	}

	switch c.Model.Provider {
	case ProviderOpenAICompatible, ProviderAnthropic:
	default:
		return fmt.Errorf("ICODE_MODEL_PROVIDER must be %q or %q", ProviderOpenAICompatible, ProviderAnthropic)
	}
	if strings.TrimSpace(c.Model.BaseURL) == "" {
		return errors.New("ICODE_MODEL_BASE_URL is required")
	}
	return nil
}

func defaultNodeID() string {
	host, err := os.Hostname()
	if err != nil || strings.TrimSpace(host) == "" {
		return "worker"
	}
	return host
}

func envString(getenv func(string) string, key, def string) string {
	if value := strings.TrimSpace(getenv(key)); value != "" {
		return value
	}
	return def
}

func envInt(getenv func(string) string, key string, def int) (int, error) {
	raw := strings.TrimSpace(getenv(key))
	if raw == "" {
		return def, nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("%s: invalid integer: %w", key, err)
	}
	return value, nil
}

func envDuration(getenv func(string) string, key string, def time.Duration) (time.Duration, error) {
	raw := strings.TrimSpace(getenv(key))
	if raw == "" {
		return def, nil
	}
	value, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("%s: invalid duration: %w", key, err)
	}
	return value, nil
}

func envBool(getenv func(string) string, key string, def bool) (bool, error) {
	raw := strings.TrimSpace(getenv(key))
	if raw == "" {
		return def, nil
	}
	value, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("%s: invalid boolean: %w", key, err)
	}
	return value, nil
}
