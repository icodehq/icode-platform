// SPDX-License-Identifier: AGPL-3.0-or-later

// Package cli implements the icoded command-line subcommands.
package cli

import (
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/icodehq/icode-platform/internal/api"
	"github.com/icodehq/icode-platform/internal/buildinfo"
	"github.com/icodehq/icode-platform/internal/config"
	"github.com/icodehq/icode-platform/internal/harness"
	"github.com/icodehq/icode-platform/internal/logging"
	"github.com/icodehq/icode-platform/internal/model"
	"github.com/icodehq/icode-platform/internal/storage"
	"github.com/icodehq/icode-platform/internal/worker"
)

const usage = `Usage: icoded <command>

Commands:
  migrate      Apply database migrations
  worker       Run the worker runtime
  api          Run the HTTP/SSE API server
  maintenance  Run maintenance loops (not implemented yet)
  version      Print build information
  help         Show this help
`

// Run dispatches one icoded subcommand and returns the process exit code.
// Signal handling and process exit belong to the caller.
func Run(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	if getenv == nil {
		getenv = os.Getenv
	}
	if stdout == nil {
		stdout = io.Discard
	}
	if stderr == nil {
		stderr = io.Discard
	}
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return 2
	}

	switch args[0] {
	case "help", "-h", "--help":
		fmt.Fprint(stdout, usage)
		return 0
	case "version":
		fmt.Fprintln(stdout, buildinfo.String())
		return 0
	case "migrate":
		return runMigrate(ctx, getenv, stdout, stderr)
	case "worker":
		return runWorker(ctx, getenv, stderr)
	case "api":
		return runAPI(ctx, getenv, stderr)
	case "maintenance":
		fmt.Fprintf(stderr, "icoded %s: not implemented yet\n", args[0])
		return 1
	default:
		fmt.Fprintf(stderr, "icoded: unknown command %q\n\n%s", args[0], usage)
		return 2
	}
}

func runMigrate(ctx context.Context, getenv func(string) string, stdout, stderr io.Writer) int {
	cfg, err := config.Load(getenv)
	if err != nil {
		return fail(stderr, "migrate", err)
	}
	if err := cfg.ValidateDatabase(); err != nil {
		return fail(stderr, "migrate", err)
	}
	if err := storage.Migrate(ctx, cfg.DatabaseURL); err != nil {
		return fail(stderr, "migrate", err)
	}
	fmt.Fprintln(stdout, "migrations applied")
	return 0
}

func runWorker(ctx context.Context, getenv func(string) string, stderr io.Writer) int {
	cfg, err := config.Load(getenv)
	if err != nil {
		return fail(stderr, "worker", err)
	}
	if err := cfg.ValidateWorker(); err != nil {
		return fail(stderr, "worker", err)
	}
	logger, err := logging.New(stderr, cfg.Log.Level, cfg.Log.Format)
	if err != nil {
		return fail(stderr, "worker", err)
	}
	store, err := storage.Open(ctx, cfg.DatabaseURL)
	if err != nil {
		return fail(stderr, "worker", err)
	}
	defer store.Close()

	gateway, err := buildModelGateway(cfg.Model)
	if err != nil {
		return fail(stderr, "worker", err)
	}
	executor := harness.New(gateway, emptyToolbox{})

	runner, err := worker.New(worker.Config{
		WorkerID:          newWorkerID(cfg.Worker.NodeID),
		Concurrency:       cfg.Worker.Concurrency,
		LeaseTTL:          cfg.Worker.LeaseTTL,
		HeartbeatInterval: cfg.Worker.HeartbeatInterval,
		PollInterval:      cfg.Worker.PollInterval,
		ShutdownGrace:     cfg.Worker.ShutdownGrace,
		RetryBaseDelay:    cfg.Worker.RetryBaseDelay,
		RetryMaxDelay:     cfg.Worker.RetryMaxDelay,
	}, worker.Deps{
		Store:    store,
		Executor: executor,
		Logger:   logger,
	})
	if err != nil {
		return fail(stderr, "worker", err)
	}
	if err := runner.Run(ctx); err != nil {
		return fail(stderr, "worker", err)
	}
	return 0
}

func runAPI(ctx context.Context, getenv func(string) string, stderr io.Writer) int {
	cfg, err := config.Load(getenv)
	if err != nil {
		return fail(stderr, "api", err)
	}
	if err := cfg.ValidateAPI(); err != nil {
		return fail(stderr, "api", err)
	}
	logger, err := logging.New(stderr, cfg.Log.Level, cfg.Log.Format)
	if err != nil {
		return fail(stderr, "api", err)
	}
	store, err := storage.Open(ctx, cfg.DatabaseURL)
	if err != nil {
		return fail(stderr, "api", err)
	}
	defer store.Close()

	hub := api.NewWakeupHub()
	listener := api.NewListener(cfg.DatabaseURL, hub, logger)
	server, err := api.New(api.Config{
		ShutdownGrace: cfg.API.ShutdownGrace,
	}, api.Deps{
		Store:    store,
		Logger:   logger,
		Hub:      hub,
		Listener: listener,
	})
	if err != nil {
		return fail(stderr, "api", err)
	}
	if err := server.Run(ctx, cfg.API.HTTPAddr); err != nil {
		return fail(stderr, "api", err)
	}
	return 0
}

func fail(stderr io.Writer, command string, err error) int {
	fmt.Fprintf(stderr, "icoded %s: %v\n", command, err)
	return 1
}

func buildModelGateway(cfg config.ModelConfig) (harness.ModelGateway, error) {
	switch cfg.Provider {
	case "", config.ProviderOpenAICompatible:
		return model.NewOpenAICompatible(cfg.BaseURL, cfg.APIKey)
	case config.ProviderAnthropic:
		var opts []model.Option
		if cfg.AnthropicVersion != "" {
			opts = append(opts, model.WithAnthropicVersion(cfg.AnthropicVersion))
		}
		if cfg.BearerAuth {
			opts = append(opts, model.WithBearerAuth())
		}
		return model.NewAnthropic(cfg.BaseURL, cfg.APIKey, opts...)
	default:
		return nil, fmt.Errorf("unsupported model provider %q", cfg.Provider)
	}
}

func newWorkerID(nodeID string) string {
	nodeID = strings.TrimSpace(nodeID)
	if nodeID == "" {
		nodeID = "worker"
	}
	var suffix [4]byte
	if _, err := rand.Read(suffix[:]); err == nil {
		return fmt.Sprintf("%s-%d-%x", nodeID, os.Getpid(), suffix)
	}
	return fmt.Sprintf("%s-%d", nodeID, os.Getpid())
}

// emptyToolbox is the P1 tool layer: no tools are exposed until the sandbox
// and tool layer land.
type emptyToolbox struct{}

func (emptyToolbox) Definitions(context.Context, harness.ToolEnv) ([]harness.ToolDefinition, error) {
	return nil, nil
}

func (emptyToolbox) Authorize(context.Context, harness.ToolEnv, harness.ToolCall) (harness.Authorization, error) {
	return harness.Authorization{
		Kind:   harness.AuthorizationDeny,
		Reason: "tools are not enabled in this worker",
	}, nil
}

func (emptyToolbox) Execute(
	context.Context,
	harness.ToolEnv,
	harness.ToolCall,
	func(harness.StreamPart),
) (harness.ToolResult, error) {
	return harness.ToolResult{
		Status: harness.ToolResultDenied,
		Error:  "tools are not enabled in this worker",
	}, nil
}
