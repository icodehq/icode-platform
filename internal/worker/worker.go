// SPDX-License-Identifier: AGPL-3.0-or-later

// Package worker implements the stateless worker runtime that drains durable
// steps from the execution store. It owns concurrency, leases, retries, and
// process shutdown; the harness owns step semantics and storage owns
// persistence.
package worker

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/icodehq/icode-platform/internal/harness"
	"github.com/icodehq/icode-platform/internal/storage"
)

const (
	// DefaultConcurrency is the default number of concurrent step slots.
	DefaultConcurrency = 4
	// MaxConcurrency bounds the configurable number of step slots.
	MaxConcurrency = 64
	// DefaultLeaseTTL is the default duration of a step lease.
	DefaultLeaseTTL = 30 * time.Second
	// DefaultHeartbeatInterval is the default lease renewal interval.
	DefaultHeartbeatInterval = 10 * time.Second
	// DefaultPollInterval is the default delay when no step is available.
	DefaultPollInterval = time.Second
	// DefaultShutdownGrace is the default drain window for in-flight steps.
	DefaultShutdownGrace = 10 * time.Second
	// DefaultRetryBaseDelay is the default first retry delay.
	DefaultRetryBaseDelay = time.Second
	// DefaultRetryMaxDelay caps exponential retry backoff.
	DefaultRetryMaxDelay = 30 * time.Second

	maxClaimErrorBackoff = 30 * time.Second
)

// Store is the execution-store surface needed by the worker runtime.
type Store interface {
	ClaimStep(ctx context.Context, workerID string, leaseTTL time.Duration) (storage.ClaimedStep, bool, error)
	HeartbeatStep(ctx context.Context, claim storage.ClaimedStep, leaseTTL time.Duration) (bool, error)
	LoadStepInput(ctx context.Context, claim storage.ClaimedStep) (harness.StepInput, error)
	CommitOutcome(ctx context.Context, claim storage.ClaimedStep, outcome harness.StepOutcome) (storage.CommitResult, error)
	ReleaseStepAfter(ctx context.Context, claim storage.ClaimedStep, delay time.Duration) (bool, error)
}

// StepExecutor is implemented by harness.Harness.
type StepExecutor interface {
	ExecuteStep(ctx context.Context, in harness.StepInput, emit func(harness.StreamPart)) (harness.StepOutcome, error)
}

// Config configures a worker runtime. Zero values receive defaults.
type Config struct {
	WorkerID          string
	Concurrency       int
	LeaseTTL          time.Duration
	HeartbeatInterval time.Duration
	PollInterval      time.Duration
	ShutdownGrace     time.Duration
	RetryBaseDelay    time.Duration
	RetryMaxDelay     time.Duration
}

func (c Config) withDefaults() (Config, error) {
	if c.WorkerID == "" {
		return Config{}, errors.New("worker ID is required")
	}
	if c.Concurrency == 0 {
		c.Concurrency = DefaultConcurrency
	}
	if c.Concurrency < 1 || c.Concurrency > MaxConcurrency {
		return Config{}, errors.New("worker concurrency must be between 1 and 64")
	}
	if c.LeaseTTL == 0 {
		c.LeaseTTL = DefaultLeaseTTL
	}
	if c.LeaseTTL < 0 {
		return Config{}, errors.New("lease TTL must be positive")
	}
	if c.HeartbeatInterval == 0 {
		c.HeartbeatInterval = DefaultHeartbeatInterval
	}
	if c.HeartbeatInterval < 0 {
		return Config{}, errors.New("heartbeat interval must be positive")
	}
	if c.HeartbeatInterval >= c.LeaseTTL {
		return Config{}, errors.New("heartbeat interval must be less than lease TTL")
	}
	if c.PollInterval == 0 {
		c.PollInterval = DefaultPollInterval
	}
	if c.PollInterval < 0 {
		return Config{}, errors.New("poll interval must be positive")
	}
	if c.ShutdownGrace == 0 {
		c.ShutdownGrace = DefaultShutdownGrace
	}
	if c.ShutdownGrace < 0 {
		return Config{}, errors.New("shutdown grace must be positive")
	}
	if c.RetryBaseDelay == 0 {
		c.RetryBaseDelay = DefaultRetryBaseDelay
	}
	if c.RetryBaseDelay < 0 {
		return Config{}, errors.New("retry base delay must be positive")
	}
	if c.RetryMaxDelay == 0 {
		c.RetryMaxDelay = DefaultRetryMaxDelay
	}
	if c.RetryMaxDelay < 0 {
		return Config{}, errors.New("retry max delay must be positive")
	}
	if c.RetryMaxDelay < c.RetryBaseDelay {
		return Config{}, errors.New("retry max delay must not be less than retry base delay")
	}
	return c, nil
}

// Deps are the runtime dependencies supplied by the process entrypoint.
type Deps struct {
	Store     Store
	Executor  StepExecutor
	Publisher StreamPublisher
	Logger    *slog.Logger
}

// Runner executes durable steps with a fixed number of concurrent slots.
type Runner struct {
	cfg       Config
	store     Store
	executor  StepExecutor
	publisher StreamPublisher
	logger    *slog.Logger
}

// New constructs a worker runner. A nil publisher is treated as a no-op.
func New(cfg Config, deps Deps) (*Runner, error) {
	if deps.Store == nil {
		return nil, errors.New("worker store is required")
	}
	if deps.Executor == nil {
		return nil, errors.New("worker executor is required")
	}
	normalized, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	logger := deps.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Runner{
		cfg:       normalized,
		store:     deps.Store,
		executor:  deps.Executor,
		publisher: deps.Publisher,
		logger:    logger,
	}, nil
}

// Run starts the slot loops and blocks until ctx is canceled. Cancellation
// begins a graceful drain: claim new work stops immediately, in-flight steps
// get ShutdownGrace to finish and commit, and remaining steps are released.
func (r *Runner) Run(ctx context.Context) error {
	if r == nil {
		return errors.New("worker is nil")
	}
	r.logger.Info("worker starting",
		"worker_id", r.cfg.WorkerID,
		"concurrency", r.cfg.Concurrency,
		"lease_ttl", r.cfg.LeaseTTL.String(),
	)

	execBase, cancelExec := context.WithCancelCause(context.WithoutCancel(ctx))
	defer cancelExec(nil)

	var wg sync.WaitGroup
	for slot := 0; slot < r.cfg.Concurrency; slot++ {
		wg.Add(1)
		go func(slot int) {
			defer wg.Done()
			r.runSlot(ctx, execBase, slot)
		}(slot)
	}

	<-ctx.Done()
	r.logger.Info("worker draining",
		"worker_id", r.cfg.WorkerID,
		"grace", r.cfg.ShutdownGrace.String(),
	)

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	timer := time.NewTimer(r.cfg.ShutdownGrace)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		cancelExec(errShutdown)
		<-done
	}
	r.logger.Info("worker stopped", "worker_id", r.cfg.WorkerID)
	return nil
}

func (r *Runner) runSlot(claimCtx, execBase context.Context, slot int) {
	wait := r.cfg.PollInterval
	for {
		if claimCtx.Err() != nil {
			return
		}
		claim, ok, err := r.store.ClaimStep(claimCtx, r.cfg.WorkerID, r.cfg.LeaseTTL)
		if err != nil {
			if claimCtx.Err() != nil {
				return
			}
			r.logger.Error("claim step failed",
				"worker_id", r.cfg.WorkerID,
				"slot", slot,
				"error", err,
				"retry_in", wait.String(),
			)
			if !sleepCtx(claimCtx, wait) {
				return
			}
			wait = nextClaimBackoff(wait)
			continue
		}
		wait = r.cfg.PollInterval
		if !ok {
			if !sleepCtx(claimCtx, r.cfg.PollInterval) {
				return
			}
			continue
		}
		if claimCtx.Err() != nil {
			// Shutdown started after the claim succeeded; give the step back.
			r.releaseStep(claim, 0, r.logger.With(
				"worker_id", r.cfg.WorkerID,
				"slot", slot,
				"step_id", claim.StepID,
				"run_id", claim.RunID,
				"session_id", claim.SessionID,
			))
			return
		}
		r.runStep(execBase, slot, claim)
	}
}

func nextClaimBackoff(current time.Duration) time.Duration {
	if current <= 0 {
		current = DefaultPollInterval
	}
	next := current * 2
	if next <= current || next > maxClaimErrorBackoff {
		return maxClaimErrorBackoff
	}
	return next
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
