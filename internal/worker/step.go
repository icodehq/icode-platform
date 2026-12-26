// SPDX-License-Identifier: AGPL-3.0-or-later

package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/icodehq/icode-platform/internal/harness"
	"github.com/icodehq/icode-platform/internal/storage"
)

const (
	commitTimeout  = 5 * time.Second
	releaseTimeout = 3 * time.Second
)

var (
	errLeaseLost = errors.New("worker: lease lost")
	errShutdown  = errors.New("worker: shutdown")
)

func (r *Runner) runStep(parent context.Context, slot int, claim storage.ClaimedStep) {
	logger := r.logger.With(
		"worker_id", r.cfg.WorkerID,
		"slot", slot,
		"step_id", claim.StepID,
		"run_id", claim.RunID,
		"session_id", claim.SessionID,
		"attempt", claim.Attempt,
		"fence", claim.Fence,
	)
	logger.Info("step claimed", "kind", claim.Kind)

	execCtx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)

	stopHeartbeat := r.startHeartbeat(execCtx, claim, cancel, logger)
	defer stopHeartbeat()

	input, err := r.store.LoadStepInput(execCtx, claim)
	if err != nil {
		r.handleLoadError(execCtx, claim, err, logger)
		return
	}

	emit := func(part harness.StreamPart) {
		if r.publisher == nil {
			return
		}
		r.publisher.Publish(execCtx, StreamFrame{
			SessionID: claim.SessionID,
			RunID:     claim.RunID,
			StepID:    claim.StepID,
			Part:      part,
		})
	}

	outcome, err := r.executor.ExecuteStep(execCtx, input, emit)
	if err != nil {
		r.handleStepError(execCtx, claim, err, logger)
		return
	}

	commitCtx, commitCancel := context.WithTimeout(context.WithoutCancel(parent), commitTimeout)
	defer commitCancel()
	result, err := r.store.CommitOutcome(commitCtx, claim, outcome)
	if err != nil {
		if errors.Is(err, storage.ErrStaleLease) {
			logger.Warn("step commit rejected: lease no longer owned", "error", err)
			return
		}
		logger.Error("step commit failed", "error", err)
		r.releaseStep(claim, 0, logger)
		return
	}
	logger.Info("step committed",
		"run_status", result.RunStatus,
		"next_step_id", result.NextStepID,
		"events", len(result.EventIDs),
	)
}

func (r *Runner) handleStepError(
	execCtx context.Context,
	claim storage.ClaimedStep,
	err error,
	logger *slog.Logger,
) {
	if cause := context.Cause(execCtx); cause != nil {
		r.handleCanceled(claim, cause, err, logger)
		return
	}

	retryable := harness.IsRetryable(err)
	if retryable && claim.Attempt < claim.MaxAttempts {
		delay := r.retryDelay(claim.Attempt)
		logger.Warn("releasing step for retry",
			"error", err,
			"delay", delay.String(),
			"max_attempts", claim.MaxAttempts,
		)
		r.releaseStep(claim, delay, logger)
		return
	}

	failure := failureFromError(err)
	if retryable {
		failure.Message = fmt.Sprintf("step failed after %d attempts: %s", claim.Attempt, failure.Message)
	}
	r.commitFailure(claim, failure, logger)
}

func (r *Runner) handleLoadError(
	execCtx context.Context,
	claim storage.ClaimedStep,
	err error,
	logger *slog.Logger,
) {
	if cause := context.Cause(execCtx); cause != nil {
		r.handleCanceled(claim, cause, err, logger)
		return
	}
	logger.Error("load step input failed", "error", err)
	r.releaseStep(claim, r.retryDelay(claim.Attempt), logger)
}

func (r *Runner) handleCanceled(claim storage.ClaimedStep, cause, err error, logger *slog.Logger) {
	switch {
	case errors.Is(cause, errLeaseLost):
		logger.Warn("step abandoned: lease lost", "error", err)
	case errors.Is(cause, errShutdown):
		logger.Info("step interrupted by shutdown; releasing", "error", err)
		r.releaseStep(claim, 0, logger)
	default:
		logger.Warn("step canceled", "cause", cause, "error", err)
	}
}

func (r *Runner) commitFailure(claim storage.ClaimedStep, failure *harness.Failure, logger *slog.Logger) {
	ctx, cancel := context.WithTimeout(context.Background(), commitTimeout)
	defer cancel()
	result, err := r.store.CommitOutcome(ctx, claim, harness.StepOutcome{
		Signal:    harness.SignalFailed,
		StoppedBy: harness.StoppedByError,
		Failure:   failure,
	})
	if err != nil {
		if errors.Is(err, storage.ErrStaleLease) {
			logger.Warn("failed-step commit rejected: lease no longer owned", "error", err)
			return
		}
		logger.Error("failed-step commit failed", "error", err)
		r.releaseStep(claim, 0, logger)
		return
	}
	logger.Error("step failed",
		"code", failure.Code,
		"message", failure.Message,
		"run_status", result.RunStatus,
	)
}

func (r *Runner) releaseStep(claim storage.ClaimedStep, delay time.Duration, logger *slog.Logger) {
	ctx, cancel := context.WithTimeout(context.Background(), releaseTimeout)
	defer cancel()
	released, err := r.store.ReleaseStepAfter(ctx, claim, delay)
	if err != nil {
		logger.Error("release step failed", "error", err)
		return
	}
	if !released {
		logger.Warn("release skipped: lease no longer owned")
		return
	}
	logger.Info("step released", "delay", delay.String())
}

func (r *Runner) startHeartbeat(
	execCtx context.Context,
	claim storage.ClaimedStep,
	cancel context.CancelCauseFunc,
	logger *slog.Logger,
) func() {
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(r.cfg.HeartbeatInterval)
		defer ticker.Stop()
		lastRenewed := time.Now()
		timeout := r.heartbeatTimeout()

		for {
			select {
			case <-stop:
				return
			case <-execCtx.Done():
				return
			case <-ticker.C:
				hbCtx, hbCancel := context.WithTimeout(execCtx, timeout)
				ok, err := r.store.HeartbeatStep(hbCtx, claim, r.cfg.LeaseTTL)
				hbCancel()
				if err != nil {
					if execCtx.Err() != nil {
						return
					}
					logger.Warn("step heartbeat failed", "error", err)
					if time.Since(lastRenewed)+r.cfg.HeartbeatInterval >= r.cfg.LeaseTTL {
						cancel(errLeaseLost)
						return
					}
					continue
				}
				if !ok {
					cancel(errLeaseLost)
					return
				}
				lastRenewed = time.Now()
			}
		}
	}()
	return func() {
		close(stop)
		<-done
	}
}

func (r *Runner) heartbeatTimeout() time.Duration {
	timeout := r.cfg.LeaseTTL / 2
	if timeout <= 0 || timeout > 5*time.Second {
		timeout = 5 * time.Second
	}
	if timeout > r.cfg.LeaseTTL {
		timeout = r.cfg.LeaseTTL
	}
	return timeout
}

func (r *Runner) retryDelay(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	delay := r.cfg.RetryBaseDelay
	for i := 1; i < attempt; i++ {
		if delay >= r.cfg.RetryMaxDelay/2 {
			return r.cfg.RetryMaxDelay
		}
		delay *= 2
	}
	if delay > r.cfg.RetryMaxDelay {
		return r.cfg.RetryMaxDelay
	}
	return delay
}

func failureFromError(err error) *harness.Failure {
	var modelErr *harness.ModelError
	if errors.As(err, &modelErr) {
		code := modelErr.Code
		if code == "" {
			code = "model_error"
		}
		message := modelErr.Message
		if message == "" {
			message = modelErr.Error()
		}
		return &harness.Failure{Code: code, Message: message}
	}
	return &harness.Failure{Code: "step_error", Message: err.Error()}
}
