// SPDX-License-Identifier: AGPL-3.0-or-later

package worker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/icodehq/icode-platform/internal/harness"
	"github.com/icodehq/icode-platform/internal/storage"
)

type fakeStore struct {
	mu sync.Mutex

	claims   []storage.ClaimedStep
	claimErr error

	loadInput harness.StepInput
	loadErr   error

	heartbeatFn    func(storage.ClaimedStep) (bool, error)
	heartbeatCalls int

	commitErr   error
	commitCalls int
	commits     []commitRecord

	releaseErr error
	releaseOK  bool
	releases   []releaseRecord
}

type commitRecord struct {
	claim   storage.ClaimedStep
	outcome harness.StepOutcome
}

type releaseRecord struct {
	claim storage.ClaimedStep
	delay time.Duration
}

func newFakeStore() *fakeStore {
	return &fakeStore{releaseOK: true}
}

func (s *fakeStore) ClaimStep(_ context.Context, workerID string, _ time.Duration) (storage.ClaimedStep, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.claimErr != nil {
		return storage.ClaimedStep{}, false, s.claimErr
	}
	if len(s.claims) == 0 {
		return storage.ClaimedStep{}, false, nil
	}
	claim := s.claims[0]
	s.claims = s.claims[1:]
	claim.WorkerID = workerID
	return claim, true, nil
}

func (s *fakeStore) HeartbeatStep(_ context.Context, claim storage.ClaimedStep, _ time.Duration) (bool, error) {
	s.mu.Lock()
	s.heartbeatCalls++
	fn := s.heartbeatFn
	s.mu.Unlock()
	if fn != nil {
		return fn(claim)
	}
	return true, nil
}

func (s *fakeStore) LoadStepInput(_ context.Context, _ storage.ClaimedStep) (harness.StepInput, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.loadInput, s.loadErr
}

func (s *fakeStore) CommitOutcome(_ context.Context, claim storage.ClaimedStep, outcome harness.StepOutcome) (storage.CommitResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.commitCalls++
	if s.commitErr != nil {
		return storage.CommitResult{}, s.commitErr
	}
	s.commits = append(s.commits, commitRecord{claim: claim, outcome: outcome})
	return storage.CommitResult{RunStatus: "completed"}, nil
}

func (s *fakeStore) ReleaseStepAfter(_ context.Context, claim storage.ClaimedStep, delay time.Duration) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.releaseErr != nil {
		return false, s.releaseErr
	}
	if !s.releaseOK {
		return false, nil
	}
	s.releases = append(s.releases, releaseRecord{claim: claim, delay: delay})
	return true, nil
}

func (s *fakeStore) snapshot() ([]commitRecord, []releaseRecord) {
	s.mu.Lock()
	defer s.mu.Unlock()
	commits := append([]commitRecord(nil), s.commits...)
	releases := append([]releaseRecord(nil), s.releases...)
	return commits, releases
}

func (s *fakeStore) heartbeatCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.heartbeatCalls
}

func (s *fakeStore) commitAttempts() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.commitCalls
}

type fakeExecutor struct {
	fn func(ctx context.Context, in harness.StepInput, emit func(harness.StreamPart)) (harness.StepOutcome, error)
}

func (f fakeExecutor) ExecuteStep(
	ctx context.Context,
	in harness.StepInput,
	emit func(harness.StreamPart),
) (harness.StepOutcome, error) {
	if f.fn == nil {
		return harness.StepOutcome{Signal: harness.SignalComplete}, nil
	}
	return f.fn(ctx, in, emit)
}

func testClaim() storage.ClaimedStep {
	return storage.ClaimedStep{
		StepID:      "step-1",
		RunID:       "run-1",
		SessionID:   "session-1",
		Kind:        harness.StepModelCall,
		Fence:       1,
		Attempt:     1,
		MaxAttempts: 3,
	}
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func testRunner(t *testing.T, cfg Config, store Store, executor StepExecutor, publisher StreamPublisher) *Runner {
	t.Helper()
	if cfg.WorkerID == "" {
		cfg.WorkerID = "worker-1"
	}
	runner, err := New(cfg, Deps{
		Store:     store,
		Executor:  executor,
		Publisher: publisher,
		Logger:    discardLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return runner
}

func TestConfigDefaultsAndValidation(t *testing.T) {
	cfg, err := (Config{WorkerID: "worker-1"}).withDefaults()
	if err != nil {
		t.Fatalf("withDefaults: %v", err)
	}
	if cfg.Concurrency != DefaultConcurrency || cfg.LeaseTTL != DefaultLeaseTTL ||
		cfg.HeartbeatInterval != DefaultHeartbeatInterval || cfg.PollInterval != DefaultPollInterval ||
		cfg.ShutdownGrace != DefaultShutdownGrace || cfg.RetryBaseDelay != DefaultRetryBaseDelay ||
		cfg.RetryMaxDelay != DefaultRetryMaxDelay {
		t.Fatalf("defaults = %+v", cfg)
	}

	invalid := []Config{
		{},
		{WorkerID: "w", Concurrency: -1},
		{WorkerID: "w", Concurrency: MaxConcurrency + 1},
		{WorkerID: "w", LeaseTTL: time.Second, HeartbeatInterval: time.Second},
		{WorkerID: "w", RetryBaseDelay: 2 * time.Second, RetryMaxDelay: time.Second},
	}
	for i, cfg := range invalid {
		if _, err := cfg.withDefaults(); err == nil {
			t.Errorf("case %d: expected validation error for %+v", i, cfg)
		}
	}
}

func TestNewRequiresDependencies(t *testing.T) {
	executor := fakeExecutor{}
	if _, err := New(Config{WorkerID: "w"}, Deps{Executor: executor}); err == nil {
		t.Fatal("expected error with nil store")
	}
	if _, err := New(Config{WorkerID: "w"}, Deps{Store: newFakeStore()}); err == nil {
		t.Fatal("expected error with nil executor")
	}
}

func TestRunStepCommitsSuccessAndPublishesParts(t *testing.T) {
	store := newFakeStore()
	claim := testClaim()
	store.loadInput = harness.StepInput{Step: harness.Step{ID: claim.StepID, Kind: harness.StepModelCall}}

	var frames []StreamFrame
	pub := PublisherFunc(func(_ context.Context, frame StreamFrame) {
		frames = append(frames, frame)
	})
	executor := fakeExecutor{fn: func(_ context.Context, in harness.StepInput, emit func(harness.StreamPart)) (harness.StepOutcome, error) {
		if in.Step.ID != claim.StepID {
			t.Errorf("input step id = %q, want %q", in.Step.ID, claim.StepID)
		}
		emit(harness.StreamPart{Type: harness.StreamTextDelta, Text: "hi"})
		return harness.StepOutcome{Signal: harness.SignalComplete}, nil
	}}

	runner := testRunner(t, Config{}, store, executor, pub)
	runner.runStep(context.Background(), 0, claim)

	commits, releases := store.snapshot()
	if len(commits) != 1 || len(releases) != 0 {
		t.Fatalf("commits=%d releases=%d, want 1/0", len(commits), len(releases))
	}
	if commits[0].outcome.Signal != harness.SignalComplete {
		t.Errorf("outcome signal = %q", commits[0].outcome.Signal)
	}
	if len(frames) != 1 {
		t.Fatalf("frames = %+v, want 1", frames)
	}
	frame := frames[0]
	if frame.SessionID != claim.SessionID || frame.RunID != claim.RunID || frame.StepID != claim.StepID {
		t.Errorf("frame identifiers = %+v", frame)
	}
	if frame.Part.Type != harness.StreamTextDelta || frame.Part.Text != "hi" {
		t.Errorf("frame part = %+v", frame.Part)
	}
}

func TestRunStepRetryableErrorReleasesWithBackoff(t *testing.T) {
	cases := []struct {
		attempt int
		want    time.Duration
	}{
		{attempt: 1, want: 10 * time.Millisecond},
		{attempt: 2, want: 20 * time.Millisecond},
		{attempt: 5, want: 100 * time.Millisecond},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("attempt_%d", tc.attempt), func(t *testing.T) {
			store := newFakeStore()
			claim := testClaim()
			claim.Attempt = tc.attempt
			claim.MaxAttempts = 10
			executor := fakeExecutor{fn: func(context.Context, harness.StepInput, func(harness.StreamPart)) (harness.StepOutcome, error) {
				return harness.StepOutcome{}, &harness.ModelError{
					Code:      "rate_limit_exceeded",
					Message:   "slow down",
					Retryable: true,
				}
			}}
			runner := testRunner(t, Config{
				RetryBaseDelay: 10 * time.Millisecond,
				RetryMaxDelay:  100 * time.Millisecond,
			}, store, executor, nil)
			runner.runStep(context.Background(), 0, claim)

			commits, releases := store.snapshot()
			if len(commits) != 0 {
				t.Errorf("commits = %d, want 0", len(commits))
			}
			if len(releases) != 1 {
				t.Fatalf("releases = %d, want 1", len(releases))
			}
			if releases[0].delay != tc.want {
				t.Errorf("release delay = %v, want %v", releases[0].delay, tc.want)
			}
			if releases[0].claim.StepID != claim.StepID {
				t.Errorf("released step = %q, want %q", releases[0].claim.StepID, claim.StepID)
			}
		})
	}
}

func TestRunStepExhaustedAttemptsCommitsFailure(t *testing.T) {
	store := newFakeStore()
	claim := testClaim()
	claim.Attempt = 3
	claim.MaxAttempts = 3
	executor := fakeExecutor{fn: func(context.Context, harness.StepInput, func(harness.StreamPart)) (harness.StepOutcome, error) {
		return harness.StepOutcome{}, &harness.ModelError{
			Code:      "rate_limit_exceeded",
			Message:   "slow down",
			Retryable: true,
		}
	}}
	runner := testRunner(t, Config{}, store, executor, nil)
	runner.runStep(context.Background(), 0, claim)

	commits, releases := store.snapshot()
	if len(releases) != 0 {
		t.Fatalf("releases = %d, want 0", len(releases))
	}
	if len(commits) != 1 {
		t.Fatalf("commits = %d, want 1", len(commits))
	}
	outcome := commits[0].outcome
	if outcome.Signal != harness.SignalFailed || outcome.Failure == nil {
		t.Fatalf("outcome = %+v", outcome)
	}
	if outcome.Failure.Code != "rate_limit_exceeded" {
		t.Errorf("failure code = %q", outcome.Failure.Code)
	}
	if !strings.Contains(outcome.Failure.Message, "after 3 attempts") || !strings.Contains(outcome.Failure.Message, "slow down") {
		t.Errorf("failure message = %q", outcome.Failure.Message)
	}
}

func TestRunStepNonRetryableErrorCommitsFailure(t *testing.T) {
	store := newFakeStore()
	executor := fakeExecutor{fn: func(context.Context, harness.StepInput, func(harness.StreamPart)) (harness.StepOutcome, error) {
		return harness.StepOutcome{}, &harness.ModelError{
			Code:      "invalid_api_key",
			Message:   "bad key",
			Retryable: false,
		}
	}}
	runner := testRunner(t, Config{}, store, executor, nil)
	runner.runStep(context.Background(), 0, testClaim())

	commits, releases := store.snapshot()
	if len(releases) != 0 {
		t.Fatalf("releases = %d, want 0", len(releases))
	}
	if len(commits) != 1 {
		t.Fatalf("commits = %d, want 1", len(commits))
	}
	if commits[0].outcome.Signal != harness.SignalFailed || commits[0].outcome.Failure == nil {
		t.Fatalf("outcome = %+v", commits[0].outcome)
	}
	if commits[0].outcome.Failure.Code != "invalid_api_key" || commits[0].outcome.Failure.Message != "bad key" {
		t.Errorf("failure = %+v", commits[0].outcome.Failure)
	}
}

func TestRunStepConversationErrorUsesStepErrorCode(t *testing.T) {
	store := newFakeStore()
	executor := fakeExecutor{fn: func(context.Context, harness.StepInput, func(harness.StreamPart)) (harness.StepOutcome, error) {
		return harness.StepOutcome{}, errors.New("broken payload")
	}}
	runner := testRunner(t, Config{}, store, executor, nil)
	runner.runStep(context.Background(), 0, testClaim())

	commits, _ := store.snapshot()
	if len(commits) != 1 || commits[0].outcome.Failure == nil {
		t.Fatalf("commits = %+v", commits)
	}
	if commits[0].outcome.Failure.Code != "step_error" || commits[0].outcome.Failure.Message != "broken payload" {
		t.Errorf("failure = %+v", commits[0].outcome.Failure)
	}
}

func TestRunStepLoadErrorReleasesWithoutFailingRun(t *testing.T) {
	store := newFakeStore()
	store.loadErr = errors.New("database unavailable")
	executed := false
	executor := fakeExecutor{fn: func(context.Context, harness.StepInput, func(harness.StreamPart)) (harness.StepOutcome, error) {
		executed = true
		return harness.StepOutcome{Signal: harness.SignalComplete}, nil
	}}
	runner := testRunner(t, Config{RetryBaseDelay: 5 * time.Millisecond}, store, executor, nil)
	runner.runStep(context.Background(), 0, testClaim())

	if executed {
		t.Fatal("executor must not run when loading input fails")
	}
	commits, releases := store.snapshot()
	if len(commits) != 0 {
		t.Fatalf("commits = %d, want 0", len(commits))
	}
	if len(releases) != 1 || releases[0].delay != 5*time.Millisecond {
		t.Fatalf("releases = %+v", releases)
	}
}

func TestRunStepLeaseLostCancelsAndDoesNotCommitOrRelease(t *testing.T) {
	store := newFakeStore()
	store.heartbeatFn = func(storage.ClaimedStep) (bool, error) {
		return false, nil
	}
	started := make(chan struct{})
	executor := fakeExecutor{fn: func(ctx context.Context, _ harness.StepInput, _ func(harness.StreamPart)) (harness.StepOutcome, error) {
		close(started)
		<-ctx.Done()
		return harness.StepOutcome{}, ctx.Err()
	}}
	runner := testRunner(t, Config{
		LeaseTTL:          200 * time.Millisecond,
		HeartbeatInterval: 10 * time.Millisecond,
	}, store, executor, nil)

	done := make(chan struct{})
	go func() {
		runner.runStep(context.Background(), 0, testClaim())
		close(done)
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("executor did not start")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("runStep did not return after lease loss")
	}

	commits, releases := store.snapshot()
	if len(commits) != 0 || len(releases) != 0 {
		t.Fatalf("commits=%d releases=%d, want 0/0", len(commits), len(releases))
	}
	if store.heartbeatCount() == 0 {
		t.Fatal("heartbeat was never called")
	}
}

func TestRunStepHeartbeatErrorsCancelAtLeaseDeadline(t *testing.T) {
	store := newFakeStore()
	store.heartbeatFn = func(storage.ClaimedStep) (bool, error) {
		return false, errors.New("database unavailable")
	}
	started := make(chan struct{})
	executor := fakeExecutor{fn: func(ctx context.Context, _ harness.StepInput, _ func(harness.StreamPart)) (harness.StepOutcome, error) {
		close(started)
		<-ctx.Done()
		return harness.StepOutcome{}, ctx.Err()
	}}
	runner := testRunner(t, Config{
		LeaseTTL:          80 * time.Millisecond,
		HeartbeatInterval: 10 * time.Millisecond,
	}, store, executor, nil)

	done := make(chan struct{})
	go func() {
		runner.runStep(context.Background(), 0, testClaim())
		close(done)
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("executor did not start")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("runStep did not cancel after local lease deadline")
	}
	commits, releases := store.snapshot()
	if len(commits) != 0 || len(releases) != 0 {
		t.Fatalf("commits=%d releases=%d, want 0/0", len(commits), len(releases))
	}
}

func TestRunStepCommitStaleLeaseDrops(t *testing.T) {
	store := newFakeStore()
	store.commitErr = storage.ErrStaleLease
	executor := fakeExecutor{fn: func(context.Context, harness.StepInput, func(harness.StreamPart)) (harness.StepOutcome, error) {
		return harness.StepOutcome{Signal: harness.SignalComplete}, nil
	}}
	runner := testRunner(t, Config{}, store, executor, nil)
	runner.runStep(context.Background(), 0, testClaim())

	if store.commitAttempts() != 1 {
		t.Fatalf("commit attempts = %d, want 1", store.commitAttempts())
	}
	_, releases := store.snapshot()
	if len(releases) != 0 {
		t.Fatalf("releases = %d, want 0", len(releases))
	}
}

func TestRunStepCommitErrorAttemptsRelease(t *testing.T) {
	store := newFakeStore()
	store.commitErr = errors.New("database unavailable")
	executor := fakeExecutor{fn: func(context.Context, harness.StepInput, func(harness.StreamPart)) (harness.StepOutcome, error) {
		return harness.StepOutcome{Signal: harness.SignalComplete}, nil
	}}
	runner := testRunner(t, Config{}, store, executor, nil)
	runner.runStep(context.Background(), 0, testClaim())

	_, releases := store.snapshot()
	if len(releases) != 1 || releases[0].delay != 0 {
		t.Fatalf("releases = %+v, want one immediate release", releases)
	}
}

func TestRunGracefulShutdownReleasesAfterGrace(t *testing.T) {
	store := newFakeStore()
	store.claims = []storage.ClaimedStep{testClaim()}
	started := make(chan struct{})
	executor := fakeExecutor{fn: func(ctx context.Context, _ harness.StepInput, _ func(harness.StreamPart)) (harness.StepOutcome, error) {
		close(started)
		<-ctx.Done()
		return harness.StepOutcome{}, ctx.Err()
	}}
	runner := testRunner(t, Config{
		Concurrency:       1,
		LeaseTTL:          200 * time.Millisecond,
		HeartbeatInterval: 20 * time.Millisecond,
		PollInterval:      5 * time.Millisecond,
		ShutdownGrace:     20 * time.Millisecond,
	}, store, executor, nil)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runner.Run(ctx)
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("executor did not start")
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run did not stop after grace")
	}

	commits, releases := store.snapshot()
	if len(commits) != 0 {
		t.Fatalf("commits = %d, want 0", len(commits))
	}
	if len(releases) != 1 || releases[0].delay != 0 {
		t.Fatalf("releases = %+v, want one immediate release", releases)
	}
}

func TestRunGracefulShutdownAllowsCommitWithinGrace(t *testing.T) {
	store := newFakeStore()
	store.claims = []storage.ClaimedStep{testClaim()}
	started := make(chan struct{})
	finish := make(chan struct{})
	executor := fakeExecutor{fn: func(context.Context, harness.StepInput, func(harness.StreamPart)) (harness.StepOutcome, error) {
		close(started)
		<-finish
		return harness.StepOutcome{Signal: harness.SignalComplete}, nil
	}}
	runner := testRunner(t, Config{
		Concurrency:       1,
		LeaseTTL:          200 * time.Millisecond,
		HeartbeatInterval: 20 * time.Millisecond,
		PollInterval:      5 * time.Millisecond,
		ShutdownGrace:     500 * time.Millisecond,
	}, store, executor, nil)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runner.Run(ctx)
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("executor did not start")
	}
	cancel()
	close(finish)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run did not finish")
	}

	commits, releases := store.snapshot()
	if len(releases) != 0 {
		t.Fatalf("releases = %d, want 0", len(releases))
	}
	if len(commits) != 1 || commits[0].outcome.Signal != harness.SignalComplete {
		t.Fatalf("commits = %+v, want one completed commit", commits)
	}
}

func TestRunUsesConcurrentSlots(t *testing.T) {
	const (
		total       = 8
		concurrency = 4
	)
	store := newFakeStore()
	for i := 0; i < total; i++ {
		claim := testClaim()
		claim.StepID = fmt.Sprintf("step-%d", i)
		store.claims = append(store.claims, claim)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var (
		mu        sync.Mutex
		active    int
		maxActive int
		completed int
	)
	executor := fakeExecutor{fn: func(context.Context, harness.StepInput, func(harness.StreamPart)) (harness.StepOutcome, error) {
		mu.Lock()
		active++
		if active > maxActive {
			maxActive = active
		}
		mu.Unlock()

		time.Sleep(20 * time.Millisecond)

		mu.Lock()
		active--
		completed++
		if completed == total {
			cancel()
		}
		mu.Unlock()
		return harness.StepOutcome{Signal: harness.SignalComplete}, nil
	}}

	runner := testRunner(t, Config{
		Concurrency:       concurrency,
		LeaseTTL:          time.Second,
		HeartbeatInterval: 100 * time.Millisecond,
		PollInterval:      2 * time.Millisecond,
		ShutdownGrace:     500 * time.Millisecond,
	}, store, executor, nil)

	done := make(chan error, 1)
	go func() {
		done <- runner.Run(ctx)
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not stop")
	}

	commits, _ := store.snapshot()
	if len(commits) != total {
		t.Fatalf("commits = %d, want %d", len(commits), total)
	}
	if maxActive > concurrency {
		t.Fatalf("max active = %d, exceeds concurrency %d", maxActive, concurrency)
	}
	if maxActive < 2 {
		t.Fatalf("max active = %d, expected concurrent execution", maxActive)
	}
}

func TestPublisherFuncNilIsSafe(t *testing.T) {
	var fn PublisherFunc
	fn.Publish(context.Background(), StreamFrame{})
}
