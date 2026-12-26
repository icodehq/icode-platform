// SPDX-License-Identifier: AGPL-3.0-or-later

package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/icodehq/icode-platform/internal/events"
	"github.com/icodehq/icode-platform/internal/harness"
)

const testDatabaseEnv = "ICODE_TEST_DATABASE_URL"

var (
	testMigrateOnce sync.Once
	testMigrateErr  error
)

func testStore(t *testing.T) (*Store, context.Context) {
	t.Helper()
	dsn := os.Getenv(testDatabaseEnv)
	if dsn == "" {
		t.Skipf("%s is not set; skipping PostgreSQL integration test", testDatabaseEnv)
	}
	ctx := context.Background()
	testMigrateOnce.Do(func() {
		testMigrateErr = Migrate(ctx, dsn)
	})
	if testMigrateErr != nil {
		t.Fatalf("migrate test database: %v", testMigrateErr)
	}
	st, err := Open(ctx, dsn)
	if err != nil {
		t.Fatalf("open test store: %v", err)
	}
	t.Cleanup(st.Close)
	if _, err := st.pool.Exec(ctx,
		`TRUNCATE TABLE approvals, outbox, events, steps, runs, sessions, agents RESTART IDENTITY CASCADE`,
	); err != nil {
		t.Fatalf("truncate test tables: %v", err)
	}
	return st, ctx
}

func testAgentConfig() harness.AgentConfig {
	return harness.AgentConfig{
		Instructions: "You are a test agent.",
		Model:        harness.ModelConfig{Provider: "ollama", Model: "test-model"},
		StopWhen:     harness.StopPolicy{MaxSteps: 10, MaxToolCalls: 10},
	}
}

func testInput(text string) harness.AgentInputPayload {
	return harness.AgentInputPayload{
		Kind:    harness.AgentInputKindMessage,
		Content: []harness.ContentBlock{{Type: harness.ContentTypeText, Text: text}},
	}
}

func seedSession(t *testing.T, st *Store, ctx context.Context) (Agent, Session) {
	t.Helper()
	agent, err := st.CreateAgent(ctx, "test agent", testAgentConfig())
	if err != nil {
		t.Fatalf("CreateAgent: %v", err)
	}
	session, err := st.CreateSession(ctx, agent.ID, "test session")
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	return agent, session
}

func TestSubmitInputAndIdempotency(t *testing.T) {
	st, ctx := testStore(t)
	_, session := seedSession(t, st, ctx)

	first, err := st.SubmitInput(ctx, session.ID, testInput("hello"), "idem-1")
	if err != nil {
		t.Fatalf("SubmitInput: %v", err)
	}
	if first.Deduplicated {
		t.Fatal("first submit marked deduplicated")
	}
	if first.Event.Sequence != 1 || first.Event.Kind != events.KindAgentInput {
		t.Fatalf("event = %+v", first.Event)
	}
	if first.RunID == "" || first.StepID == "" {
		t.Fatalf("run/step missing: %+v", first)
	}
	if first.Event.RunID != first.RunID {
		t.Fatalf("event run id = %q, want %q", first.Event.RunID, first.RunID)
	}

	var nextSeq int64
	if err := st.pool.QueryRow(ctx, `SELECT next_sequence FROM sessions WHERE id = $1::uuid`, session.ID).Scan(&nextSeq); err != nil {
		t.Fatalf("query next_sequence: %v", err)
	}
	if nextSeq != 2 {
		t.Fatalf("next_sequence = %d, want 2", nextSeq)
	}

	// Retry with the same idempotency key must return the original event and
	// create no new rows.
	second, err := st.SubmitInput(ctx, session.ID, testInput("hello again"), "idem-1")
	if err != nil {
		t.Fatalf("SubmitInput retry: %v", err)
	}
	if !second.Deduplicated || second.Event.ID != first.Event.ID || second.Event.Sequence != first.Event.Sequence {
		t.Fatalf("retry result = %+v, want original event", second)
	}

	// A new input while the run is queued is appended to the same run without
	// creating another step.
	third, err := st.SubmitInput(ctx, session.ID, testInput("second message"), "idem-2")
	if err != nil {
		t.Fatalf("SubmitInput second: %v", err)
	}
	if third.Deduplicated || third.Event.Sequence != 2 || third.RunID != first.RunID {
		t.Fatalf("third result = %+v", third)
	}

	var (
		runs    int
		steps   int
		eventsN int
	)
	if err := st.pool.QueryRow(ctx, `SELECT count(*) FROM runs`).Scan(&runs); err != nil {
		t.Fatal(err)
	}
	if err := st.pool.QueryRow(ctx, `SELECT count(*) FROM steps`).Scan(&steps); err != nil {
		t.Fatal(err)
	}
	if err := st.pool.QueryRow(ctx, `SELECT count(*) FROM events`).Scan(&eventsN); err != nil {
		t.Fatal(err)
	}
	if runs != 1 || steps != 1 || eventsN != 2 {
		t.Fatalf("runs=%d steps=%d events=%d, want 1/1/2", runs, steps, eventsN)
	}
}

func TestAppendEventConcurrentOrder(t *testing.T) {
	st, ctx := testStore(t)
	_, session := seedSession(t, st, ctx)

	const n = 12
	var wg sync.WaitGroup
	results := make(chan events.Durable, n)
	errs := make(chan error, n)

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			payload, err := json.Marshal(harness.AgentInputPayload{
				Kind:    harness.AgentInputKindMessage,
				Content: []harness.ContentBlock{{Type: harness.ContentTypeText, Text: fmt.Sprintf("msg-%d", i)}},
			})
			if err != nil {
				errs <- err
				return
			}
			ev, err := st.AppendEvent(ctx, session.ID, "", "",
				events.Draft{Kind: events.KindAgentInput, Payload: payload},
				fmt.Sprintf("key-%d", i),
			)
			if err != nil {
				errs <- err
				return
			}
			results <- ev
		}(i)
	}
	wg.Wait()
	close(results)
	close(errs)

	for err := range errs {
		t.Fatalf("AppendEvent error: %v", err)
	}
	seen := make(map[int64]bool, n)
	for ev := range results {
		if ev.Sequence < 1 {
			t.Fatalf("bad sequence: %+v", ev)
		}
		if seen[ev.Sequence] {
			t.Fatalf("duplicate sequence %d", ev.Sequence)
		}
		seen[ev.Sequence] = true
	}
	for seq := int64(1); seq <= n; seq++ {
		if !seen[seq] {
			t.Fatalf("missing sequence %d", seq)
		}
	}
}

func TestGetSessionAndListEvents(t *testing.T) {
	st, ctx := testStore(t)
	agent, session := seedSession(t, st, ctx)

	got, err := st.GetSession(ctx, session.ID)
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	if got.ID != session.ID || got.AgentID != agent.ID || got.Title != session.Title ||
		got.Status != "active" || got.NextSequence != 1 || got.CreatedAt.IsZero() {
		t.Fatalf("session = %+v", got)
	}
	if _, err := st.GetSession(ctx, "00000000-0000-0000-0000-000000000000"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing session err = %v, want ErrNotFound", err)
	}

	first, err := st.SubmitInput(ctx, session.ID, testInput("hello"), "idem-1")
	if err != nil {
		t.Fatalf("SubmitInput: %v", err)
	}
	payload, err := json.Marshal(harness.AgentInputPayload{
		Kind:    harness.AgentInputKindMessage,
		Content: []harness.ContentBlock{{Type: harness.ContentTypeText, Text: "second"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	second, err := st.AppendEvent(ctx, session.ID, first.RunID, "",
		events.Draft{Kind: events.KindAgentInput, Payload: payload}, "idem-2")
	if err != nil {
		t.Fatalf("AppendEvent second: %v", err)
	}
	third, err := st.AppendEvent(ctx, session.ID, first.RunID, "",
		events.Draft{Kind: events.KindAgentInput, Payload: payload}, "idem-3")
	if err != nil {
		t.Fatalf("AppendEvent third: %v", err)
	}

	page, err := st.ListEvents(ctx, session.ID, 0, 2)
	if err != nil {
		t.Fatalf("ListEvents page 1: %v", err)
	}
	if len(page) != 2 || page[0].Sequence != first.Event.Sequence || page[1].Sequence != second.Sequence {
		t.Fatalf("page 1 = %+v", page)
	}
	if page[0].Kind != events.KindAgentInput || page[0].SessionID != session.ID || len(page[0].Payload) == 0 {
		t.Fatalf("page 1 first event = %+v", page[0])
	}

	page, err = st.ListEvents(ctx, session.ID, second.Sequence, 10)
	if err != nil {
		t.Fatalf("ListEvents page 2: %v", err)
	}
	if len(page) != 1 || page[0].Sequence != third.Sequence || page[0].ID != third.ID {
		t.Fatalf("page 2 = %+v", page)
	}

	page, err = st.ListEvents(ctx, session.ID, third.Sequence, 10)
	if err != nil {
		t.Fatalf("ListEvents empty: %v", err)
	}
	if len(page) != 0 {
		t.Fatalf("empty page = %+v", page)
	}
	if _, err := st.ListEvents(ctx, session.ID, -1, 10); err == nil {
		t.Fatal("negative after sequence must fail")
	}
	if _, err := st.ListEvents(ctx, "", 0, 10); err == nil {
		t.Fatal("empty session ID must fail")
	}
}

func TestWritesNotifyStream(t *testing.T) {
	st, ctx := testStore(t)
	_, session := seedSession(t, st, ctx)

	conn, err := pgx.Connect(ctx, os.Getenv(testDatabaseEnv))
	if err != nil {
		t.Fatalf("connect listener: %v", err)
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = conn.Close(closeCtx)
	}()
	if _, err := conn.Exec(ctx, "LISTEN icode_stream"); err != nil {
		t.Fatalf("LISTEN icode_stream: %v", err)
	}

	if _, err := st.SubmitInput(ctx, session.ID, testInput("hello"), "idem-1"); err != nil {
		t.Fatalf("SubmitInput: %v", err)
	}
	waitStreamNotification(t, ctx, conn, session.ID)

	claim, ok, err := st.ClaimStep(ctx, "worker-1", 30*time.Second)
	if err != nil || !ok {
		t.Fatalf("ClaimStep: ok=%v err=%v", ok, err)
	}
	payload, err := json.Marshal(harness.ModelOutputPayload{
		Content:      []harness.ContentBlock{{Type: harness.ContentTypeText, Text: "hi"}},
		FinishReason: harness.FinishStop,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.CommitOutcome(ctx, claim, harness.StepOutcome{
		Events:    []events.Draft{{Kind: events.KindModelOutput, Payload: payload}},
		Signal:    harness.SignalComplete,
		StoppedBy: harness.StoppedByModel,
	}); err != nil {
		t.Fatalf("CommitOutcome: %v", err)
	}
	waitStreamNotification(t, ctx, conn, session.ID)
}

func waitStreamNotification(t *testing.T, ctx context.Context, conn *pgx.Conn, sessionID string) {
	t.Helper()
	waitCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	for {
		notification, err := conn.WaitForNotification(waitCtx)
		if err != nil {
			t.Fatalf("wait for stream notification: %v", err)
		}
		if notification.Channel == "icode_stream" && notification.Payload == sessionID {
			return
		}
	}
}

func TestClaimLoadHeartbeatAndComplete(t *testing.T) {
	st, ctx := testStore(t)
	agent, session := seedSession(t, st, ctx)
	if _, err := st.SubmitInput(ctx, session.ID, testInput("hello"), "idem-1"); err != nil {
		t.Fatalf("SubmitInput: %v", err)
	}

	claim, ok, err := st.ClaimStep(ctx, "worker-1", 30*time.Second)
	if err != nil || !ok {
		t.Fatalf("ClaimStep: ok=%v err=%v", ok, err)
	}
	if claim.StepID == "" || claim.RunID == "" || claim.SessionID != session.ID {
		t.Fatalf("claim = %+v", claim)
	}
	if claim.Kind != harness.StepModelCall || claim.Fence != 1 || claim.Attempt != 1 || claim.MaxAttempts != 3 {
		t.Fatalf("claim fields = %+v", claim)
	}

	if _, ok, err := st.ClaimStep(ctx, "worker-2", 30*time.Second); err != nil || ok {
		t.Fatalf("second claim while leased: ok=%v err=%v", ok, err)
	}

	input, err := st.LoadStepInput(ctx, claim)
	if err != nil {
		t.Fatalf("LoadStepInput: %v", err)
	}
	if input.Agent.Model.Model != "test-model" || input.Step.Kind != harness.StepModelCall {
		t.Fatalf("input agent/step = %+v / %+v", input.Agent, input.Step)
	}
	if len(input.History) != 1 || input.History[0].Kind != events.KindAgentInput {
		t.Fatalf("history = %+v", input.History)
	}
	if input.State.StepCount != 0 || input.State.ToolCallCount != 0 || input.Runtime.SessionID != session.ID {
		t.Fatalf("state/runtime = %+v / %+v", input.State, input.Runtime)
	}

	ok, err = st.HeartbeatStep(ctx, claim, time.Minute)
	if err != nil || !ok {
		t.Fatalf("HeartbeatStep: ok=%v err=%v", ok, err)
	}
	badClaim := claim
	badClaim.Fence++
	if ok, err := st.HeartbeatStep(ctx, badClaim, time.Minute); err != nil || ok {
		t.Fatalf("stale heartbeat: ok=%v err=%v", ok, err)
	}

	payload, err := json.Marshal(harness.ModelOutputPayload{
		Provider:     agent.Config.Model.Provider,
		Model:        agent.Config.Model.Model,
		Content:      []harness.ContentBlock{{Type: harness.ContentTypeText, Text: "hi"}},
		FinishReason: harness.FinishStop,
		Usage:        harness.Usage{InputTokens: 5, OutputTokens: 3},
	})
	if err != nil {
		t.Fatal(err)
	}
	result, err := st.CommitOutcome(ctx, claim, harness.StepOutcome{
		Events:    []events.Draft{{Kind: events.KindModelOutput, Payload: payload}},
		Signal:    harness.SignalComplete,
		StoppedBy: harness.StoppedByModel,
		Usage:     harness.Usage{InputTokens: 5, OutputTokens: 3},
	})
	if err != nil {
		t.Fatalf("CommitOutcome: %v", err)
	}
	if result.RunStatus != "completed" || len(result.EventIDs) != 1 {
		t.Fatalf("commit result = %+v", result)
	}

	var (
		stepStatus string
		runStatus  string
		eventsN    int
	)
	if err := st.pool.QueryRow(ctx, `SELECT status FROM steps WHERE id = $1::uuid`, claim.StepID).Scan(&stepStatus); err != nil {
		t.Fatal(err)
	}
	if err := st.pool.QueryRow(ctx, `SELECT status FROM runs WHERE id = $1::uuid`, claim.RunID).Scan(&runStatus); err != nil {
		t.Fatal(err)
	}
	if err := st.pool.QueryRow(ctx, `SELECT count(*) FROM events`).Scan(&eventsN); err != nil {
		t.Fatal(err)
	}
	if stepStatus != "succeeded" || runStatus != "completed" || eventsN != 2 {
		t.Fatalf("step=%q run=%q events=%d", stepStatus, runStatus, eventsN)
	}

	// Committing the same lease again must be rejected by fencing.
	if _, err := st.CommitOutcome(ctx, claim, harness.StepOutcome{
		Signal: harness.SignalComplete,
	}); !errors.Is(err, ErrStaleLease) {
		t.Fatalf("second commit error = %v, want ErrStaleLease", err)
	}
}

func TestReleaseAndStaleFenceRejected(t *testing.T) {
	st, ctx := testStore(t)
	_, session := seedSession(t, st, ctx)
	if _, err := st.SubmitInput(ctx, session.ID, testInput("hello"), "idem-1"); err != nil {
		t.Fatalf("SubmitInput: %v", err)
	}

	claim1, ok, err := st.ClaimStep(ctx, "worker-1", 30*time.Second)
	if err != nil || !ok {
		t.Fatalf("claim 1: ok=%v err=%v", ok, err)
	}
	released, err := st.ReleaseStep(ctx, claim1)
	if err != nil || !released {
		t.Fatalf("ReleaseStep: released=%v err=%v", released, err)
	}
	if ok, err := st.HeartbeatStep(ctx, claim1, time.Minute); err != nil || ok {
		t.Fatalf("heartbeat after release: ok=%v err=%v", ok, err)
	}

	claim2, ok, err := st.ClaimStep(ctx, "worker-2", 30*time.Second)
	if err != nil || !ok {
		t.Fatalf("claim 2: ok=%v err=%v", ok, err)
	}
	if claim2.StepID != claim1.StepID {
		t.Fatalf("claim2 step = %q, want %q", claim2.StepID, claim1.StepID)
	}
	if claim2.Fence <= claim1.Fence {
		t.Fatalf("fence did not advance: claim1=%d claim2=%d", claim1.Fence, claim2.Fence)
	}

	if _, err := st.CommitOutcome(ctx, claim1, harness.StepOutcome{
		Signal: harness.SignalComplete,
	}); !errors.Is(err, ErrStaleLease) {
		t.Fatalf("stale commit error = %v, want ErrStaleLease", err)
	}
	if _, err := st.CommitOutcome(ctx, claim2, harness.StepOutcome{
		Signal: harness.SignalComplete,
	}); err != nil {
		t.Fatalf("current worker commit failed: %v", err)
	}
}

func TestClaimTakesOverExpiredLease(t *testing.T) {
	st, ctx := testStore(t)
	_, session := seedSession(t, st, ctx)
	if _, err := st.SubmitInput(ctx, session.ID, testInput("hello"), "idem-1"); err != nil {
		t.Fatalf("SubmitInput: %v", err)
	}

	claim1, ok, err := st.ClaimStep(ctx, "worker-1", time.Minute)
	if err != nil || !ok {
		t.Fatalf("claim 1: ok=%v err=%v", ok, err)
	}
	if claim1.MaxAttempts != 3 {
		t.Fatalf("MaxAttempts = %d, want 3", claim1.MaxAttempts)
	}
	if _, err := st.pool.Exec(ctx,
		`UPDATE steps SET lease_expires_at = now() - interval '1 second' WHERE id = $1::uuid`,
		claim1.StepID,
	); err != nil {
		t.Fatalf("expire lease: %v", err)
	}

	claim2, ok, err := st.ClaimStep(ctx, "worker-2", time.Minute)
	if err != nil || !ok {
		t.Fatalf("claim expired step: ok=%v err=%v", ok, err)
	}
	if claim2.StepID != claim1.StepID || claim2.WorkerID != "worker-2" {
		t.Fatalf("claim2 = %+v, want step %s owned by worker-2", claim2, claim1.StepID)
	}
	if claim2.Fence <= claim1.Fence || claim2.Attempt != claim1.Attempt+1 {
		t.Fatalf("fence/attempt did not advance: claim1=%+v claim2=%+v", claim1, claim2)
	}

	if ok, err := st.HeartbeatStep(ctx, claim1, time.Minute); err != nil || ok {
		t.Fatalf("stale heartbeat after takeover: ok=%v err=%v", ok, err)
	}
	if _, err := st.CommitOutcome(ctx, claim1, harness.StepOutcome{
		Signal: harness.SignalComplete,
	}); !errors.Is(err, ErrStaleLease) {
		t.Fatalf("stale commit error = %v, want ErrStaleLease", err)
	}
	if _, err := st.CommitOutcome(ctx, claim2, harness.StepOutcome{
		Signal: harness.SignalComplete,
	}); err != nil {
		t.Fatalf("new owner commit: %v", err)
	}
}

func TestClaimSkipsExhaustedExpiredLease(t *testing.T) {
	st, ctx := testStore(t)
	_, session := seedSession(t, st, ctx)
	if _, err := st.SubmitInput(ctx, session.ID, testInput("hello"), "idem-1"); err != nil {
		t.Fatalf("SubmitInput: %v", err)
	}
	claim, ok, err := st.ClaimStep(ctx, "worker-1", time.Minute)
	if err != nil || !ok {
		t.Fatalf("claim: ok=%v err=%v", ok, err)
	}
	if _, err := st.pool.Exec(ctx,
		`UPDATE steps
		 SET max_attempts = 1, lease_expires_at = now() - interval '1 second'
		 WHERE id = $1::uuid`,
		claim.StepID,
	); err != nil {
		t.Fatalf("expire exhausted step: %v", err)
	}
	if claim2, ok, err := st.ClaimStep(ctx, "worker-2", time.Minute); err != nil || ok {
		t.Fatalf("exhausted expired step must not be claimable: claim=%+v ok=%v err=%v", claim2, ok, err)
	}
}

func TestReleaseStepAfterHonorsDelay(t *testing.T) {
	st, ctx := testStore(t)
	_, session := seedSession(t, st, ctx)
	if _, err := st.SubmitInput(ctx, session.ID, testInput("hello"), "idem-1"); err != nil {
		t.Fatalf("SubmitInput: %v", err)
	}
	claim1, ok, err := st.ClaimStep(ctx, "worker-1", time.Minute)
	if err != nil || !ok {
		t.Fatalf("claim: ok=%v err=%v", ok, err)
	}
	if _, err := st.ReleaseStepAfter(ctx, claim1, -time.Second); err == nil {
		t.Fatal("negative release delay must fail")
	}
	released, err := st.ReleaseStepAfter(ctx, claim1, time.Hour)
	if err != nil || !released {
		t.Fatalf("ReleaseStepAfter: released=%v err=%v", released, err)
	}
	if claim2, ok, err := st.ClaimStep(ctx, "worker-2", time.Minute); err != nil || ok {
		t.Fatalf("delayed step must not be claimable yet: claim=%+v ok=%v err=%v", claim2, ok, err)
	}
	if _, err := st.pool.Exec(ctx,
		`UPDATE steps SET available_at = now() - interval '1 second' WHERE id = $1::uuid`,
		claim1.StepID,
	); err != nil {
		t.Fatalf("make step due: %v", err)
	}
	claim2, ok, err := st.ClaimStep(ctx, "worker-2", time.Minute)
	if err != nil || !ok {
		t.Fatalf("claim after delay: ok=%v err=%v", ok, err)
	}
	if claim2.StepID != claim1.StepID || claim2.Fence <= claim1.Fence || claim2.Attempt != claim1.Attempt+1 {
		t.Fatalf("claim2 = %+v, claim1 = %+v", claim2, claim1)
	}
}

func TestCommitContinueCreatesNextStep(t *testing.T) {
	st, ctx := testStore(t)
	_, session := seedSession(t, st, ctx)
	if _, err := st.SubmitInput(ctx, session.ID, testInput("hello"), "idem-1"); err != nil {
		t.Fatalf("SubmitInput: %v", err)
	}
	claim, ok, err := st.ClaimStep(ctx, "worker-1", 30*time.Second)
	if err != nil || !ok {
		t.Fatalf("claim: ok=%v err=%v", ok, err)
	}

	calls := []harness.ToolCall{{CallID: "c1", Name: "shell", Arguments: json.RawMessage(`{"cmd":"ls"}`)}}
	nextPayload, err := json.Marshal(harness.ToolBatchPayload{Calls: calls})
	if err != nil {
		t.Fatal(err)
	}
	modelOutput, err := json.Marshal(harness.ModelOutputPayload{
		Content: []harness.ContentBlock{{
			Type:      harness.ContentTypeToolCall,
			CallID:    "c1",
			Name:      "shell",
			Arguments: json.RawMessage(`{"cmd":"ls"}`),
		}},
		FinishReason: harness.FinishToolCalls,
	})
	if err != nil {
		t.Fatal(err)
	}

	result, err := st.CommitOutcome(ctx, claim, harness.StepOutcome{
		Events: []events.Draft{{Kind: events.KindModelOutput, Payload: modelOutput}},
		Signal: harness.SignalContinue,
		Next:   &harness.NextStep{Kind: harness.StepToolBatch, Payload: nextPayload},
	})
	if err != nil {
		t.Fatalf("CommitOutcome: %v", err)
	}
	if result.NextStepID == "" || result.RunStatus != "queued" {
		t.Fatalf("result = %+v", result)
	}

	var count int
	if err := st.pool.QueryRow(ctx,
		`SELECT count(*) FROM steps WHERE run_id = $1::uuid AND kind = 'tool_batch' AND status = 'pending'`,
		claim.RunID,
	).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("pending tool_batch steps = %d, want 1", count)
	}

	claim2, ok, err := st.ClaimStep(ctx, "worker-2", 30*time.Second)
	if err != nil || !ok {
		t.Fatalf("claim next step: ok=%v err=%v", ok, err)
	}
	if claim2.StepID != result.NextStepID || claim2.Kind != harness.StepToolBatch {
		t.Fatalf("claim2 = %+v", claim2)
	}
	input, err := st.LoadStepInput(ctx, claim2)
	if err != nil {
		t.Fatalf("LoadStepInput next: %v", err)
	}
	if input.State.StepCount != 1 || len(input.History) != 2 {
		t.Fatalf("state/history = %+v / len %d", input.State, len(input.History))
	}
	if input.Step.Kind != harness.StepToolBatch || len(input.Step.Payload) == 0 {
		t.Fatalf("next step = %+v", input.Step)
	}
}

func TestCommitWaitApprovalPersistsApprovals(t *testing.T) {
	st, ctx := testStore(t)
	_, session := seedSession(t, st, ctx)
	if _, err := st.SubmitInput(ctx, session.ID, testInput("hello"), "idem-1"); err != nil {
		t.Fatalf("SubmitInput: %v", err)
	}
	claim, ok, err := st.ClaimStep(ctx, "worker-1", 30*time.Second)
	if err != nil || !ok {
		t.Fatalf("claim: ok=%v err=%v", ok, err)
	}

	approvals := []harness.ApprovalRequest{
		{
			ToolCallID: "c1",
			ToolName:   "shell",
			Title:      "Run shell command?",
			Arguments:  json.RawMessage(`{"cmd":"rm -rf /tmp/x"}`),
		},
	}
	result, err := st.CommitOutcome(ctx, claim, harness.StepOutcome{
		Signal:           harness.SignalWaitApproval,
		StoppedBy:        harness.StoppedByApproval,
		PendingApprovals: approvals,
	})
	if err != nil {
		t.Fatalf("CommitOutcome: %v", err)
	}
	if result.RunStatus != "waiting_approval" || result.NextStepID != "" {
		t.Fatalf("result = %+v", result)
	}

	var (
		status    string
		runStatus string
		pending   int
	)
	if err := st.pool.QueryRow(ctx, `SELECT status FROM steps WHERE id = $1::uuid`, claim.StepID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if err := st.pool.QueryRow(ctx, `SELECT status FROM runs WHERE id = $1::uuid`, claim.RunID).Scan(&runStatus); err != nil {
		t.Fatal(err)
	}
	if err := st.pool.QueryRow(ctx, `SELECT count(*) FROM approvals WHERE run_id = $1::uuid AND status = 'pending'`, claim.RunID).Scan(&pending); err != nil {
		t.Fatal(err)
	}
	if status != "succeeded" || runStatus != "waiting_approval" || pending != 1 {
		t.Fatalf("step=%q run=%q pending=%d", status, runStatus, pending)
	}
	if _, ok, err := st.ClaimStep(ctx, "worker-2", 30*time.Second); err != nil || ok {
		t.Fatalf("waiting_approval run must not be claimable: ok=%v err=%v", ok, err)
	}
}

func TestCommitFailedAppendsRunFailed(t *testing.T) {
	st, ctx := testStore(t)
	_, session := seedSession(t, st, ctx)
	if _, err := st.SubmitInput(ctx, session.ID, testInput("hello"), "idem-1"); err != nil {
		t.Fatalf("SubmitInput: %v", err)
	}
	claim, ok, err := st.ClaimStep(ctx, "worker-1", 30*time.Second)
	if err != nil || !ok {
		t.Fatalf("claim: ok=%v err=%v", ok, err)
	}

	result, err := st.CommitOutcome(ctx, claim, harness.StepOutcome{
		Signal:  harness.SignalFailed,
		Failure: &harness.Failure{Code: "model_error", Message: "provider failed"},
	})
	if err != nil {
		t.Fatalf("CommitOutcome: %v", err)
	}
	if result.RunStatus != "failed" || len(result.EventIDs) != 1 {
		t.Fatalf("result = %+v", result)
	}

	var (
		stepStatus string
		runStatus  string
		errorCode  string
		errorMsg   string
		kind       string
	)
	if err := st.pool.QueryRow(ctx, `SELECT status FROM steps WHERE id = $1::uuid`, claim.StepID).Scan(&stepStatus); err != nil {
		t.Fatal(err)
	}
	if err := st.pool.QueryRow(ctx, `SELECT status, COALESCE(error_code, ''), COALESCE(error_message, '') FROM runs WHERE id = $1::uuid`, claim.RunID).Scan(&runStatus, &errorCode, &errorMsg); err != nil {
		t.Fatal(err)
	}
	if err := st.pool.QueryRow(ctx, `SELECT kind FROM events ORDER BY sequence DESC LIMIT 1`).Scan(&kind); err != nil {
		t.Fatal(err)
	}
	if stepStatus != "failed" || runStatus != "failed" || errorCode != "model_error" || errorMsg != "provider failed" || kind != string(events.KindRunFailed) {
		t.Fatalf("step=%q run=%q code=%q msg=%q lastEvent=%q", stepStatus, runStatus, errorCode, errorMsg, kind)
	}
}
