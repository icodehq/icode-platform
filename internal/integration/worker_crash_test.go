// SPDX-License-Identifier: AGPL-3.0-or-later

package integration

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/signal"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/icodehq/icode-platform/internal/cli"
	"github.com/icodehq/icode-platform/internal/events"
	"github.com/icodehq/icode-platform/internal/harness"
	"github.com/icodehq/icode-platform/internal/storage"
)

// TestWorkerHelperProcess is executed as a subprocess by crash-recovery tests.
// It behaves like `icoded worker` and is killed with SIGKILL mid-step.
func TestWorkerHelperProcess(t *testing.T) {
	if os.Getenv("ICODE_TEST_WORKER_HELPER") != "1" {
		t.Skip("helper process for crash-recovery integration test")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if code := cli.Run(ctx, []string{"worker"}, os.Getenv, os.Stdout, os.Stderr); code != 0 {
		os.Exit(code)
	}
}

func workerHelperEnv(dsn, nodeID, modelBaseURL string) map[string]string {
	return map[string]string{
		"ICODE_TEST_WORKER_HELPER":  "1",
		"ICODE_DATABASE_URL":        dsn,
		"ICODE_NODE_ID":             nodeID,
		"ICODE_WORKER_CONCURRENCY":  "1",
		"ICODE_LEASE_TTL":           "400ms",
		"ICODE_HEARTBEAT_INTERVAL":  "100ms",
		"ICODE_CLAIM_POLL_INTERVAL": "20ms",
		"ICODE_SHUTDOWN_GRACE":      "200ms",
		"ICODE_RETRY_BASE_DELAY":    "20ms",
		"ICODE_RETRY_MAX_DELAY":     "100ms",
		"ICODE_MODEL_PROVIDER":      "openai_compatible",
		"ICODE_MODEL_BASE_URL":      modelBaseURL,
		"ICODE_MODEL_API_KEY":       "test",
		"ICODE_LOG_FORMAT":          "text",
		"ICODE_LOG_LEVEL":           "info",
	}
}

func startBlockingModelServer(t *testing.T) (*httptest.Server, <-chan struct{}, func()) {
	t.Helper()
	called := make(chan struct{})
	release := make(chan struct{})
	var calledOnce, releaseOnce sync.Once

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calledOnce.Do(func() { close(called) })
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"partial\"}}]}\n\n")
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		<-release
	}))
	releaseFn := func() {
		releaseOnce.Do(func() { close(release) })
	}
	t.Cleanup(func() {
		releaseFn()
		server.Close()
	})
	return server, called, releaseFn
}

func startSuccessModelServer(t *testing.T) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"recovered\"}}]}\n\n")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":4,\"completion_tokens\":2}}\n\n")
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
	}))
	t.Cleanup(server.Close)
	return server
}

func TestWorkerCrashRecovery(t *testing.T) {
	dsn, queryPool := setupTestDatabase(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	store, err := storage.Open(ctx, dsn)
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(store.Close)

	agent, err := store.CreateAgent(ctx, "crash recovery agent", harness.AgentConfig{
		Instructions: "say recovered",
		Model:        harness.ModelConfig{Provider: "openai_compatible", Model: "test-model"},
		StopWhen:     harness.StopPolicy{MaxSteps: 5},
	})
	if err != nil {
		t.Fatalf("CreateAgent: %v", err)
	}
	session, err := store.CreateSession(ctx, agent.ID, "crash recovery session")
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	input, err := store.SubmitInput(ctx, session.ID, harness.AgentInputPayload{
		Kind:    harness.AgentInputKindMessage,
		Content: []harness.ContentBlock{{Type: harness.ContentTypeText, Text: "hello"}},
	}, "crash-recovery-1")
	if err != nil {
		t.Fatalf("SubmitInput: %v", err)
	}
	if input.RunID == "" || input.StepID == "" {
		t.Fatalf("input result = %+v", input)
	}

	crashServer, modelCalled, releaseCrash := startBlockingModelServer(t)
	first := startWorkerProcess(t, workerHelperEnv(dsn, "worker-crash", crashServer.URL+"/v1"))

	select {
	case <-modelCalled:
	case err := <-first.waitCh:
		t.Fatalf("first worker exited before model call: %v\n%s", err, first.logs())
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for first worker model call")
	}

	var (
		stepStatus string
		leaseOwner string
		attempt    int
	)
	if err := queryPool.QueryRow(ctx,
		`SELECT status, COALESCE(lease_owner, ''), attempt FROM steps WHERE id = $1::uuid`,
		input.StepID,
	).Scan(&stepStatus, &leaseOwner, &attempt); err != nil {
		t.Fatalf("query running step: %v", err)
	}
	if stepStatus != "running" || attempt != 1 || !strings.HasPrefix(leaseOwner, "worker-crash-") {
		t.Fatalf("running step = status %q owner %q attempt %d", stepStatus, leaseOwner, attempt)
	}
	if got := countEvents(t, ctx, queryPool, session.ID, events.KindModelOutput); got != 0 {
		t.Fatalf("model_output count before crash = %d, want 0", got)
	}

	// Simulate a killed worker: no graceful release, no commit.
	if err := first.cmd.Process.Kill(); err != nil {
		t.Fatalf("kill first worker: %v", err)
	}
	select {
	case <-first.waitCh:
	case <-time.After(5 * time.Second):
		t.Fatal("first worker did not exit after SIGKILL")
	}
	releaseCrash()

	waitForLeaseExpiry(t, ctx, queryPool, input.StepID, 5*time.Second)

	successServer := startSuccessModelServer(t)
	second := startWorkerProcess(t, workerHelperEnv(dsn, "worker-retry", successServer.URL+"/v1"))
	waitForRunStatus(t, ctx, queryPool, input.RunID, "completed", 5*time.Second)
	second.terminate(t)

	if got := countEvents(t, ctx, queryPool, session.ID, events.KindAgentInput); got != 1 {
		t.Errorf("agent_input count = %d, want 1", got)
	}
	if got := countEvents(t, ctx, queryPool, session.ID, events.KindModelOutput); got != 1 {
		t.Fatalf("model_output count = %d, want exactly 1", got)
	}

	kinds, err := listEventKinds(t, ctx, queryPool, session.ID)
	if err != nil {
		t.Fatalf("list event kinds: %v", err)
	}
	wantKinds := []string{string(events.KindAgentInput), string(events.KindModelOutput)}
	if !reflect.DeepEqual(kinds, wantKinds) {
		t.Errorf("event kinds = %v, want %v", kinds, wantKinds)
	}

	var (
		finalStatus  string
		finalAttempt int
		finalFence   int64
	)
	if err := queryPool.QueryRow(ctx,
		`SELECT status, attempt, fence FROM steps WHERE id = $1::uuid`,
		input.StepID,
	).Scan(&finalStatus, &finalAttempt, &finalFence); err != nil {
		t.Fatalf("query final step: %v", err)
	}
	if finalStatus != "succeeded" || finalAttempt != 2 || finalFence < 2 {
		t.Errorf("final step = status %q attempt %d fence %d", finalStatus, finalAttempt, finalFence)
	}

	assertModelOutputContent(t, ctx, queryPool, session.ID, "recovered")
}

func countEvents(t *testing.T, ctx context.Context, pool *pgxpool.Pool, sessionID string, kind events.Kind) int {
	t.Helper()
	var count int
	if err := pool.QueryRow(ctx,
		`SELECT count(*) FROM events WHERE session_id = $1::uuid AND kind = $2`,
		sessionID, string(kind),
	).Scan(&count); err != nil {
		t.Fatalf("count %s events: %v", kind, err)
	}
	return count
}

func listEventKinds(t *testing.T, ctx context.Context, pool *pgxpool.Pool, sessionID string) ([]string, error) {
	t.Helper()
	rows, err := pool.Query(ctx,
		`SELECT kind FROM events WHERE session_id = $1::uuid ORDER BY sequence ASC`, sessionID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var kinds []string
	for rows.Next() {
		var kind string
		if err := rows.Scan(&kind); err != nil {
			return nil, err
		}
		kinds = append(kinds, kind)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return kinds, nil
}

func assertModelOutputContent(t *testing.T, ctx context.Context, pool *pgxpool.Pool, sessionID, wantText string) {
	t.Helper()
	var payload []byte
	if err := pool.QueryRow(ctx,
		`SELECT payload FROM events
		 WHERE session_id = $1::uuid AND kind = $2
		 ORDER BY sequence DESC LIMIT 1`,
		sessionID, string(events.KindModelOutput),
	).Scan(&payload); err != nil {
		t.Fatalf("select model_output: %v", err)
	}
	var output harness.ModelOutputPayload
	if err := json.Unmarshal(payload, &output); err != nil {
		t.Fatalf("decode model_output: %v", err)
	}
	if len(output.Content) != 1 || output.Content[0].Type != harness.ContentTypeText || output.Content[0].Text != wantText {
		t.Errorf("model output content = %+v, want text %q", output.Content, wantText)
	}
	if output.Usage.InputTokens != 4 || output.Usage.OutputTokens != 2 {
		t.Errorf("model output usage = %+v", output.Usage)
	}
}

func waitForLeaseExpiry(t *testing.T, ctx context.Context, pool *pgxpool.Pool, stepID string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastErr error
	for {
		var expired bool
		lastErr = pool.QueryRow(ctx,
			`SELECT lease_expires_at IS NOT NULL AND lease_expires_at < now()
			 FROM steps WHERE id = $1::uuid`, stepID,
		).Scan(&expired)
		if lastErr == nil && expired {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("lease did not expire: %v", lastErr)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func waitForRunStatus(t *testing.T, ctx context.Context, pool *pgxpool.Pool, runID, want string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var (
		status  string
		lastErr error
	)
	for {
		lastErr = pool.QueryRow(ctx,
			`SELECT status FROM runs WHERE id = $1::uuid`, runID,
		).Scan(&status)
		if lastErr == nil && status == want {
			return
		}
		if lastErr == nil && (status == "failed" || status == "canceled") {
			t.Fatalf("run status = %q, want %q", status, want)
		}
		if time.Now().After(deadline) {
			t.Fatalf("run status = %q (err=%v), want %q", status, lastErr, want)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
