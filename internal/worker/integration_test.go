// SPDX-License-Identifier: AGPL-3.0-or-later

package worker

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/url"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/icodehq/icode-platform/internal/events"
	"github.com/icodehq/icode-platform/internal/harness"
	"github.com/icodehq/icode-platform/internal/storage"
)

const workerTestDatabaseEnv = "ICODE_TEST_DATABASE_URL"

var (
	workerTestDBOnce sync.Once
	workerTestDBDSN  string
	workerTestDBErr  error
)

func workerTestDatabase(t *testing.T) string {
	t.Helper()
	base := os.Getenv(workerTestDatabaseEnv)
	if base == "" {
		t.Skipf("%s is not set; skipping worker PostgreSQL integration test", workerTestDatabaseEnv)
	}
	workerTestDBOnce.Do(func() {
		ctx := context.Background()
		admin, err := pgxpool.New(ctx, base)
		if err != nil {
			workerTestDBErr = err
			return
		}
		defer admin.Close()
		if _, err := admin.Exec(ctx,
			`DROP SCHEMA IF EXISTS worker_test CASCADE; CREATE SCHEMA worker_test`,
		); err != nil {
			workerTestDBErr = err
			return
		}
		dsn, err := withSearchPath(base, "worker_test")
		if err != nil {
			workerTestDBErr = err
			return
		}
		if err := storage.Migrate(ctx, dsn); err != nil {
			workerTestDBErr = err
			return
		}
		workerTestDBDSN = dsn
	})
	if workerTestDBErr != nil {
		t.Fatalf("prepare worker test database: %v", workerTestDBErr)
	}
	return workerTestDBDSN
}

func withSearchPath(raw, schema string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return "", err
	}
	q := u.Query()
	delete(q, "search_path")
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	return u.String(), nil
}

type testModelGateway struct {
	called chan struct{}
	once   sync.Once
}

func (g *testModelGateway) Call(
	_ context.Context,
	_ harness.ModelRequest,
	onPart func(harness.StreamPart),
) (harness.ModelResponse, error) {
	g.once.Do(func() { close(g.called) })
	if onPart != nil {
		onPart(harness.StreamPart{Type: harness.StreamTextDelta, Text: "hello"})
	}
	return harness.ModelResponse{
		Content:      []harness.ContentBlock{{Type: harness.ContentTypeText, Text: "hello"}},
		FinishReason: harness.FinishStop,
		Usage:        harness.Usage{InputTokens: 3, OutputTokens: 2},
	}, nil
}

type testToolbox struct{}

func (testToolbox) Definitions(context.Context, harness.ToolEnv) ([]harness.ToolDefinition, error) {
	return nil, nil
}

func (testToolbox) Authorize(context.Context, harness.ToolEnv, harness.ToolCall) (harness.Authorization, error) {
	return harness.Authorization{Kind: harness.AuthorizationDeny, Reason: "no tools"}, nil
}

func (testToolbox) Execute(
	context.Context,
	harness.ToolEnv,
	harness.ToolCall,
	func(harness.StreamPart),
) (harness.ToolResult, error) {
	return harness.ToolResult{Status: harness.ToolResultDenied, Error: "no tools"}, nil
}

func TestWorkerCompletesRunAgainstPostgres(t *testing.T) {
	dsn := workerTestDatabase(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("open admin pool: %v", err)
	}
	defer admin.Close()
	if _, err := admin.Exec(ctx,
		`TRUNCATE TABLE approvals, outbox, events, steps, runs, sessions, agents RESTART IDENTITY CASCADE`,
	); err != nil {
		t.Fatalf("truncate worker test tables: %v", err)
	}

	st, err := storage.Open(ctx, dsn)
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer st.Close()

	agent, err := st.CreateAgent(ctx, "worker integration agent", harness.AgentConfig{
		Instructions: "say hello",
		Model:        harness.ModelConfig{Provider: "openai_compatible", Model: "test-model"},
		StopWhen:     harness.StopPolicy{MaxSteps: 5},
	})
	if err != nil {
		t.Fatalf("CreateAgent: %v", err)
	}
	session, err := st.CreateSession(ctx, agent.ID, "worker integration session")
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	input, err := st.SubmitInput(ctx, session.ID, harness.AgentInputPayload{
		Kind:    harness.AgentInputKindMessage,
		Content: []harness.ContentBlock{{Type: harness.ContentTypeText, Text: "hello"}},
	}, "worker-integration-1")
	if err != nil {
		t.Fatalf("SubmitInput: %v", err)
	}

	gateway := &testModelGateway{called: make(chan struct{})}
	var frames []StreamFrame
	runner, err := New(Config{
		WorkerID:          "worker-integration",
		Concurrency:       1,
		LeaseTTL:          time.Second,
		HeartbeatInterval: 100 * time.Millisecond,
		PollInterval:      10 * time.Millisecond,
		ShutdownGrace:     500 * time.Millisecond,
		RetryBaseDelay:    10 * time.Millisecond,
		RetryMaxDelay:     100 * time.Millisecond,
	}, Deps{
		Store:    st,
		Executor: harness.New(gateway, testToolbox{}),
		Publisher: PublisherFunc(func(_ context.Context, frame StreamFrame) {
			frames = append(frames, frame)
		}),
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("worker.New: %v", err)
	}

	runCtx, stop := context.WithCancel(ctx)
	runDone := make(chan error, 1)
	go func() {
		runDone <- runner.Run(runCtx)
	}()

	select {
	case <-gateway.called:
	case <-ctx.Done():
		t.Fatal("model call did not happen")
	}

	deadline := time.Now().Add(3 * time.Second)
	var status string
	for {
		err := admin.QueryRow(ctx, `SELECT status FROM runs WHERE id = $1::uuid`, input.RunID).Scan(&status)
		if err == nil && status == "completed" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("run status = %q (err=%v), want completed", status, err)
		}
		time.Sleep(10 * time.Millisecond)
	}

	stop()
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Runner.Run: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Runner.Run did not stop")
	}

	var modelOutputs int
	if err := admin.QueryRow(ctx,
		`SELECT count(*) FROM events WHERE session_id = $1::uuid AND kind = $2`,
		session.ID, string(events.KindModelOutput),
	).Scan(&modelOutputs); err != nil {
		t.Fatalf("count model_output events: %v", err)
	}
	if modelOutputs != 1 {
		t.Fatalf("model_output events = %d, want 1", modelOutputs)
	}

	var payload []byte
	if err := admin.QueryRow(ctx,
		`SELECT payload FROM events WHERE session_id = $1::uuid AND kind = $2`,
		session.ID, string(events.KindModelOutput),
	).Scan(&payload); err != nil {
		t.Fatalf("select model_output payload: %v", err)
	}
	var output harness.ModelOutputPayload
	if err := json.Unmarshal(payload, &output); err != nil {
		t.Fatalf("decode model_output payload: %v", err)
	}
	if len(output.Content) != 1 || output.Content[0].Text != "hello" {
		t.Fatalf("model_output content = %+v", output.Content)
	}
	if output.Usage.InputTokens != 3 || output.Usage.OutputTokens != 2 {
		t.Fatalf("model_output usage = %+v", output.Usage)
	}

	if len(frames) == 0 {
		t.Fatal("expected at least one published stream frame")
	}
	foundDelta := false
	for _, frame := range frames {
		if frame.SessionID == session.ID && frame.RunID == input.RunID &&
			frame.Part.Type == harness.StreamTextDelta && frame.Part.Text == "hello" {
			foundDelta = true
			break
		}
	}
	if !foundDelta {
		t.Fatalf("frames = %+v, want text delta for session/run", frames)
	}
}
