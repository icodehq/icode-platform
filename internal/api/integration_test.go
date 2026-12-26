// SPDX-License-Identifier: AGPL-3.0-or-later

package api

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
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

const apiTestDatabaseEnv = "ICODE_TEST_DATABASE_URL"

var (
	apiTestDBOnce sync.Once
	apiTestDBDSN  string
	apiTestDBErr  error
)

func apiTestDatabase(t *testing.T) string {
	t.Helper()
	base := os.Getenv(apiTestDatabaseEnv)
	if base == "" {
		t.Skipf("%s is not set; skipping API PostgreSQL integration test", apiTestDatabaseEnv)
	}
	apiTestDBOnce.Do(func() {
		ctx := context.Background()
		admin, err := pgxpool.New(ctx, base)
		if err != nil {
			apiTestDBErr = err
			return
		}
		defer admin.Close()
		if _, err := admin.Exec(ctx,
			`DROP SCHEMA IF EXISTS api_test CASCADE; CREATE SCHEMA api_test`,
		); err != nil {
			apiTestDBErr = err
			return
		}
		dsn, err := apiWithSearchPath(base, "api_test")
		if err != nil {
			apiTestDBErr = err
			return
		}
		if err := storage.Migrate(ctx, dsn); err != nil {
			apiTestDBErr = err
			return
		}
		apiTestDBDSN = dsn
	})
	if apiTestDBErr != nil {
		t.Fatalf("prepare API test database: %v", apiTestDBErr)
	}
	return apiTestDBDSN
}

func apiWithSearchPath(raw, schema string) (string, error) {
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

func postJSONResponse(t *testing.T, client *http.Client, target string, body any, dst any) int {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}
	resp, err := client.Post(target, "application/json", bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("POST %s: %v", target, err)
	}
	defer resp.Body.Close()
	if dst != nil {
		if err := json.NewDecoder(resp.Body).Decode(dst); err != nil {
			data, _ := io.ReadAll(resp.Body)
			t.Fatalf("decode POST %s response (status %d): %v body=%s", target, resp.StatusCode, err, data)
		}
	}
	return resp.StatusCode
}

func TestAPISSEFlowAgainstPostgres(t *testing.T) {
	dsn := apiTestDatabase(t)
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
		t.Fatalf("truncate API test tables: %v", err)
	}

	store, err := storage.Open(ctx, dsn)
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer store.Close()

	hub := NewWakeupHub()
	srv, err := New(Config{
		PollInterval:      20 * time.Millisecond,
		HeartbeatInterval: time.Second,
	}, Deps{
		Store:    store,
		Logger:   discardLogger(),
		Hub:      hub,
		Listener: NewListener(dsn, hub, discardLogger()),
	})
	if err != nil {
		t.Fatalf("api.New: %v", err)
	}

	ts := httptest.NewUnstartedServer(srv.Handler())
	baseCtx, cancelBase := context.WithCancel(context.Background())
	ts.Config.BaseContext = func(net.Listener) context.Context { return baseCtx }
	ts.Start()
	defer func() {
		cancelBase()
		ts.Close()
	}()

	listenerCtx, cancelListener := context.WithCancel(baseCtx)
	listenerDone := make(chan error, 1)
	go func() {
		listenerDone <- srv.listener.Run(listenerCtx)
	}()
	defer func() {
		cancelListener()
		select {
		case err := <-listenerDone:
			if err != nil {
				t.Errorf("listener.Run: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Error("listener.Run did not stop")
		}
	}()

	client := ts.Client()

	// 1. Create an agent.
	var agentResp agentResponse
	status := postJSONResponse(t, client, ts.URL+"/v1/agents", map[string]any{
		"name": "api integration agent",
		"config": harness.AgentConfig{
			Instructions: "say hello",
			Model:        harness.ModelConfig{Provider: "openai_compatible", Model: "test-model"},
			StopWhen:     harness.StopPolicy{MaxSteps: 5},
		},
	}, &agentResp)
	if status != http.StatusCreated || agentResp.ID == "" {
		t.Fatalf("create agent status=%d resp=%+v", status, agentResp)
	}

	// 2. Create a session.
	var sessionResp sessionResponse
	status = postJSONResponse(t, client, ts.URL+"/v1/sessions", map[string]any{
		"agent_id": agentResp.ID,
		"title":    "api integration session",
	}, &sessionResp)
	if status != http.StatusCreated || sessionResp.ID == "" {
		t.Fatalf("create session status=%d resp=%+v", status, sessionResp)
	}

	// 3. Submit the first input.
	var input1 inputResponse
	status = postJSONResponse(t, client, ts.URL+"/v1/sessions/"+sessionResp.ID+"/input", map[string]any{
		"text": "hello",
	}, &input1)
	if status != http.StatusAccepted || input1.Event.Sequence != 1 || input1.RunID == "" {
		t.Fatalf("input 1 status=%d resp=%+v", status, input1)
	}

	// 4. Open a live SSE stream after sequence 1; submit input 2 while
	// connected and wait for the durable agent_input event to arrive.
	streamCtx, cancelStream := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelStream()
	streamReq, err := http.NewRequestWithContext(streamCtx, http.MethodGet,
		ts.URL+"/v1/sessions/"+sessionResp.ID+"/stream?after=1", nil)
	if err != nil {
		t.Fatalf("new stream request: %v", err)
	}
	streamResp, err := client.Do(streamReq)
	if err != nil {
		t.Fatalf("open SSE stream: %v", err)
	}
	reader := bufio.NewReader(streamResp.Body)

	var input2 inputResponse
	status = postJSONResponse(t, client, ts.URL+"/v1/sessions/"+sessionResp.ID+"/input", map[string]any{
		"text": "second",
	}, &input2)
	if status != http.StatusAccepted || input2.Event.Sequence != 2 {
		t.Fatalf("input 2 status=%d resp=%+v", status, input2)
	}

	frames := readSSEFrames(t, reader, 1)
	streamResp.Body.Close()
	var live events.Durable
	if err := json.Unmarshal([]byte(frames[0].Data), &live); err != nil {
		t.Fatalf("decode live event: %v", err)
	}
	if live.Sequence != 2 || live.Kind != events.KindAgentInput || live.SessionID != sessionResp.ID {
		t.Fatalf("live event = %+v", live)
	}

	// 5. Reconnect with Last-Event-ID: replay only event 2 from Postgres.
	replayCtx, cancelReplay := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelReplay()
	replayReq, err := http.NewRequestWithContext(replayCtx, http.MethodGet,
		ts.URL+"/v1/sessions/"+sessionResp.ID+"/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	replayReq.Header.Set("Last-Event-ID", fmt.Sprint(input1.Event.Sequence))
	replayResp, err := client.Do(replayReq)
	if err != nil {
		t.Fatalf("reconnect SSE: %v", err)
	}
	defer replayResp.Body.Close()
	replayFrames := readSSEFrames(t, bufio.NewReader(replayResp.Body), 1)
	if replayFrames[0].ID != "2" || replayFrames[0].Event != string(events.KindAgentInput) {
		t.Fatalf("replayed frame = %+v", replayFrames[0])
	}
}
