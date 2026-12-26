// SPDX-License-Identifier: AGPL-3.0-or-later

package integration

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/icodehq/icode-platform/internal/api"
	"github.com/icodehq/icode-platform/internal/events"
	"github.com/icodehq/icode-platform/internal/harness"
	"github.com/icodehq/icode-platform/internal/storage"
)

type apiAgentCreated struct {
	ID string `json:"id"`
}

type apiSessionCreated struct {
	ID string `json:"id"`
}

type apiInputAccepted struct {
	Event        events.Durable `json:"event"`
	RunID        string         `json:"run_id"`
	StepID       string         `json:"step_id"`
	Deduplicated bool           `json:"deduplicated"`
}

type integrationSSEFrame struct {
	ID    string
	Event string
	Data  string
}

func startGatedModelServer(t *testing.T) (*httptest.Server, <-chan struct{}, func()) {
	t.Helper()
	called := make(chan struct{})
	release := make(chan struct{})
	var calledOnce, releaseOnce sync.Once

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calledOnce.Do(func() { close(called) })
		<-release
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"recovered\"}}]}\n\n")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":4,\"completion_tokens\":2}}\n\n")
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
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

func startIntegrationAPI(t *testing.T, dsn string, store *storage.Store) *httptest.Server {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	hub := api.NewWakeupHub()
	listener := api.NewListener(dsn, hub, logger)

	srv, err := api.New(api.Config{
		PollInterval:      20 * time.Millisecond,
		HeartbeatInterval: time.Second,
	}, api.Deps{
		Store:  store,
		Logger: logger,
		Hub:    hub,
	})
	if err != nil {
		t.Fatalf("api.New: %v", err)
	}

	ts := httptest.NewUnstartedServer(srv.Handler())
	baseCtx, cancelBase := context.WithCancel(context.Background())
	ts.Config.BaseContext = func(net.Listener) context.Context { return baseCtx }
	ts.Start()

	listenerCtx, cancelListener := context.WithCancel(baseCtx)
	listenerDone := make(chan error, 1)
	go func() {
		listenerDone <- listener.Run(listenerCtx)
	}()
	t.Cleanup(func() {
		cancelBase()
		cancelListener()
		select {
		case err := <-listenerDone:
			if err != nil {
				t.Errorf("listener.Run: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Error("listener.Run did not stop")
		}
		ts.Close()
	})
	return ts
}

func postIntegrationJSON(t *testing.T, client *http.Client, target string, body any, dst any) int {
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
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read POST %s response: %v", target, err)
	}
	if dst != nil {
		if err := json.Unmarshal(data, dst); err != nil {
			t.Fatalf("decode POST %s response (status %d): %v body=%s", target, resp.StatusCode, err, data)
		}
	}
	return resp.StatusCode
}

func openIntegrationSSE(
	t *testing.T,
	client *http.Client,
	target string,
	headers map[string]string,
) (*http.Response, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		cancel()
		t.Fatalf("new SSE request: %v", err)
	}
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	resp, err := client.Do(req)
	if err != nil {
		cancel()
		t.Fatalf("open SSE %s: %v", target, err)
	}
	if resp.StatusCode != http.StatusOK {
		data, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		cancel()
		t.Fatalf("SSE status = %d body=%s", resp.StatusCode, data)
	}
	return resp, cancel
}

func readIntegrationSSEFrames(t *testing.T, reader *bufio.Reader, count int) []integrationSSEFrame {
	t.Helper()
	frames := make([]integrationSSEFrame, 0, count)
	var current integrationSSEFrame
	for len(frames) < count {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read SSE line after %d frames: %v", len(frames), err)
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			if current.ID != "" || current.Event != "" || current.Data != "" {
				frames = append(frames, current)
				current = integrationSSEFrame{}
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		key, value, _ := strings.Cut(line, ":")
		value = strings.TrimPrefix(value, " ")
		switch key {
		case "id":
			current.ID = value
		case "event":
			current.Event = value
		case "data":
			current.Data = value
		}
	}
	return frames
}

func TestSSEDisconnectReconnectReplay(t *testing.T) {
	dsn, queryPool := setupTestDatabase(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	store, err := storage.Open(ctx, dsn)
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(store.Close)

	gatedServer, modelCalled, releaseModel := startGatedModelServer(t)
	worker := startWorkerProcess(t, workerHelperEnv(dsn, "worker-sse", gatedServer.URL+"/v1"))
	apiServer := startIntegrationAPI(t, dsn, store)
	client := apiServer.Client()

	var agent apiAgentCreated
	status := postIntegrationJSON(t, client, apiServer.URL+"/v1/agents", map[string]any{
		"name": "sse reconnect agent",
		"config": harness.AgentConfig{
			Instructions: "say recovered",
			Model:        harness.ModelConfig{Provider: "openai_compatible", Model: "test-model"},
			StopWhen:     harness.StopPolicy{MaxSteps: 5},
		},
	}, &agent)
	if status != http.StatusCreated || agent.ID == "" {
		t.Fatalf("create agent status=%d resp=%+v", status, agent)
	}

	var session apiSessionCreated
	status = postIntegrationJSON(t, client, apiServer.URL+"/v1/sessions", map[string]any{
		"agent_id": agent.ID,
		"title":    "sse reconnect session",
	}, &session)
	if status != http.StatusCreated || session.ID == "" {
		t.Fatalf("create session status=%d resp=%+v", status, session)
	}

	stream1, cancelStream1 := openIntegrationSSE(t, client,
		apiServer.URL+"/v1/sessions/"+session.ID+"/stream", nil)
	reader1 := bufio.NewReader(stream1.Body)

	var input apiInputAccepted
	status = postIntegrationJSON(t, client, apiServer.URL+"/v1/sessions/"+session.ID+"/input",
		map[string]any{"text": "hello"}, &input)
	if status != http.StatusAccepted || input.Event.Sequence != 1 ||
		input.RunID == "" || input.StepID == "" {
		t.Fatalf("submit input status=%d resp=%+v", status, input)
	}

	select {
	case <-modelCalled:
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not start the model call")
	}

	firstFrames := readIntegrationSSEFrames(t, reader1, 1)
	if firstFrames[0].ID != "1" || firstFrames[0].Event != string(events.KindAgentInput) {
		t.Fatalf("first live frame = %+v", firstFrames[0])
	}
	var firstEvent events.Durable
	if err := json.Unmarshal([]byte(firstFrames[0].Data), &firstEvent); err != nil {
		t.Fatalf("decode first live event: %v", err)
	}
	if firstEvent.Sequence != 1 || firstEvent.Kind != events.KindAgentInput ||
		firstEvent.SessionID != session.ID {
		t.Fatalf("first live event = %+v", firstEvent)
	}
	if got := countEvents(t, ctx, queryPool, session.ID, events.KindModelOutput); got != 0 {
		t.Fatalf("model_output count while model blocked = %d, want 0", got)
	}

	// Disconnect the first SSE client while the model is still blocked.
	stream1.Body.Close()
	cancelStream1()

	releaseModel()
	waitForRunStatus(t, ctx, queryPool, input.RunID, "completed", 5*time.Second)

	// Reconnect with Last-Event-ID: replay only the model_output event.
	reconnect, cancelReconnect := openIntegrationSSE(t, client,
		apiServer.URL+"/v1/sessions/"+session.ID+"/stream",
		map[string]string{"Last-Event-ID": "1"})
	reconnectFrames := readIntegrationSSEFrames(t, bufio.NewReader(reconnect.Body), 1)
	reconnect.Body.Close()
	cancelReconnect()
	if reconnectFrames[0].ID != "2" || reconnectFrames[0].Event != string(events.KindModelOutput) {
		t.Fatalf("Last-Event-ID replay frame = %+v", reconnectFrames[0])
	}
	var secondEvent events.Durable
	if err := json.Unmarshal([]byte(reconnectFrames[0].Data), &secondEvent); err != nil {
		t.Fatalf("decode replayed event: %v", err)
	}
	if secondEvent.Sequence != 2 || secondEvent.Kind != events.KindModelOutput ||
		secondEvent.SessionID != session.ID {
		t.Fatalf("replayed event = %+v", secondEvent)
	}

	// Reconnect with after=0: replay the full durable timeline in order.
	replay, cancelReplay := openIntegrationSSE(t, client,
		apiServer.URL+"/v1/sessions/"+session.ID+"/stream?after=0", nil)
	replayFrames := readIntegrationSSEFrames(t, bufio.NewReader(replay.Body), 2)
	replay.Body.Close()
	cancelReplay()
	if got := []string{replayFrames[0].ID, replayFrames[1].ID}; !reflect.DeepEqual(got, []string{"1", "2"}) {
		t.Fatalf("full replay ids = %v, want [1 2]", got)
	}
	if replayFrames[0].Event != string(events.KindAgentInput) ||
		replayFrames[1].Event != string(events.KindModelOutput) {
		t.Fatalf("full replay events = %+v", replayFrames)
	}

	worker.terminate(t)

	if got := countEvents(t, ctx, queryPool, session.ID, events.KindAgentInput); got != 1 {
		t.Errorf("agent_input count = %d, want 1", got)
	}
	if got := countEvents(t, ctx, queryPool, session.ID, events.KindModelOutput); got != 1 {
		t.Fatalf("model_output count = %d, want 1", got)
	}
	kinds, err := listEventKinds(t, ctx, queryPool, session.ID)
	if err != nil {
		t.Fatalf("list event kinds: %v", err)
	}
	wantKinds := []string{string(events.KindAgentInput), string(events.KindModelOutput)}
	if !reflect.DeepEqual(kinds, wantKinds) {
		t.Errorf("event kinds = %v, want %v", kinds, wantKinds)
	}

	assertModelOutputContent(t, ctx, queryPool, session.ID, "recovered")

	var stepStatus string
	if err := queryPool.QueryRow(ctx,
		`SELECT status FROM steps WHERE id = $1::uuid`, input.StepID,
	).Scan(&stepStatus); err != nil {
		t.Fatalf("query step status: %v", err)
	}
	if stepStatus != "succeeded" {
		t.Errorf("step status = %q, want succeeded", stepStatus)
	}
}
