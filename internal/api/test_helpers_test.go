// SPDX-License-Identifier: AGPL-3.0-or-later

package api

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/icodehq/icode-platform/internal/events"
	"github.com/icodehq/icode-platform/internal/harness"
	"github.com/icodehq/icode-platform/internal/storage"
)

const (
	testAgentID   = "11111111-1111-1111-1111-111111111111"
	testSessionID = "22222222-2222-2222-2222-222222222222"
	testRunID     = "33333333-3333-3333-3333-333333333333"
	testStepID    = "44444444-4444-4444-4444-444444444444"
)

var testTime = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

type fakeStore struct {
	mu sync.Mutex

	agent            storage.Agent
	agentErr         error
	createdAgentName string
	createdAgentCfg  harness.AgentConfig
	createAgentErr   error

	session            storage.Session
	sessionErr         error
	createSessionErr   error
	lastSessionAgentID string
	lastSessionTitle   string

	inputResult      storage.InputResult
	inputErr         error
	lastInputSession string
	lastInput        harness.AgentInputPayload
	lastIdempotency  string

	events    []events.Durable
	eventsErr error
	listAfter []int64
	listCalls int
}

func (s *fakeStore) CreateAgent(_ context.Context, name string, cfg harness.AgentConfig) (storage.Agent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.createdAgentName = name
	s.createdAgentCfg = cfg
	if s.createAgentErr != nil {
		return storage.Agent{}, s.createAgentErr
	}
	if s.agent.ID == "" {
		s.agent = storage.Agent{ID: testAgentID, Name: name, Config: cfg, CreatedAt: testTime}
	}
	return s.agent, nil
}

func (s *fakeStore) GetAgent(_ context.Context, id string) (storage.Agent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.agentErr != nil {
		return storage.Agent{}, s.agentErr
	}
	if s.agent.ID == "" || s.agent.ID != id {
		return storage.Agent{}, storage.ErrNotFound
	}
	return s.agent, nil
}

func (s *fakeStore) CreateSession(_ context.Context, agentID, title string) (storage.Session, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastSessionAgentID = agentID
	s.lastSessionTitle = title
	if s.createSessionErr != nil {
		return storage.Session{}, s.createSessionErr
	}
	if s.session.ID == "" {
		s.session = storage.Session{
			ID:           testSessionID,
			AgentID:      agentID,
			Title:        title,
			Status:       "active",
			NextSequence: 1,
			CreatedAt:    testTime,
			UpdatedAt:    testTime,
		}
	}
	return s.session, nil
}

func (s *fakeStore) GetSession(_ context.Context, id string) (storage.Session, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sessionErr != nil {
		return storage.Session{}, s.sessionErr
	}
	if s.session.ID == "" || s.session.ID != id {
		return storage.Session{}, storage.ErrNotFound
	}
	return s.session, nil
}

func (s *fakeStore) SubmitInput(
	_ context.Context,
	sessionID string,
	input harness.AgentInputPayload,
	idempotencyKey string,
) (storage.InputResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastInputSession = sessionID
	s.lastInput = input
	s.lastIdempotency = idempotencyKey
	if s.inputErr != nil {
		return storage.InputResult{}, s.inputErr
	}
	if s.inputResult.Event.Kind == "" {
		payload, _ := json.Marshal(input)
		s.inputResult.Event = events.Durable{
			ID:        "55555555-5555-5555-5555-555555555555",
			SessionID: sessionID,
			Sequence:  1,
			RunID:     testRunID,
			Kind:      events.KindAgentInput,
			Payload:   payload,
			CreatedAt: testTime,
		}
		s.inputResult.RunID = testRunID
		s.inputResult.StepID = testStepID
	}
	return s.inputResult, nil
}

func (s *fakeStore) ListEvents(
	_ context.Context,
	sessionID string,
	afterSequence int64,
	limit int,
) ([]events.Durable, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.listCalls++
	s.listAfter = append(s.listAfter, afterSequence)
	if s.eventsErr != nil {
		return nil, s.eventsErr
	}
	out := make([]events.Durable, 0, len(s.events))
	for _, ev := range s.events {
		if ev.SessionID == sessionID && ev.Sequence > afterSequence {
			out = append(out, ev)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Sequence < out[j].Sequence })
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *fakeStore) appendEvent(ev events.Durable) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, ev)
}

func (s *fakeStore) agentInput() (string, harness.AgentConfig) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.createdAgentName, s.createdAgentCfg
}

func (s *fakeStore) sessionInput() (string, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastSessionAgentID, s.lastSessionTitle
}

func (s *fakeStore) input() (string, harness.AgentInputPayload, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastInputSession, s.lastInput, s.lastIdempotency
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func newTestServer(t *testing.T, store Store, cfg Config, hub *WakeupHub) *Server {
	t.Helper()
	srv, err := New(cfg, Deps{
		Store:  store,
		Logger: discardLogger(),
		Hub:    hub,
	})
	if err != nil {
		t.Fatalf("api.New: %v", err)
	}
	return srv
}

func doRequest(
	t *testing.T,
	handler http.Handler,
	method, target, body string,
	headers map[string]string,
) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func decodeBody(t *testing.T, rec *httptest.ResponseRecorder, dst any) {
	t.Helper()
	if err := json.Unmarshal(rec.Body.Bytes(), dst); err != nil {
		t.Fatalf("decode response %q: %v", rec.Body.String(), err)
	}
}

func decodeError(t *testing.T, rec *httptest.ResponseRecorder) apiError {
	t.Helper()
	var env errorEnvelope
	decodeBody(t, rec, &env)
	return env.Error
}

type sseFrame struct {
	ID    string
	Event string
	Data  string
}

func newStreamServer(t *testing.T, srv *Server) (*httptest.Server, context.CancelFunc) {
	t.Helper()
	ts := httptest.NewUnstartedServer(srv.Handler())
	baseCtx, cancel := context.WithCancel(context.Background())
	ts.Config.BaseContext = func(net.Listener) context.Context { return baseCtx }
	ts.Start()
	t.Cleanup(func() {
		cancel()
		ts.Close()
	})
	return ts, cancel
}

func openStream(t *testing.T, ts *httptest.Server, target string, headers map[string]string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, ts.URL+target, nil)
	if err != nil {
		t.Fatalf("new stream request: %v", err)
	}
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		t.Fatalf("stream status = %d, body = %s", resp.StatusCode, body)
	}
	return resp
}

func readSSEFrames(t *testing.T, reader *bufio.Reader, count int) []sseFrame {
	t.Helper()
	frames := make([]sseFrame, 0, count)
	var current sseFrame
	for len(frames) < count {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read SSE line after %d frames: %v", len(frames), err)
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			if current.ID != "" || current.Event != "" || current.Data != "" {
				frames = append(frames, current)
				current = sseFrame{}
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
