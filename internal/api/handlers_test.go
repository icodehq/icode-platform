// SPDX-License-Identifier: AGPL-3.0-or-later

package api

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/icodehq/icode-platform/internal/buildinfo"
	"github.com/icodehq/icode-platform/internal/events"
	"github.com/icodehq/icode-platform/internal/harness"
	"github.com/icodehq/icode-platform/internal/storage"
)

func TestHealthMetaAndNotFound(t *testing.T) {
	srv := newTestServer(t, &fakeStore{}, Config{}, nil)
	handler := srv.Handler()

	rec := doRequest(t, handler, http.MethodGet, "/healthz", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("healthz status = %d", rec.Code)
	}
	if rec.Header().Get("X-Request-ID") == "" {
		t.Error("healthz response missing X-Request-ID")
	}
	var health map[string]string
	decodeBody(t, rec, &health)
	if health["status"] != "ok" {
		t.Errorf("health = %+v", health)
	}

	rec = doRequest(t, handler, http.MethodGet, "/api/v1/meta", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("meta status = %d", rec.Code)
	}
	var meta map[string]string
	decodeBody(t, rec, &meta)
	if meta["name"] != "icode-platform" || meta["api_version"] != "v1" ||
		meta["version"] != buildinfo.Version {
		t.Errorf("meta = %+v", meta)
	}

	rec = doRequest(t, handler, http.MethodGet, "/missing", "", map[string]string{"X-Request-ID": "req-test"})
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing status = %d", rec.Code)
	}
	if rec.Header().Get("X-Request-ID") != "req-test" {
		t.Errorf("X-Request-ID = %q", rec.Header().Get("X-Request-ID"))
	}
	apiErr := decodeError(t, rec)
	if apiErr.Code != "not_found" || apiErr.RequestID != "req-test" {
		t.Errorf("error = %+v", apiErr)
	}
}

func TestCreateAgent(t *testing.T) {
	store := &fakeStore{}
	srv := newTestServer(t, store, Config{}, nil)
	body := `{"name":" helper ","config":{"instructions":"hi","model":{"provider":"openai_compatible","model":"qwen"},"stop_when":{"max_steps":3}}}`
	rec := doRequest(t, srv.Handler(), http.MethodPost, "/v1/agents", body, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var resp agentResponse
	decodeBody(t, rec, &resp)
	if resp.ID != testAgentID || resp.Name != "helper" || resp.Config.Model.Model != "qwen" || resp.CreatedAt.IsZero() {
		t.Errorf("response = %+v", resp)
	}
	name, cfg := store.agentInput()
	if name != "helper" || cfg.Instructions != "hi" || cfg.StopWhen.MaxSteps != 3 {
		t.Errorf("stored agent = %q %+v", name, cfg)
	}
}

func TestCreateAgentValidation(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{"empty name", `{"name":" ","config":{"model":{"model":"m"}}}`},
		{"missing model", `{"name":"a","config":{}}`},
		{"negative max steps", `{"name":"a","config":{"model":{"model":"m"},"stop_when":{"max_steps":-1}}}`},
		{"negative max tokens", `{"name":"a","config":{"model":{"model":"m","max_output_tokens":-1}}}`},
		{"duplicate tools", `{"name":"a","config":{"model":{"model":"m"},"tools":[{"name":"shell"},{"name":"shell"}]}}`},
		{"empty tool name", `{"name":"a","config":{"model":{"model":"m"},"tools":[{"name":" "}]}}`},
		{"invalid approval mode", `{"name":"a","config":{"model":{"model":"m"},"tools":[{"name":"shell","approval_mode":"sometimes"}]}}`},
		{"malformed json", `{"name":`},
		{"trailing json", `{"name":"a","config":{"model":{"model":"m"}}}{"extra":1}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeStore{}
			srv := newTestServer(t, store, Config{}, nil)
			rec := doRequest(t, srv.Handler(), http.MethodPost, "/v1/agents", tc.body, nil)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
			}
			if apiErr := decodeError(t, rec); apiErr.Code != "invalid_request" {
				t.Errorf("error = %+v", apiErr)
			}
			if name, _ := store.agentInput(); name != "" {
				t.Errorf("store called with name %q on invalid request", name)
			}
		})
	}
}

func TestCreateAgentContentTypeAndStoreError(t *testing.T) {
	body := `{"name":"a","config":{"model":{"model":"m"}}}`
	store := &fakeStore{}
	srv := newTestServer(t, store, Config{}, nil)
	rec := doRequest(t, srv.Handler(), http.MethodPost, "/v1/agents", body, map[string]string{
		"Content-Type": "text/plain",
	})
	if rec.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("status = %d, want 415", rec.Code)
	}
	if apiErr := decodeError(t, rec); apiErr.Code != "unsupported_media_type" {
		t.Errorf("error = %+v", apiErr)
	}

	store.createAgentErr = errors.New("database down")
	rec = doRequest(t, srv.Handler(), http.MethodPost, "/v1/agents", body, nil)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
	if strings.Contains(rec.Body.String(), "database down") {
		t.Errorf("internal error leaked: %s", rec.Body.String())
	}
	if apiErr := decodeError(t, rec); apiErr.Code != "internal_error" {
		t.Errorf("error = %+v", apiErr)
	}
}

func TestCreateSession(t *testing.T) {
	store := &fakeStore{agent: storage.Agent{ID: testAgentID, Name: "agent"}}
	srv := newTestServer(t, store, Config{}, nil)
	body := fmt.Sprintf(`{"agent_id":%q,"title":" chat "}`, testAgentID)
	rec := doRequest(t, srv.Handler(), http.MethodPost, "/v1/sessions", body, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var resp sessionResponse
	decodeBody(t, rec, &resp)
	if resp.ID != testSessionID || resp.AgentID != testAgentID || resp.Title != "chat" || resp.Status != "active" {
		t.Errorf("response = %+v", resp)
	}
	agentID, title := store.sessionInput()
	if agentID != testAgentID || title != "chat" {
		t.Errorf("stored session input = %q %q", agentID, title)
	}

	rec = doRequest(t, srv.Handler(), http.MethodPost, "/v1/sessions", `{"agent_id":"not-a-uuid"}`, nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid uuid status = %d", rec.Code)
	}
	if apiErr := decodeError(t, rec); apiErr.Code != "invalid_request" {
		t.Errorf("error = %+v", apiErr)
	}

	store.agent = storage.Agent{}
	rec = doRequest(t, srv.Handler(), http.MethodPost, "/v1/sessions", body, nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("unknown agent status = %d", rec.Code)
	}
	if apiErr := decodeError(t, rec); apiErr.Code != "agent_not_found" {
		t.Errorf("error = %+v", apiErr)
	}
}

func TestSubmitInput(t *testing.T) {
	store := &fakeStore{}
	srv := newTestServer(t, store, Config{}, nil)
	target := "/v1/sessions/" + testSessionID + "/input"
	rec := doRequest(t, srv.Handler(), http.MethodPost, target, `{"text":"hello"}`, map[string]string{
		"Idempotency-Key": "idem-1",
	})
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var resp inputResponse
	decodeBody(t, rec, &resp)
	if resp.Event.Sequence != 1 || resp.Event.Kind != events.KindAgentInput ||
		resp.RunID != testRunID || resp.StepID != testStepID || resp.Deduplicated {
		t.Errorf("response = %+v", resp)
	}
	sessionID, input, key := store.input()
	if sessionID != testSessionID || key != "idem-1" || input.Kind != harness.AgentInputKindMessage ||
		len(input.Content) != 1 || input.Content[0].Text != "hello" {
		t.Errorf("stored input = %q %+v %q", sessionID, input, key)
	}

	// Content-block form.
	rec = doRequest(t, srv.Handler(), http.MethodPost, target,
		`{"kind":"message","content":[{"type":"text","text":"a"},{"type":"text","text":"b"}]}`, nil)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("content status = %d, body = %s", rec.Code, rec.Body.String())
	}
	_, input, _ = store.input()
	if len(input.Content) != 2 || input.Content[1].Text != "b" {
		t.Errorf("content input = %+v", input.Content)
	}

	// Deduplicated response.
	dupStore := &fakeStore{inputResult: storage.InputResult{
		Event: events.Durable{
			ID: "evt-dup", SessionID: testSessionID, Sequence: 7,
			Kind: events.KindAgentInput, Payload: []byte(`{"kind":"message"}`),
		},
		RunID:        testRunID,
		StepID:       testStepID,
		Deduplicated: true,
	}}
	dupSrv := newTestServer(t, dupStore, Config{}, nil)
	rec = doRequest(t, dupSrv.Handler(), http.MethodPost, target, `{"text":"hello"}`, nil)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("duplicate status = %d", rec.Code)
	}
	var dupResp inputResponse
	decodeBody(t, rec, &dupResp)
	if !dupResp.Deduplicated || dupResp.Event.Sequence != 7 {
		t.Errorf("duplicate response = %+v", dupResp)
	}
}

func TestSubmitInputValidation(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{"unsupported kind", `{"kind":"cancel","text":"hi"}`},
		{"text and content", `{"text":"hi","content":[{"type":"text","text":"x"}]}`},
		{"non-text block", `{"content":[{"type":"tool_result","text":"x"}]}`},
		{"blank content", `{"content":[{"type":"text","text":" "}]}`},
		{"missing content", `{}`},
		{"trailing json", `{"text":"hi"}{"extra":1}`},
		{"malformed json", `{`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := newTestServer(t, &fakeStore{}, Config{}, nil)
			rec := doRequest(t, srv.Handler(), http.MethodPost,
				"/v1/sessions/"+testSessionID+"/input", tc.body, nil)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
			}
			if apiErr := decodeError(t, rec); apiErr.Code != "invalid_request" {
				t.Errorf("error = %+v", apiErr)
			}
		})
	}

	srv := newTestServer(t, &fakeStore{}, Config{}, nil)
	rec := doRequest(t, srv.Handler(), http.MethodPost, "/v1/sessions/not-a-uuid/input", `{"text":"hi"}`, nil)
	if rec.Code != http.StatusBadRequest {
		t.Errorf("invalid session id status = %d", rec.Code)
	}
	rec = doRequest(t, srv.Handler(), http.MethodPost, "/v1/sessions/"+testSessionID+"/input",
		`{"text":"hi"}`, map[string]string{"Idempotency-Key": strings.Repeat("k", 256)})
	if rec.Code != http.StatusBadRequest {
		t.Errorf("long idempotency key status = %d", rec.Code)
	}
	rec = doRequest(t, srv.Handler(), http.MethodPost, "/v1/sessions/"+testSessionID+"/input",
		`{"text":"hi"}`, map[string]string{"Content-Type": "text/plain"})
	if rec.Code != http.StatusUnsupportedMediaType {
		t.Errorf("wrong content type status = %d", rec.Code)
	}
}

func TestSubmitInputStorageErrors(t *testing.T) {
	cases := []struct {
		name       string
		err        error
		wantStatus int
		wantCode   string
	}{
		{"not found", storage.ErrNotFound, http.StatusNotFound, "session_not_found"},
		{"run busy", storage.ErrRunBusy, http.StatusConflict, "run_busy"},
		{"invalid state", storage.ErrInvalidState, http.StatusConflict, "session_not_active"},
		{"internal", errors.New("database down"), http.StatusInternalServerError, "internal_error"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeStore{inputErr: tc.err}
			srv := newTestServer(t, store, Config{}, nil)
			rec := doRequest(t, srv.Handler(), http.MethodPost,
				"/v1/sessions/"+testSessionID+"/input", `{"text":"hi"}`, nil)
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d; body = %s", rec.Code, tc.wantStatus, rec.Body.String())
			}
			if apiErr := decodeError(t, rec); apiErr.Code != tc.wantCode {
				t.Errorf("error = %+v, want code %q", apiErr, tc.wantCode)
			}
			if tc.wantStatus == http.StatusInternalServerError && strings.Contains(rec.Body.String(), "database down") {
				t.Errorf("internal error leaked: %s", rec.Body.String())
			}
		})
	}
}
