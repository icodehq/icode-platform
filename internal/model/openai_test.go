// SPDX-License-Identifier: AGPL-3.0-or-later

package model

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/icodehq/icode-platform/internal/harness"
)

type capturedOpenAIRequest struct {
	path   string
	header http.Header
	body   openAIRequest
}

func openAITestRequest() harness.ModelRequest {
	return harness.ModelRequest{
		Config: harness.ModelConfig{Model: "gpt-test"},
		Messages: []harness.Message{{
			Role:    harness.RoleUser,
			Content: []harness.ContentBlock{{Type: harness.ContentTypeText, Text: "hi"}},
		}},
	}
}

func TestOpenAICompatibleStreamsTextAndUsage(t *testing.T) {
	capturedCh := make(chan capturedOpenAIRequest, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body openAIRequest
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode request: %v", err)
		}
		capturedCh <- capturedOpenAIRequest{path: r.URL.Path, header: r.Header.Clone(), body: body}
		writeSSE(t, w,
			"data: {\"error\":null,\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"Hel\"}}]}\n\n",
			"data: {\"choices\":[{\"delta\":{\"content\":\"lo\"},\"finish_reason\":\"stop\"}]}\n\n",
			"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":12,\"completion_tokens\":5,\"prompt_tokens_details\":{\"cached_tokens\":3},\"completion_tokens_details\":{\"reasoning_tokens\":2}}}\n\n",
			"data: [DONE]\n\n",
		)
	}))
	defer server.Close()

	adapter, err := NewOpenAICompatible(server.URL+"/v1", "sk-test")
	if err != nil {
		t.Fatalf("NewOpenAICompatible: %v", err)
	}
	var parts []harness.StreamPart
	resp, err := adapter.Call(context.Background(), harness.ModelRequest{
		Config:       harness.ModelConfig{Model: "gpt-test", MaxOutputTokens: 256},
		Instructions: "Be helpful.",
		Messages: []harness.Message{{
			Role:    harness.RoleUser,
			Content: []harness.ContentBlock{{Type: harness.ContentTypeText, Text: "Hi"}},
		}},
	}, func(part harness.StreamPart) {
		parts = append(parts, part)
	})
	if err != nil {
		t.Fatalf("Call: %v", err)
	}

	got := <-capturedCh
	if got.path != "/v1/chat/completions" {
		t.Errorf("path = %q, want /v1/chat/completions", got.path)
	}
	if got.header.Get("Authorization") != "Bearer sk-test" {
		t.Errorf("Authorization = %q", got.header.Get("Authorization"))
	}
	if got.header.Get("User-Agent") != defaultUserAgent {
		t.Errorf("User-Agent = %q, want %q", got.header.Get("User-Agent"), defaultUserAgent)
	}
	if got.header.Get("Content-Type") != "application/json" {
		t.Errorf("Content-Type = %q", got.header.Get("Content-Type"))
	}
	if got.body.Model != "gpt-test" {
		t.Errorf("model = %q", got.body.Model)
	}
	if !got.body.Stream {
		t.Error("stream = false, want true")
	}
	if got.body.MaxTokens != 256 {
		t.Errorf("max_tokens = %d, want 256", got.body.MaxTokens)
	}
	if got.body.StreamOptions == nil || !got.body.StreamOptions.IncludeUsage {
		t.Errorf("stream_options = %+v, want include_usage=true", got.body.StreamOptions)
	}
	if len(got.body.Messages) != 2 {
		t.Fatalf("messages len = %d, want 2", len(got.body.Messages))
	}
	if got.body.Messages[0].Role != "system" || got.body.Messages[0].Content != "Be helpful." {
		t.Errorf("messages[0] = %+v", got.body.Messages[0])
	}
	if got.body.Messages[1].Role != "user" || got.body.Messages[1].Content != "Hi" {
		t.Errorf("messages[1] = %+v", got.body.Messages[1])
	}

	if len(resp.Content) != 1 || resp.Content[0].Type != harness.ContentTypeText || resp.Content[0].Text != "Hello" {
		t.Fatalf("content = %+v, want single text block Hello", resp.Content)
	}
	if resp.FinishReason != harness.FinishStop {
		t.Errorf("finish reason = %q, want %q", resp.FinishReason, harness.FinishStop)
	}
	wantUsage := harness.Usage{InputTokens: 12, OutputTokens: 5, CachedInputTokens: 3, ReasoningTokens: 2}
	if resp.Usage != wantUsage {
		t.Errorf("usage = %+v, want %+v", resp.Usage, wantUsage)
	}
	if len(parts) != 2 {
		t.Fatalf("parts = %#v, want 2 text deltas", parts)
	}
	for i, want := range []string{"Hel", "lo"} {
		if parts[i].Type != harness.StreamTextDelta || parts[i].Text != want {
			t.Errorf("parts[%d] = %+v, want text-delta %q", i, parts[i], want)
		}
	}
}

func TestOpenAICompatibleStreamsToolCalls(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeSSE(t, w,
			"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"type\":\"function\",\"function\":{\"name\":\"search\",\"arguments\":\"{\\\"q\\\":\"}}]}}]}\n\n",
			"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"\\\"golang\\\"}\"}}]}}]}\n\n",
			"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":1,\"id\":\"call_2\",\"type\":\"function\",\"function\":{\"name\":\"calc\",\"arguments\":\"{\\\"expr\\\":\\\"1+1\\\"}\"}}]}}]}\n\n",
			"data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n",
			"data: [DONE]\n\n",
		)
	}))
	defer server.Close()

	adapter, err := NewOpenAICompatible(server.URL, "")
	if err != nil {
		t.Fatalf("NewOpenAICompatible: %v", err)
	}
	var parts []harness.StreamPart
	resp, err := adapter.Call(context.Background(), openAITestRequest(), func(part harness.StreamPart) {
		parts = append(parts, part)
	})
	if err != nil {
		t.Fatalf("Call: %v", err)
	}

	if resp.FinishReason != harness.FinishToolCalls {
		t.Errorf("finish reason = %q, want %q", resp.FinishReason, harness.FinishToolCalls)
	}
	if len(resp.Content) != 2 {
		t.Fatalf("content = %+v, want 2 tool calls", resp.Content)
	}
	want := []harness.ContentBlock{
		{Type: harness.ContentTypeToolCall, CallID: "call_1", Name: "search", Arguments: json.RawMessage(`{"q":"golang"}`)},
		{Type: harness.ContentTypeToolCall, CallID: "call_2", Name: "calc", Arguments: json.RawMessage(`{"expr":"1+1"}`)},
	}
	for i := range want {
		if !reflect.DeepEqual(resp.Content[i], want[i]) {
			t.Errorf("content[%d] = %+v, want %+v", i, resp.Content[i], want[i])
		}
	}
	if got := streamPartTypes(parts); !reflect.DeepEqual(got, []harness.StreamPartType{
		harness.StreamToolInputDelta,
		harness.StreamToolInputDelta,
		harness.StreamToolInputDelta,
	}) {
		t.Fatalf("part types = %v", got)
	}
	if parts[0].CallID != "call_1" || parts[0].Name != "search" || parts[0].Text != `{"q":` {
		t.Errorf("parts[0] = %+v", parts[0])
	}
	if parts[1].CallID != "call_1" || parts[1].Text != `"golang"}` {
		t.Errorf("parts[1] = %+v", parts[1])
	}
	if parts[2].CallID != "call_2" || parts[2].Name != "calc" || parts[2].Text != `{"expr":"1+1"}` {
		t.Errorf("parts[2] = %+v", parts[2])
	}
}

func TestOpenAICompatibleConvertsConversation(t *testing.T) {
	capturedCh := make(chan capturedOpenAIRequest, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body openAIRequest
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode request: %v", err)
		}
		capturedCh <- capturedOpenAIRequest{path: r.URL.Path, header: r.Header.Clone(), body: body}
		writeSSE(t, w,
			"data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n",
			"data: [DONE]\n\n",
		)
	}))
	defer server.Close()

	schema := json.RawMessage(`{"type":"object","properties":{"q":{"type":"string"}}}`)
	req := harness.ModelRequest{
		Config:       harness.ModelConfig{Model: "gpt-test", MaxOutputTokens: 128},
		Instructions: "instr",
		Messages: []harness.Message{
			{Role: harness.RoleSystem, Content: []harness.ContentBlock{{Type: harness.ContentTypeText, Text: "sys"}}},
			{Role: harness.RoleUser, Content: []harness.ContentBlock{{Type: harness.ContentTypeText, Text: "hi"}}},
			{Role: harness.RoleAssistant, Content: []harness.ContentBlock{
				{Type: harness.ContentTypeText, Text: "calling"},
				{Type: harness.ContentTypeToolCall, CallID: "call_1", Name: "search", Arguments: json.RawMessage(`{"q":"x"}`)},
			}},
			{Role: harness.RoleTool, Content: []harness.ContentBlock{
				{Type: harness.ContentTypeToolResult, CallID: "call_1", Status: "ok", Output: json.RawMessage(`"found"`)},
			}},
			{Role: harness.RoleTool, Content: []harness.ContentBlock{
				{Type: harness.ContentTypeToolResult, CallID: "call_2", Status: "denied", Error: "blocked"},
			}},
			{Role: harness.RoleUser, Content: []harness.ContentBlock{{Type: harness.ContentTypeText, Text: "next"}}},
		},
		Tools: []harness.ToolDefinition{{Name: "search", Description: "Search", InputSchema: schema}},
	}

	adapter, err := NewOpenAICompatible(server.URL, "")
	if err != nil {
		t.Fatalf("NewOpenAICompatible: %v", err)
	}
	if _, err := adapter.Call(context.Background(), req, nil); err != nil {
		t.Fatalf("Call: %v", err)
	}
	got := (<-capturedCh).body

	if len(got.Messages) != 7 {
		t.Fatalf("messages len = %d, want 7: %+v", len(got.Messages), got.Messages)
	}
	if got.Messages[0].Role != "system" || got.Messages[0].Content != "instr" {
		t.Errorf("messages[0] = %+v", got.Messages[0])
	}
	if got.Messages[1].Role != "system" || got.Messages[1].Content != "sys" {
		t.Errorf("messages[1] = %+v", got.Messages[1])
	}
	if got.Messages[2].Role != "user" || got.Messages[2].Content != "hi" {
		t.Errorf("messages[2] = %+v", got.Messages[2])
	}
	assistant := got.Messages[3]
	if assistant.Role != "assistant" || assistant.Content != "calling" || len(assistant.ToolCalls) != 1 {
		t.Fatalf("messages[3] = %+v", assistant)
	}
	tc := assistant.ToolCalls[0]
	if tc.ID != "call_1" || tc.Type != "function" || tc.Function.Name != "search" || tc.Function.Arguments != `{"q":"x"}` {
		t.Errorf("tool call = %+v", tc)
	}
	if got.Messages[4].Role != "tool" || got.Messages[4].ToolCallID != "call_1" || got.Messages[4].Content != "found" {
		t.Errorf("messages[4] = %+v", got.Messages[4])
	}
	if got.Messages[5].Role != "tool" || got.Messages[5].ToolCallID != "call_2" || got.Messages[5].Content != "blocked" {
		t.Errorf("messages[5] = %+v", got.Messages[5])
	}
	if got.Messages[6].Role != "user" || got.Messages[6].Content != "next" {
		t.Errorf("messages[6] = %+v", got.Messages[6])
	}
	if got.MaxTokens != 128 {
		t.Errorf("max_tokens = %d, want 128", got.MaxTokens)
	}
	if len(got.Tools) != 1 {
		t.Fatalf("tools len = %d, want 1", len(got.Tools))
	}
	if got.Tools[0].Type != "function" || got.Tools[0].Function.Name != "search" ||
		got.Tools[0].Function.Description != "Search" || string(got.Tools[0].Function.Parameters) != string(schema) {
		t.Errorf("tool = %+v", got.Tools[0])
	}
}

func TestOpenAICompatibleNonStreamJSON(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{
			"error": null,
			"choices": [{
				"message": {
					"content": "hi",
					"reasoning_content": "think",
					"tool_calls": [{"id":"c1","type":"function","function":{"name":"look","arguments":"{\"a\":1}"}}]
				},
				"finish_reason": "tool_calls"
			}],
			"usage": {"prompt_tokens": 4, "completion_tokens": 6}
		}`)
	}))
	defer server.Close()

	adapter, err := NewOpenAICompatible(server.URL, "")
	if err != nil {
		t.Fatalf("NewOpenAICompatible: %v", err)
	}
	resp, err := adapter.Call(context.Background(), openAITestRequest(), nil)
	if err != nil {
		t.Fatalf("Call: %v", err)
	}
	if resp.FinishReason != harness.FinishToolCalls {
		t.Errorf("finish reason = %q, want tool_calls", resp.FinishReason)
	}
	wantContent := []harness.ContentBlock{
		{Type: harness.ContentTypeThinking, Text: "think"},
		{Type: harness.ContentTypeText, Text: "hi"},
		{Type: harness.ContentTypeToolCall, CallID: "c1", Name: "look", Arguments: json.RawMessage(`{"a":1}`)},
	}
	if !reflect.DeepEqual(resp.Content, wantContent) {
		t.Errorf("content = %+v, want %+v", resp.Content, wantContent)
	}
	if resp.Usage != (harness.Usage{InputTokens: 4, OutputTokens: 6}) {
		t.Errorf("usage = %+v", resp.Usage)
	}
}

func TestOpenAICompatibleRejectsInvalidNonStreamResponse(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{"bad tool arguments", `{"choices":[{"message":{"tool_calls":[{"id":"c1","function":{"name":"look","arguments":"[1]"}}]},"finish_reason":"tool_calls"}]}`},
		{"missing tool id", `{"choices":[{"message":{"tool_calls":[{"function":{"name":"look","arguments":"{}"}}]},"finish_reason":"tool_calls"}]}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprint(w, tc.body)
			}))
			defer server.Close()
			adapter, err := NewOpenAICompatible(server.URL, "")
			if err != nil {
				t.Fatalf("NewOpenAICompatible: %v", err)
			}
			_, err = adapter.Call(context.Background(), openAITestRequest(), nil)
			modelErr := asModelError(t, err)
			if modelErr.Code != "invalid_response" || !modelErr.Retryable {
				t.Errorf("error = %+v, want invalid_response retryable", modelErr)
			}
		})
	}
}

func TestOpenAICompatibleHTTPErrors(t *testing.T) {
	cases := []struct {
		name        string
		status      int
		body        string
		wantCode    string
		wantMessage string
		retryable   bool
	}{
		{
			name:        "rate limited",
			status:      http.StatusTooManyRequests,
			body:        `{"error":{"message":"slow down","type":"rate_limit_error","code":"rate_limit_exceeded"}}`,
			wantCode:    "rate_limit_exceeded",
			wantMessage: "slow down",
			retryable:   true,
		},
		{
			name:        "bad request",
			status:      http.StatusBadRequest,
			body:        `{"error":{"message":"bad key","type":"invalid_request_error","code":"invalid_api_key"}}`,
			wantCode:    "invalid_api_key",
			wantMessage: "bad key",
			retryable:   false,
		},
		{
			name:        "unavailable",
			status:      http.StatusServiceUnavailable,
			body:        `unavailable`,
			wantCode:    "openai_compatible_http_503",
			wantMessage: "unavailable",
			retryable:   true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				fmt.Fprint(w, tc.body)
			}))
			defer server.Close()
			adapter, err := NewOpenAICompatible(server.URL, "")
			if err != nil {
				t.Fatalf("NewOpenAICompatible: %v", err)
			}
			_, err = adapter.Call(context.Background(), openAITestRequest(), nil)
			modelErr := asModelError(t, err)
			if modelErr.Code != tc.wantCode || modelErr.Message != tc.wantMessage || modelErr.Retryable != tc.retryable {
				t.Errorf("error = %+v, want code=%q message=%q retryable=%v", modelErr, tc.wantCode, tc.wantMessage, tc.retryable)
			}
		})
	}
}

func TestOpenAICompatibleStreamErrors(t *testing.T) {
	cases := []struct {
		name      string
		chunk     string
		wantCode  string
		retryable bool
	}{
		{
			name:      "error event",
			chunk:     "data: {\"error\":{\"message\":\"upstream broke\",\"type\":\"server_error\"}}\n\n",
			wantCode:  "server_error",
			retryable: true,
		},
		{
			name:      "malformed chunk",
			chunk:     "data: {not json}\n\n",
			wantCode:  "invalid_response",
			retryable: true,
		},
		{
			name:      "empty stream",
			chunk:     "data: [DONE]\n\n",
			wantCode:  "invalid_response",
			retryable: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				writeSSE(t, w, tc.chunk)
			}))
			defer server.Close()
			adapter, err := NewOpenAICompatible(server.URL, "")
			if err != nil {
				t.Fatalf("NewOpenAICompatible: %v", err)
			}
			_, err = adapter.Call(context.Background(), openAITestRequest(), nil)
			modelErr := asModelError(t, err)
			if modelErr.Code != tc.wantCode || modelErr.Retryable != tc.retryable {
				t.Errorf("error = %+v, want code=%q retryable=%v", modelErr, tc.wantCode, tc.retryable)
			}
		})
	}
}

func TestOpenAICompatibleContextCancellation(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"x\"}}]}\n\n")
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		<-release
	}))
	defer server.Close()
	defer close(release)

	adapter, err := NewOpenAICompatible(server.URL, "")
	if err != nil {
		t.Fatalf("NewOpenAICompatible: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	gotPart := make(chan struct{}, 1)
	done := make(chan error, 1)
	go func() {
		_, err := adapter.Call(ctx, openAITestRequest(), func(part harness.StreamPart) {
			if part.Type == harness.StreamTextDelta {
				select {
				case gotPart <- struct{}{}:
				default:
				}
			}
		})
		done <- err
	}()

	select {
	case <-gotPart:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for streamed part")
	}
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Call did not return after context cancellation")
	}
}

func TestOpenAIBuildRequestValidation(t *testing.T) {
	userMsg := []harness.Message{{
		Role:    harness.RoleUser,
		Content: []harness.ContentBlock{{Type: harness.ContentTypeText, Text: "hi"}},
	}}
	cases := []struct {
		name string
		req  harness.ModelRequest
	}{
		{
			name: "missing model",
			req:  harness.ModelRequest{Messages: userMsg},
		},
		{
			name: "non-object tool schema",
			req: harness.ModelRequest{
				Config:   harness.ModelConfig{Model: "m"},
				Messages: userMsg,
				Tools:    []harness.ToolDefinition{{Name: "t", InputSchema: json.RawMessage(`[]`)}},
			},
		},
		{
			name: "assistant tool call with non-object arguments",
			req: harness.ModelRequest{
				Config: harness.ModelConfig{Model: "m"},
				Messages: []harness.Message{{
					Role: harness.RoleAssistant,
					Content: []harness.ContentBlock{{
						Type: harness.ContentTypeToolCall, CallID: "c1", Name: "t", Arguments: json.RawMessage(`"str"`),
					}},
				}},
			},
		},
		{
			name: "tool result missing call id",
			req: harness.ModelRequest{
				Config: harness.ModelConfig{Model: "m"},
				Messages: []harness.Message{{
					Role:    harness.RoleTool,
					Content: []harness.ContentBlock{{Type: harness.ContentTypeToolResult, Status: "ok"}},
				}},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := buildOpenAIRequest(tc.req); err == nil {
				t.Fatal("expected error, got nil")
			}
		})
	}
}

func TestNewOpenAICompatibleRequiresBaseURL(t *testing.T) {
	if _, err := NewOpenAICompatible("  ", "key"); err == nil {
		t.Fatal("expected error for empty base URL")
	}
}

func TestOpenAICompatibleToolResultJSONObject(t *testing.T) {
	capturedCh := make(chan capturedOpenAIRequest, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body openAIRequest
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode request: %v", err)
		}
		capturedCh <- capturedOpenAIRequest{body: body}
		writeSSE(t, w,
			"data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n",
			"data: [DONE]\n\n",
		)
	}))
	defer server.Close()

	adapter, err := NewOpenAICompatible(server.URL, "")
	if err != nil {
		t.Fatalf("NewOpenAICompatible: %v", err)
	}
	_, err = adapter.Call(context.Background(), harness.ModelRequest{
		Config: harness.ModelConfig{Model: "m"},
		Messages: []harness.Message{{
			Role: harness.RoleTool,
			Content: []harness.ContentBlock{{
				Type:   harness.ContentTypeToolResult,
				CallID: "c1",
				Status: "ok",
				Output: json.RawMessage(`{"rows":1}`),
			}},
		}},
	}, nil)
	if err != nil {
		t.Fatalf("Call: %v", err)
	}
	got := <-capturedCh
	if got.body.Messages[0].Content != `{"rows":1}` {
		t.Errorf("tool content = %#v, want raw JSON object", got.body.Messages[0].Content)
	}
	if got.body.Messages[0].Role != "tool" {
		t.Errorf("role = %q, want tool", got.body.Messages[0].Role)
	}
}
