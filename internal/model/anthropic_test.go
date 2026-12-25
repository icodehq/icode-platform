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

type capturedAnthropicRequest struct {
	path   string
	header http.Header
	body   anthropicRequest
}

func anthropicTestRequest() harness.ModelRequest {
	return harness.ModelRequest{
		Config: harness.ModelConfig{Model: "claude-test"},
		Messages: []harness.Message{{
			Role:    harness.RoleUser,
			Content: []harness.ContentBlock{{Type: harness.ContentTypeText, Text: "hi"}},
		}},
	}
}

func anthropicSSE(event, data string) string {
	return "event: " + event + "\ndata: " + data + "\n\n"
}

func TestAnthropicStreamsTextAndUsage(t *testing.T) {
	capturedCh := make(chan capturedAnthropicRequest, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body anthropicRequest
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode request: %v", err)
		}
		capturedCh <- capturedAnthropicRequest{path: r.URL.Path, header: r.Header.Clone(), body: body}
		writeSSE(t, w,
			anthropicSSE("message_start", `{"type":"message_start","message":{"id":"msg_1","type":"message","role":"assistant","model":"claude-test","content":[],"stop_reason":null,"usage":{"input_tokens":10,"cache_creation_input_tokens":2,"cache_read_input_tokens":5,"output_tokens":1}}}`),
			anthropicSSE("ping", `{"type":"ping"}`),
			anthropicSSE("content_block_start", `{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`),
			anthropicSSE("content_block_delta", `{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Hel"}}`),
			anthropicSSE("content_block_delta", `{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"lo"}}`),
			anthropicSSE("content_block_stop", `{"type":"content_block_stop","index":0}`),
			anthropicSSE("message_delta", `{"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":7}}`),
			anthropicSSE("message_stop", `{"type":"message_stop"}`),
		)
	}))
	defer server.Close()

	adapter, err := NewAnthropic(server.URL, "sk-ant-test")
	if err != nil {
		t.Fatalf("NewAnthropic: %v", err)
	}
	var parts []harness.StreamPart
	resp, err := adapter.Call(context.Background(), harness.ModelRequest{
		Config:       harness.ModelConfig{Model: "claude-test"},
		Instructions: "You are terse.",
		Messages: []harness.Message{
			{Role: harness.RoleSystem, Content: []harness.ContentBlock{{Type: harness.ContentTypeText, Text: "sys note"}}},
			{Role: harness.RoleUser, Content: []harness.ContentBlock{{Type: harness.ContentTypeText, Text: "hi"}}},
		},
		Tools: []harness.ToolDefinition{{
			Name:        "search",
			Description: "Search",
			InputSchema: json.RawMessage(`{"type":"object","properties":{}}`),
		}},
	}, func(part harness.StreamPart) {
		parts = append(parts, part)
	})
	if err != nil {
		t.Fatalf("Call: %v", err)
	}

	got := <-capturedCh
	if got.path != "/v1/messages" {
		t.Errorf("path = %q, want /v1/messages", got.path)
	}
	if got.header.Get("x-api-key") != "sk-ant-test" {
		t.Errorf("x-api-key = %q", got.header.Get("x-api-key"))
	}
	if got.header.Get("Authorization") != "" {
		t.Errorf("Authorization = %q, want empty", got.header.Get("Authorization"))
	}
	if got.header.Get("anthropic-version") != defaultAnthropicVersion {
		t.Errorf("anthropic-version = %q, want %q", got.header.Get("anthropic-version"), defaultAnthropicVersion)
	}
	if got.header.Get("User-Agent") != defaultUserAgent {
		t.Errorf("User-Agent = %q, want %q", got.header.Get("User-Agent"), defaultUserAgent)
	}
	if got.body.Model != "claude-test" {
		t.Errorf("model = %q", got.body.Model)
	}
	if got.body.MaxTokens != defaultAnthropicMaxTok {
		t.Errorf("max_tokens = %d, want %d", got.body.MaxTokens, defaultAnthropicMaxTok)
	}
	if !got.body.Stream {
		t.Error("stream = false, want true")
	}
	if got.body.System != "You are terse.\n\nsys note" {
		t.Errorf("system = %q", got.body.System)
	}
	if len(got.body.Messages) != 1 {
		t.Fatalf("messages len = %d, want 1", len(got.body.Messages))
	}
	msg := got.body.Messages[0]
	if msg.Role != "user" || len(msg.Content) != 1 || msg.Content[0].Type != "text" || msg.Content[0].Text != "hi" {
		t.Errorf("messages[0] = %+v", msg)
	}
	if len(got.body.Tools) != 1 || got.body.Tools[0].Name != "search" || got.body.Tools[0].Description != "Search" {
		t.Errorf("tools = %+v", got.body.Tools)
	}
	if string(got.body.Tools[0].InputSchema) != `{"type":"object","properties":{}}` {
		t.Errorf("input_schema = %s", got.body.Tools[0].InputSchema)
	}

	if len(resp.Content) != 1 || resp.Content[0].Type != harness.ContentTypeText || resp.Content[0].Text != "Hello" {
		t.Fatalf("content = %+v, want single text block Hello", resp.Content)
	}
	if resp.FinishReason != harness.FinishStop {
		t.Errorf("finish reason = %q, want %q", resp.FinishReason, harness.FinishStop)
	}
	wantUsage := harness.Usage{InputTokens: 17, OutputTokens: 7, CachedInputTokens: 5}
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

func TestAnthropicStreamsThinkingAndToolUse(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeSSE(t, w,
			anthropicSSE("message_start", `{"type":"message_start","message":{"id":"msg_1","type":"message","role":"assistant","model":"claude-test","content":[],"usage":{"input_tokens":8,"output_tokens":1}}}`),
			anthropicSSE("content_block_start", `{"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}`),
			anthropicSSE("content_block_delta", `{"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"plan"}}`),
			anthropicSSE("content_block_stop", `{"type":"content_block_stop","index":0}`),
			anthropicSSE("content_block_start", `{"type":"content_block_start","index":1,"content_block":{"type":"text","text":""}}`),
			anthropicSSE("content_block_delta", `{"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"Doing "}}`),
			anthropicSSE("content_block_delta", `{"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"it"}}`),
			anthropicSSE("content_block_stop", `{"type":"content_block_stop","index":1}`),
			anthropicSSE("content_block_start", `{"type":"content_block_start","index":2,"content_block":{"type":"tool_use","id":"toolu_1","name":"bash","input":{}}}`),
			anthropicSSE("content_block_delta", `{"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":"{\"cmd\":"}}`),
			anthropicSSE("content_block_delta", `{"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":"\"ls\"}"}}`),
			anthropicSSE("content_block_stop", `{"type":"content_block_stop","index":2}`),
			anthropicSSE("content_block_start", `{"type":"content_block_start","index":3,"content_block":{"type":"tool_use","id":"toolu_2","name":"ping","input":{}}}`),
			anthropicSSE("content_block_stop", `{"type":"content_block_stop","index":3}`),
			anthropicSSE("message_delta", `{"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":12}}`),
			anthropicSSE("message_stop", `{"type":"message_stop"}`),
		)
	}))
	defer server.Close()

	adapter, err := NewAnthropic(server.URL, "")
	if err != nil {
		t.Fatalf("NewAnthropic: %v", err)
	}
	var parts []harness.StreamPart
	resp, err := adapter.Call(context.Background(), anthropicTestRequest(), func(part harness.StreamPart) {
		parts = append(parts, part)
	})
	if err != nil {
		t.Fatalf("Call: %v", err)
	}

	if resp.FinishReason != harness.FinishToolCalls {
		t.Errorf("finish reason = %q, want %q", resp.FinishReason, harness.FinishToolCalls)
	}
	wantContent := []harness.ContentBlock{
		{Type: harness.ContentTypeThinking, Text: "plan"},
		{Type: harness.ContentTypeText, Text: "Doing it"},
		{Type: harness.ContentTypeToolCall, CallID: "toolu_1", Name: "bash", Arguments: json.RawMessage(`{"cmd":"ls"}`)},
		{Type: harness.ContentTypeToolCall, CallID: "toolu_2", Name: "ping", Arguments: json.RawMessage(`{}`)},
	}
	if !reflect.DeepEqual(resp.Content, wantContent) {
		t.Errorf("content = %+v, want %+v", resp.Content, wantContent)
	}
	wantTypes := []harness.StreamPartType{
		harness.StreamReasoningDelta,
		harness.StreamTextDelta,
		harness.StreamTextDelta,
		harness.StreamToolInputDelta,
		harness.StreamToolInputDelta,
	}
	if got := streamPartTypes(parts); !reflect.DeepEqual(got, wantTypes) {
		t.Fatalf("part types = %v, want %v", got, wantTypes)
	}
	if parts[0].Text != "plan" || parts[1].Text != "Doing " || parts[2].Text != "it" {
		t.Errorf("delta parts = %+v", parts[:3])
	}
	if parts[3].CallID != "toolu_1" || parts[3].Name != "bash" || parts[3].Text != `{"cmd":` {
		t.Errorf("parts[3] = %+v", parts[3])
	}
	if parts[4].CallID != "toolu_1" || parts[4].Name != "bash" || parts[4].Text != `"ls"}` {
		t.Errorf("parts[4] = %+v", parts[4])
	}
}

func TestAnthropicConvertsConversation(t *testing.T) {
	capturedCh := make(chan capturedAnthropicRequest, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body anthropicRequest
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode request: %v", err)
		}
		capturedCh <- capturedAnthropicRequest{path: r.URL.Path, header: r.Header.Clone(), body: body}
		writeSSE(t, w,
			anthropicSSE("message_start", `{"type":"message_start","message":{"id":"msg_1","content":[],"usage":{"input_tokens":1,"output_tokens":1}}}`),
			anthropicSSE("content_block_start", `{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`),
			anthropicSSE("content_block_delta", `{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"ok"}}`),
			anthropicSSE("message_delta", `{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":1}}`),
			anthropicSSE("message_stop", `{"type":"message_stop"}`),
		)
	}))
	defer server.Close()

	schema := json.RawMessage(`{"type":"object","properties":{"q":{"type":"string"}}}`)
	req := harness.ModelRequest{
		Config:       harness.ModelConfig{Model: "claude-test", MaxOutputTokens: 512},
		Instructions: "inst",
		Messages: []harness.Message{
			{Role: harness.RoleSystem, Content: []harness.ContentBlock{{Type: harness.ContentTypeText, Text: "history system"}}},
			{Role: harness.RoleUser, Content: []harness.ContentBlock{{Type: harness.ContentTypeText, Text: "question"}}},
			{Role: harness.RoleAssistant, Content: []harness.ContentBlock{
				{Type: harness.ContentTypeThinking, Text: "hidden"},
				{Type: harness.ContentTypeText, Text: "answer"},
				{Type: harness.ContentTypeToolCall, CallID: "toolu_a", Name: "search", Arguments: json.RawMessage(`{"q":"x"}`)},
			}},
			{Role: harness.RoleTool, Content: []harness.ContentBlock{
				{Type: harness.ContentTypeToolResult, CallID: "toolu_a", Status: "ok", Output: json.RawMessage(`"found"`)},
			}},
			{Role: harness.RoleTool, Content: []harness.ContentBlock{
				{Type: harness.ContentTypeToolResult, CallID: "toolu_b", Status: "denied", Error: "nope"},
			}},
			{Role: harness.RoleUser, Content: []harness.ContentBlock{{Type: harness.ContentTypeText, Text: "thanks"}}},
		},
		Tools: []harness.ToolDefinition{{Name: "search", Description: "Search", InputSchema: schema}},
	}

	adapter, err := NewAnthropic(server.URL, "")
	if err != nil {
		t.Fatalf("NewAnthropic: %v", err)
	}
	if _, err := adapter.Call(context.Background(), req, nil); err != nil {
		t.Fatalf("Call: %v", err)
	}
	got := (<-capturedCh).body

	if got.Model != "claude-test" || got.MaxTokens != 512 || !got.Stream {
		t.Errorf("request = %+v", got)
	}
	if got.System != "inst\n\nhistory system" {
		t.Errorf("system = %q", got.System)
	}
	if len(got.Messages) != 3 {
		t.Fatalf("messages len = %d, want 3: %+v", len(got.Messages), got.Messages)
	}

	if m := got.Messages[0]; m.Role != "user" || len(m.Content) != 1 || m.Content[0].Type != "text" || m.Content[0].Text != "question" {
		t.Errorf("messages[0] = %+v", m)
	}
	assistant := got.Messages[1]
	if assistant.Role != "assistant" || len(assistant.Content) != 2 {
		t.Fatalf("messages[1] = %+v", assistant)
	}
	if assistant.Content[0].Type != "text" || assistant.Content[0].Text != "answer" {
		t.Errorf("assistant content[0] = %+v", assistant.Content[0])
	}
	toolUse := assistant.Content[1]
	if toolUse.Type != "tool_use" || toolUse.ID != "toolu_a" || toolUse.Name != "search" || string(toolUse.Input) != `{"q":"x"}` {
		t.Errorf("assistant content[1] = %+v", toolUse)
	}

	user := got.Messages[2]
	if user.Role != "user" || len(user.Content) != 3 {
		t.Fatalf("messages[2] = %+v", user)
	}
	if user.Content[0].Type != "tool_result" || user.Content[0].ToolUseID != "toolu_a" ||
		user.Content[0].Content == nil || *user.Content[0].Content != "found" || user.Content[0].IsError {
		t.Errorf("user content[0] = %+v", user.Content[0])
	}
	if user.Content[1].Type != "tool_result" || user.Content[1].ToolUseID != "toolu_b" ||
		user.Content[1].Content == nil || *user.Content[1].Content != "nope" || !user.Content[1].IsError {
		t.Errorf("user content[1] = %+v", user.Content[1])
	}
	if user.Content[2].Type != "text" || user.Content[2].Text != "thanks" {
		t.Errorf("user content[2] = %+v", user.Content[2])
	}

	if len(got.Tools) != 1 {
		t.Fatalf("tools len = %d, want 1", len(got.Tools))
	}
	if got.Tools[0].Name != "search" || got.Tools[0].Description != "Search" || string(got.Tools[0].InputSchema) != string(schema) {
		t.Errorf("tool = %+v", got.Tools[0])
	}
}

func TestAnthropicNonStreamJSON(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{
			"id": "msg_1",
			"type": "message",
			"role": "assistant",
			"content": [
				{"type": "text", "text": "hi"},
				{"type": "thinking", "thinking": "plan"},
				{"type": "tool_use", "id": "tu_1", "name": "look", "input": {"a": 1}},
				{"type": "redacted_thinking", "data": "encrypted"}
			],
			"stop_reason": "max_tokens",
			"usage": {"input_tokens": 3, "cache_read_input_tokens": 4, "output_tokens": 9}
		}`)
	}))
	defer server.Close()

	adapter, err := NewAnthropic(server.URL, "")
	if err != nil {
		t.Fatalf("NewAnthropic: %v", err)
	}
	resp, err := adapter.Call(context.Background(), anthropicTestRequest(), nil)
	if err != nil {
		t.Fatalf("Call: %v", err)
	}
	if resp.FinishReason != harness.FinishLength {
		t.Errorf("finish reason = %q, want length", resp.FinishReason)
	}
	wantContent := []harness.ContentBlock{
		{Type: harness.ContentTypeText, Text: "hi"},
		{Type: harness.ContentTypeThinking, Text: "plan"},
		{Type: harness.ContentTypeToolCall, CallID: "tu_1", Name: "look", Arguments: json.RawMessage(`{"a": 1}`)},
	}
	if !reflect.DeepEqual(resp.Content, wantContent) {
		t.Errorf("content = %+v, want %+v", resp.Content, wantContent)
	}
	if resp.Usage != (harness.Usage{InputTokens: 7, OutputTokens: 9, CachedInputTokens: 4}) {
		t.Errorf("usage = %+v", resp.Usage)
	}
}

func TestAnthropicRejectsInvalidNonStreamResponse(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{
			name: "non-object tool input",
			body: `{"content":[{"type":"tool_use","id":"tu_1","name":"look","input":[1,2]}],"stop_reason":"tool_use"}`,
		},
		{
			name: "missing tool id",
			body: `{"content":[{"type":"tool_use","name":"look","input":{}}],"stop_reason":"tool_use"}`,
		},
		{
			name: "empty response",
			body: `{}`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprint(w, tc.body)
			}))
			defer server.Close()
			adapter, err := NewAnthropic(server.URL, "")
			if err != nil {
				t.Fatalf("NewAnthropic: %v", err)
			}
			_, err = adapter.Call(context.Background(), anthropicTestRequest(), nil)
			modelErr := asModelError(t, err)
			if modelErr.Code != "invalid_response" || !modelErr.Retryable {
				t.Errorf("error = %+v, want invalid_response retryable", modelErr)
			}
		})
	}
}

func TestAnthropicHTTPErrors(t *testing.T) {
	cases := []struct {
		name        string
		status      int
		body        string
		wantCode    string
		wantMessage string
		retryable   bool
	}{
		{
			name:        "overloaded",
			status:      529,
			body:        `{"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}`,
			wantCode:    "overloaded_error",
			wantMessage: "Overloaded",
			retryable:   true,
		},
		{
			name:        "bad request",
			status:      http.StatusBadRequest,
			body:        `{"type":"error","error":{"type":"invalid_request_error","message":"bad request"}}`,
			wantCode:    "invalid_request_error",
			wantMessage: "bad request",
			retryable:   false,
		},
		{
			name:        "unauthorized plain",
			status:      http.StatusUnauthorized,
			body:        `unauthorized`,
			wantCode:    "anthropic_http_401",
			wantMessage: "unauthorized",
			retryable:   false,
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
			adapter, err := NewAnthropic(server.URL, "")
			if err != nil {
				t.Fatalf("NewAnthropic: %v", err)
			}
			_, err = adapter.Call(context.Background(), anthropicTestRequest(), nil)
			modelErr := asModelError(t, err)
			if modelErr.Code != tc.wantCode || modelErr.Message != tc.wantMessage || modelErr.Retryable != tc.retryable {
				t.Errorf("error = %+v, want code=%q message=%q retryable=%v", modelErr, tc.wantCode, tc.wantMessage, tc.retryable)
			}
		})
	}
}

func TestAnthropicStreamErrors(t *testing.T) {
	cases := []struct {
		name      string
		events    []string
		wantCode  string
		retryable bool
	}{
		{
			name:      "overloaded error event",
			events:    []string{anthropicSSE("error", `{"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}`)},
			wantCode:  "overloaded_error",
			retryable: true,
		},
		{
			name:      "invalid request error event",
			events:    []string{anthropicSSE("error", `{"type":"error","error":{"type":"invalid_request_error","message":"bad"}}`)},
			wantCode:  "invalid_request_error",
			retryable: false,
		},
		{
			name:      "malformed event",
			events:    []string{anthropicSSE("content_block_delta", `{bad`)},
			wantCode:  "invalid_response",
			retryable: true,
		},
		{
			name:      "empty stream",
			events:    nil,
			wantCode:  "invalid_response",
			retryable: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				writeSSE(t, w, tc.events...)
			}))
			defer server.Close()
			adapter, err := NewAnthropic(server.URL, "")
			if err != nil {
				t.Fatalf("NewAnthropic: %v", err)
			}
			_, err = adapter.Call(context.Background(), anthropicTestRequest(), nil)
			modelErr := asModelError(t, err)
			if modelErr.Code != tc.wantCode || modelErr.Retryable != tc.retryable {
				t.Errorf("error = %+v, want code=%q retryable=%v", modelErr, tc.wantCode, tc.retryable)
			}
		})
	}
}

func TestAnthropicAuthOptionsAndEndpoint(t *testing.T) {
	capturedCh := make(chan capturedAnthropicRequest, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body anthropicRequest
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode request: %v", err)
		}
		capturedCh <- capturedAnthropicRequest{path: r.URL.Path, header: r.Header.Clone(), body: body}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`)
	}))
	defer server.Close()

	adapter, err := NewAnthropic(server.URL+"/v1", "sk-ant-test",
		WithBearerAuth(),
		WithAnthropicVersion("2024-01-01"),
		WithHeader("X-Custom", "1"),
		WithUserAgent("custom-ua"),
	)
	if err != nil {
		t.Fatalf("NewAnthropic: %v", err)
	}
	if _, err := adapter.Call(context.Background(), anthropicTestRequest(), nil); err != nil {
		t.Fatalf("Call: %v", err)
	}
	got := <-capturedCh
	if got.path != "/v1/messages" {
		t.Errorf("path = %q, want /v1/messages", got.path)
	}
	if got.header.Get("Authorization") != "Bearer sk-ant-test" {
		t.Errorf("Authorization = %q", got.header.Get("Authorization"))
	}
	if got.header.Get("x-api-key") != "" {
		t.Errorf("x-api-key = %q, want empty", got.header.Get("x-api-key"))
	}
	if got.header.Get("anthropic-version") != "2024-01-01" {
		t.Errorf("anthropic-version = %q", got.header.Get("anthropic-version"))
	}
	if got.header.Get("X-Custom") != "1" {
		t.Errorf("X-Custom = %q", got.header.Get("X-Custom"))
	}
	if got.header.Get("User-Agent") != "custom-ua" {
		t.Errorf("User-Agent = %q", got.header.Get("User-Agent"))
	}
}

func TestAnthropicStreamsToolInitialInput(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeSSE(t, w,
			anthropicSSE("message_start", `{"type":"message_start","message":{"id":"msg_1","content":[],"usage":{"input_tokens":1,"output_tokens":1}}}`),
			anthropicSSE("content_block_start", `{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_1","name":"look","input":{"a":1}}}`),
			anthropicSSE("content_block_stop", `{"type":"content_block_stop","index":0}`),
			anthropicSSE("message_delta", `{"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":2}}`),
			anthropicSSE("message_stop", `{"type":"message_stop"}`),
		)
	}))
	defer server.Close()

	adapter, err := NewAnthropic(server.URL, "")
	if err != nil {
		t.Fatalf("NewAnthropic: %v", err)
	}
	resp, err := adapter.Call(context.Background(), anthropicTestRequest(), nil)
	if err != nil {
		t.Fatalf("Call: %v", err)
	}
	want := []harness.ContentBlock{{
		Type:      harness.ContentTypeToolCall,
		CallID:    "toolu_1",
		Name:      "look",
		Arguments: json.RawMessage(`{"a":1}`),
	}}
	if !reflect.DeepEqual(resp.Content, want) {
		t.Errorf("content = %+v, want %+v", resp.Content, want)
	}
}

func TestAnthropicContextCancellation(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, anthropicSSE("message_start", `{"type":"message_start","message":{"id":"msg_1","content":[],"usage":{"input_tokens":1,"output_tokens":1}}}`))
		_, _ = io.WriteString(w, anthropicSSE("content_block_start", `{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`))
		_, _ = io.WriteString(w, anthropicSSE("content_block_delta", `{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"x"}}`))
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		<-release
	}))
	defer server.Close()
	defer close(release)

	adapter, err := NewAnthropic(server.URL, "")
	if err != nil {
		t.Fatalf("NewAnthropic: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	gotPart := make(chan struct{}, 1)
	done := make(chan error, 1)
	go func() {
		_, err := adapter.Call(ctx, anthropicTestRequest(), func(part harness.StreamPart) {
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

func TestAnthropicBuildRequestValidation(t *testing.T) {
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
			name: "no messages",
			req:  harness.ModelRequest{Config: harness.ModelConfig{Model: "claude-test"}},
		},
		{
			name: "non-object tool schema",
			req: harness.ModelRequest{
				Config:   harness.ModelConfig{Model: "claude-test"},
				Messages: userMsg,
				Tools:    []harness.ToolDefinition{{Name: "t", InputSchema: json.RawMessage(`[]`)}},
			},
		},
		{
			name: "assistant tool call with non-object arguments",
			req: harness.ModelRequest{
				Config: harness.ModelConfig{Model: "claude-test"},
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
				Config: harness.ModelConfig{Model: "claude-test"},
				Messages: []harness.Message{{
					Role:    harness.RoleTool,
					Content: []harness.ContentBlock{{Type: harness.ContentTypeToolResult, Status: "ok"}},
				}},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := buildAnthropicRequest(tc.req); err == nil {
				t.Fatal("expected error, got nil")
			}
		})
	}
}

func TestNewAnthropicRequiresBaseURL(t *testing.T) {
	if _, err := NewAnthropic("", "key"); err == nil {
		t.Fatal("expected error for empty base URL")
	}
}
