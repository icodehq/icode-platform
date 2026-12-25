// SPDX-License-Identifier: AGPL-3.0-or-later

package model

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"

	"github.com/icodehq/icode-platform/internal/harness"
)

// OpenAICompatible implements harness.ModelGateway against an OpenAI-compatible
// Chat Completions endpoint (OpenAI, Ollama, DeepSeek, gateways).
type OpenAICompatible struct {
	endpoint string
	client   *http.Client
	headers  http.Header
}

var _ harness.ModelGateway = (*OpenAICompatible)(nil)

// NewOpenAICompatible constructs an adapter. baseURL normally includes /v1.
func NewOpenAICompatible(baseURL, apiKey string, opts ...Option) (*OpenAICompatible, error) {
	cfg, err := newConfig(baseURL, apiKey, opts)
	if err != nil {
		return nil, err
	}
	endpoint, err := openAIEndpoint(cfg.baseURL)
	if err != nil {
		return nil, err
	}
	headers := cfg.cloneHeaders()
	if headers.Get("User-Agent") == "" && cfg.userAgent != "" {
		headers.Set("User-Agent", cfg.userAgent)
	}
	if cfg.apiKey != "" && headers.Get("Authorization") == "" {
		headers.Set("Authorization", "Bearer "+cfg.apiKey)
	}
	return &OpenAICompatible{endpoint: endpoint, client: cfg.httpClient, headers: headers}, nil
}

// Call executes one streaming Chat Completions request and returns the final
// normalized response.
func (m *OpenAICompatible) Call(
	ctx context.Context,
	req harness.ModelRequest,
	onPart func(harness.StreamPart),
) (harness.ModelResponse, error) {
	if m == nil {
		return harness.ModelResponse{}, errors.New("openai-compatible adapter is nil")
	}
	if err := ctx.Err(); err != nil {
		return harness.ModelResponse{}, err
	}
	body, err := buildOpenAIRequest(req)
	if err != nil {
		return harness.ModelResponse{}, err
	}
	resp, err := postJSON(ctx, m.client, m.endpoint, m.headers, body)
	if err != nil {
		return harness.ModelResponse{}, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return harness.ModelResponse{}, readHTTPError(resp, "openai_compatible")
	}
	defer resp.Body.Close()
	if strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream") {
		return parseOpenAIStream(ctx, resp.Body, onPart)
	}
	return parseOpenAIJSON(resp.Body)
}

type openAIRequest struct {
	Model         string               `json:"model"`
	Messages      []openAIMessage      `json:"messages"`
	Tools         []openAITool         `json:"tools,omitempty"`
	Stream        bool                 `json:"stream"`
	MaxTokens     int                  `json:"max_tokens,omitempty"`
	StreamOptions *openAIStreamOptions `json:"stream_options,omitempty"`
}

type openAIStreamOptions struct {
	IncludeUsage bool `json:"include_usage"`
}

type openAIMessage struct {
	Role       string           `json:"role"`
	Content    any              `json:"content"`
	ToolCalls  []openAIToolCall `json:"tool_calls,omitempty"`
	ToolCallID string           `json:"tool_call_id,omitempty"`
}

type openAIToolCall struct {
	ID       string             `json:"id,omitempty"`
	Type     string             `json:"type,omitempty"`
	Function openAIFunctionCall `json:"function"`
}

type openAIFunctionCall struct {
	Name      string `json:"name,omitempty"`
	Arguments string `json:"arguments,omitempty"`
}

type openAITool struct {
	Type     string            `json:"type"`
	Function openAIFunctionDef `json:"function"`
}

type openAIFunctionDef struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	Parameters  json.RawMessage `json:"parameters"`
}

func buildOpenAIRequest(req harness.ModelRequest) ([]byte, error) {
	modelName := strings.TrimSpace(req.Config.Model)
	if modelName == "" {
		return nil, errors.New("model is required")
	}
	wire := openAIRequest{
		Model:         modelName,
		Stream:        true,
		MaxTokens:     req.Config.MaxOutputTokens,
		StreamOptions: &openAIStreamOptions{IncludeUsage: true},
	}
	if req.Instructions != "" {
		wire.Messages = append(wire.Messages, openAIMessage{Role: "system", Content: req.Instructions})
	}
	msgs, err := convertOpenAIMessages(req.Messages)
	if err != nil {
		return nil, err
	}
	wire.Messages = append(wire.Messages, msgs...)
	tools, err := convertOpenAITools(req.Tools)
	if err != nil {
		return nil, err
	}
	wire.Tools = tools
	return json.Marshal(wire)
}

func convertOpenAIMessages(msgs []harness.Message) ([]openAIMessage, error) {
	var out []openAIMessage
	for _, msg := range msgs {
		switch msg.Role {
		case harness.RoleSystem:
			if text := textFromBlocks(msg.Content); text != "" {
				out = append(out, openAIMessage{Role: "system", Content: text})
			}

		case harness.RoleUser:
			var texts []string
			var toolMessages []openAIMessage
			for _, block := range msg.Content {
				switch block.Type {
				case harness.ContentTypeText:
					if block.Text != "" {
						texts = append(texts, block.Text)
					}
				case harness.ContentTypeToolResult:
					tm, err := openAIToolMessage(block)
					if err != nil {
						return nil, err
					}
					toolMessages = append(toolMessages, tm)
				case harness.ContentTypeThinking, harness.ContentTypeToolCall:
					// not sent in user messages
				default:
					if block.Text != "" {
						texts = append(texts, block.Text)
					}
				}
			}
			if text := strings.Join(texts, "\n"); text != "" {
				out = append(out, openAIMessage{Role: "user", Content: text})
			}
			out = append(out, toolMessages...)

		case harness.RoleAssistant:
			var texts []string
			var toolCalls []openAIToolCall
			for _, block := range msg.Content {
				switch block.Type {
				case harness.ContentTypeText:
					if block.Text != "" {
						texts = append(texts, block.Text)
					}
				case harness.ContentTypeToolCall:
					args := block.Arguments
					if len(args) == 0 {
						args = json.RawMessage(`{}`)
					}
					if !isJSONObject(args) {
						return nil, fmt.Errorf("assistant tool call %q arguments must be a JSON object", block.CallID)
					}
					if strings.TrimSpace(block.CallID) == "" || strings.TrimSpace(block.Name) == "" {
						return nil, errors.New("assistant tool_call block requires call_id and name")
					}
					toolCalls = append(toolCalls, openAIToolCall{
						ID:   block.CallID,
						Type: "function",
						Function: openAIFunctionCall{
							Name:      block.Name,
							Arguments: string(args),
						},
					})
				case harness.ContentTypeThinking:
					// thinking is not replayed in v0.1
				}
			}
			var content any
			if text := strings.Join(texts, "\n"); text != "" {
				content = text
			} else if len(toolCalls) == 0 {
				continue
			}
			out = append(out, openAIMessage{Role: "assistant", Content: content, ToolCalls: toolCalls})

		case harness.RoleTool:
			for _, block := range msg.Content {
				switch block.Type {
				case harness.ContentTypeToolResult:
					tm, err := openAIToolMessage(block)
					if err != nil {
						return nil, err
					}
					out = append(out, tm)
				case harness.ContentTypeText:
					if block.Text != "" {
						out = append(out, openAIMessage{Role: "tool", Content: block.Text})
					}
				}
			}

		default:
			return nil, fmt.Errorf("unsupported message role %q", msg.Role)
		}
	}
	return out, nil
}

func openAIToolMessage(block harness.ContentBlock) (openAIMessage, error) {
	if strings.TrimSpace(block.CallID) == "" {
		return openAIMessage{}, errors.New("tool_result block requires call_id")
	}
	return openAIMessage{
		Role:       "tool",
		ToolCallID: block.CallID,
		Content:    toolResultText(block),
	}, nil
}

func convertOpenAITools(defs []harness.ToolDefinition) ([]openAITool, error) {
	if len(defs) == 0 {
		return nil, nil
	}
	out := make([]openAITool, 0, len(defs))
	for _, def := range defs {
		if strings.TrimSpace(def.Name) == "" {
			return nil, errors.New("tool name is required")
		}
		schema := def.InputSchema
		if len(schema) == 0 {
			schema = json.RawMessage(`{"type":"object","properties":{}}`)
		}
		if !isJSONObject(schema) {
			return nil, fmt.Errorf("tool %q input schema must be a JSON object", def.Name)
		}
		out = append(out, openAITool{
			Type: "function",
			Function: openAIFunctionDef{
				Name:        def.Name,
				Description: def.Description,
				Parameters:  schema,
			},
		})
	}
	return out, nil
}

type openAIUsage struct {
	PromptTokens        int `json:"prompt_tokens"`
	CompletionTokens    int `json:"completion_tokens"`
	PromptTokensDetails *struct {
		CachedTokens int `json:"cached_tokens"`
	} `json:"prompt_tokens_details"`
	CompletionTokensDetails *struct {
		ReasoningTokens int `json:"reasoning_tokens"`
	} `json:"completion_tokens_details"`
}

func (u *openAIUsage) toHarness() harness.Usage {
	if u == nil {
		return harness.Usage{}
	}
	out := harness.Usage{
		InputTokens:  u.PromptTokens,
		OutputTokens: u.CompletionTokens,
	}
	if u.PromptTokensDetails != nil {
		out.CachedInputTokens = u.PromptTokensDetails.CachedTokens
	}
	if u.CompletionTokensDetails != nil {
		out.ReasoningTokens = u.CompletionTokensDetails.ReasoningTokens
	}
	return out
}

type openAIResponse struct {
	Choices []struct {
		Message struct {
			Content          string           `json:"content"`
			ReasoningContent string           `json:"reasoning_content"`
			Reasoning        string           `json:"reasoning"`
			ToolCalls        []openAIToolCall `json:"tool_calls"`
		} `json:"message"`
		FinishReason string `json:"finish_reason"`
	} `json:"choices"`
	Usage *openAIUsage    `json:"usage"`
	Error json.RawMessage `json:"error"`
}

type openAIStreamChunk struct {
	Choices []struct {
		Delta struct {
			Content          string `json:"content"`
			ReasoningContent string `json:"reasoning_content"`
			Reasoning        string `json:"reasoning"`
			ToolCalls        []struct {
				Index    int                `json:"index"`
				ID       string             `json:"id"`
				Type     string             `json:"type"`
				Function openAIFunctionCall `json:"function"`
			} `json:"tool_calls"`
		} `json:"delta"`
		FinishReason *string `json:"finish_reason"`
	} `json:"choices"`
	Usage *openAIUsage    `json:"usage"`
	Error json.RawMessage `json:"error"`
}

type openAIToolAccumulator struct {
	id   string
	name string
	args strings.Builder
}

func parseOpenAIJSON(r io.Reader) (harness.ModelResponse, error) {
	var wire openAIResponse
	if err := json.NewDecoder(io.LimitReader(r, maxJSONResponseSize)).Decode(&wire); err != nil {
		return harness.ModelResponse{}, invalidResponse("openai_compatible", "decode response: "+err.Error())
	}
	if hasJSONError(wire.Error) {
		return harness.ModelResponse{}, openAIErrorFromRaw(wire.Error)
	}
	if len(wire.Choices) == 0 {
		return harness.ModelResponse{}, invalidResponse("openai_compatible", "response has no choices")
	}
	choice := wire.Choices[0]
	resp := harness.ModelResponse{
		FinishReason: mapOpenAIFinishReason(choice.FinishReason),
		Usage:        wire.Usage.toHarness(),
	}
	reasoning := choice.Message.ReasoningContent
	if reasoning == "" {
		reasoning = choice.Message.Reasoning
	}
	if reasoning != "" {
		resp.Content = append(resp.Content, harness.ContentBlock{Type: harness.ContentTypeThinking, Text: reasoning})
	}
	if choice.Message.Content != "" {
		resp.Content = append(resp.Content, harness.ContentBlock{Type: harness.ContentTypeText, Text: choice.Message.Content})
	}
	for _, tc := range choice.Message.ToolCalls {
		args := strings.TrimSpace(tc.Function.Arguments)
		if args == "" {
			args = "{}"
		}
		if !isJSONObject([]byte(args)) {
			return harness.ModelResponse{}, invalidResponse("openai_compatible",
				fmt.Sprintf("tool call %q arguments are not a JSON object", tc.Function.Name))
		}
		if strings.TrimSpace(tc.ID) == "" || strings.TrimSpace(tc.Function.Name) == "" {
			return harness.ModelResponse{}, invalidResponse("openai_compatible", "tool call missing id or name")
		}
		resp.Content = append(resp.Content, harness.ContentBlock{
			Type:      harness.ContentTypeToolCall,
			CallID:    tc.ID,
			Name:      tc.Function.Name,
			Arguments: json.RawMessage(args),
		})
	}
	return resp, nil
}

func parseOpenAIStream(
	ctx context.Context,
	r io.Reader,
	onPart func(harness.StreamPart),
) (harness.ModelResponse, error) {
	var (
		text      strings.Builder
		reasoning strings.Builder
		toolCalls = make(map[int]*openAIToolAccumulator)
		usage     harness.Usage
		finishRaw string
	)

	err := readSSE(ctx, r, func(ev sseEvent) error {
		data := strings.TrimSpace(string(ev.Data))
		if data == "" {
			return nil
		}
		if data == "[DONE]" {
			return errSSEStop
		}
		var chunk openAIStreamChunk
		if err := json.Unmarshal([]byte(data), &chunk); err != nil {
			return invalidResponse("openai_compatible", "decode stream chunk: "+err.Error())
		}
		if hasJSONError(chunk.Error) {
			return openAIErrorFromRaw(chunk.Error)
		}
		if chunk.Usage != nil {
			usage = chunk.Usage.toHarness()
		}
		if len(chunk.Choices) == 0 {
			return nil
		}
		choice := chunk.Choices[0]

		reasoningDelta := choice.Delta.ReasoningContent
		if reasoningDelta == "" {
			reasoningDelta = choice.Delta.Reasoning
		}
		if reasoningDelta != "" {
			reasoning.WriteString(reasoningDelta)
			emitPart(onPart, harness.StreamPart{Type: harness.StreamReasoningDelta, Text: reasoningDelta})
		}
		if choice.Delta.Content != "" {
			text.WriteString(choice.Delta.Content)
			emitPart(onPart, harness.StreamPart{Type: harness.StreamTextDelta, Text: choice.Delta.Content})
		}
		for _, tc := range choice.Delta.ToolCalls {
			acc := toolCalls[tc.Index]
			if acc == nil {
				acc = &openAIToolAccumulator{}
				toolCalls[tc.Index] = acc
			}
			if tc.ID != "" {
				acc.id = tc.ID
			}
			if tc.Function.Name != "" && acc.name == "" {
				acc.name = tc.Function.Name
			}
			if tc.Function.Arguments != "" {
				acc.args.WriteString(tc.Function.Arguments)
				emitPart(onPart, harness.StreamPart{
					Type:   harness.StreamToolInputDelta,
					CallID: acc.id,
					Name:   acc.name,
					Text:   tc.Function.Arguments,
				})
			}
		}
		if choice.FinishReason != nil && *choice.FinishReason != "" {
			finishRaw = *choice.FinishReason
		}
		return nil
	})
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return harness.ModelResponse{}, ctxErr
		}
		return harness.ModelResponse{}, err
	}

	resp := harness.ModelResponse{
		FinishReason: mapOpenAIFinishReason(finishRaw),
		Usage:        usage,
	}
	if reasoning.Len() > 0 {
		resp.Content = append(resp.Content, harness.ContentBlock{Type: harness.ContentTypeThinking, Text: reasoning.String()})
	}
	if text.Len() > 0 {
		resp.Content = append(resp.Content, harness.ContentBlock{Type: harness.ContentTypeText, Text: text.String()})
	}
	indexes := make([]int, 0, len(toolCalls))
	for idx := range toolCalls {
		indexes = append(indexes, idx)
	}
	sort.Ints(indexes)
	for _, idx := range indexes {
		acc := toolCalls[idx]
		if strings.TrimSpace(acc.id) == "" || strings.TrimSpace(acc.name) == "" {
			return harness.ModelResponse{}, invalidResponse("openai_compatible", "streamed tool call missing id or name")
		}
		args := strings.TrimSpace(acc.args.String())
		if args == "" {
			args = "{}"
		}
		if !isJSONObject([]byte(args)) {
			return harness.ModelResponse{}, invalidResponse("openai_compatible",
				fmt.Sprintf("streamed tool call %q arguments are not a JSON object", acc.name))
		}
		resp.Content = append(resp.Content, harness.ContentBlock{
			Type:      harness.ContentTypeToolCall,
			CallID:    acc.id,
			Name:      acc.name,
			Arguments: json.RawMessage(args),
		})
	}
	if finishRaw == "" && text.Len() == 0 && reasoning.Len() == 0 && len(toolCalls) == 0 {
		return harness.ModelResponse{}, invalidResponse("openai_compatible", "empty stream")
	}
	return resp, nil
}

func mapOpenAIFinishReason(raw string) harness.FinishReason {
	switch raw {
	case "stop":
		return harness.FinishStop
	case "tool_calls", "function_call":
		return harness.FinishToolCalls
	case "length":
		return harness.FinishLength
	case "content_filter":
		return harness.FinishContentFilter
	case "error":
		return harness.FinishError
	default:
		return harness.FinishOther
	}
}

func openAIErrorFromRaw(raw json.RawMessage) error {
	var detail providerErrorDetail
	if err := json.Unmarshal(raw, &detail); err == nil {
		code := detail.Code
		if code == "" {
			code = detail.Type
		}
		if code == "" {
			code = "provider_error"
		}
		message := detail.Message
		if message == "" {
			message = truncateMessage(string(raw))
		}
		return &harness.ModelError{
			Code:      code,
			Message:   truncateMessage(message),
			Retryable: isRetryableOpenAIError(code, detail.Type),
		}
	}
	var text string
	if err := json.Unmarshal(raw, &text); err == nil {
		return &harness.ModelError{
			Code:      "provider_error",
			Message:   truncateMessage(text),
			Retryable: false,
		}
	}
	return &harness.ModelError{
		Code:      "provider_error",
		Message:   truncateMessage(string(raw)),
		Retryable: false,
	}
}

func isRetryableOpenAIError(code, typ string) bool {
	value := strings.ToLower(code + " " + typ)
	switch {
	case strings.Contains(value, "rate_limit"),
		strings.Contains(value, "server_error"),
		strings.Contains(value, "timeout"),
		strings.Contains(value, "overloaded"),
		strings.Contains(value, "unavailable"):
		return true
	case strings.Contains(value, "invalid"),
		strings.Contains(value, "insufficient_quota"),
		strings.Contains(value, "authentication"),
		strings.Contains(value, "permission"),
		strings.Contains(value, "not_found"),
		strings.Contains(value, "context_length"),
		strings.Contains(value, "content_filter"):
		return false
	default:
		return false
	}
}
