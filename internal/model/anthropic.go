// SPDX-License-Identifier: AGPL-3.0-or-later

package model

import (
	"bytes"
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

// Anthropic implements harness.ModelGateway against the Anthropic Messages API
// and Anthropic-compatible gateways.
type Anthropic struct {
	endpoint string
	client   *http.Client
	headers  http.Header
}

var _ harness.ModelGateway = (*Anthropic)(nil)

// NewAnthropic constructs an adapter. baseURL may be a bare host or include
// /v1 or /v1/messages.
func NewAnthropic(baseURL, apiKey string, opts ...Option) (*Anthropic, error) {
	cfg, err := newConfig(baseURL, apiKey, opts)
	if err != nil {
		return nil, err
	}
	endpoint, err := anthropicEndpoint(cfg.baseURL)
	if err != nil {
		return nil, err
	}
	headers := cfg.cloneHeaders()
	if headers.Get("User-Agent") == "" && cfg.userAgent != "" {
		headers.Set("User-Agent", cfg.userAgent)
	}
	if headers.Get("anthropic-version") == "" {
		headers.Set("anthropic-version", cfg.anthropicVersion)
	}
	if cfg.apiKey != "" {
		if cfg.bearerAuth {
			if headers.Get("Authorization") == "" {
				headers.Set("Authorization", "Bearer "+cfg.apiKey)
			}
		} else if headers.Get("x-api-key") == "" {
			headers.Set("x-api-key", cfg.apiKey)
		}
	}
	return &Anthropic{endpoint: endpoint, client: cfg.httpClient, headers: headers}, nil
}

// Call executes one streaming Messages request and returns the final
// normalized response.
func (m *Anthropic) Call(
	ctx context.Context,
	req harness.ModelRequest,
	onPart func(harness.StreamPart),
) (harness.ModelResponse, error) {
	if m == nil {
		return harness.ModelResponse{}, errors.New("anthropic adapter is nil")
	}
	if err := ctx.Err(); err != nil {
		return harness.ModelResponse{}, err
	}
	body, err := buildAnthropicRequest(req)
	if err != nil {
		return harness.ModelResponse{}, err
	}
	resp, err := postJSON(ctx, m.client, m.endpoint, m.headers, body)
	if err != nil {
		return harness.ModelResponse{}, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return harness.ModelResponse{}, readHTTPError(resp, "anthropic")
	}
	defer resp.Body.Close()
	if strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream") {
		return parseAnthropicStream(ctx, resp.Body, onPart)
	}
	return parseAnthropicJSON(resp.Body)
}

type anthropicRequest struct {
	Model     string             `json:"model"`
	MaxTokens int                `json:"max_tokens"`
	System    string             `json:"system,omitempty"`
	Messages  []anthropicMessage `json:"messages"`
	Tools     []anthropicTool    `json:"tools,omitempty"`
	Stream    bool               `json:"stream"`
}

type anthropicMessage struct {
	Role    string           `json:"role"`
	Content []anthropicBlock `json:"content"`
}

type anthropicBlock struct {
	Type      string          `json:"type"`
	Text      string          `json:"text,omitempty"`
	ID        string          `json:"id,omitempty"`
	Name      string          `json:"name,omitempty"`
	Input     json.RawMessage `json:"input,omitempty"`
	ToolUseID string          `json:"tool_use_id,omitempty"`
	Content   *string         `json:"content,omitempty"`
	IsError   bool            `json:"is_error,omitempty"`
}

type anthropicTool struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	InputSchema json.RawMessage `json:"input_schema"`
}

func buildAnthropicRequest(req harness.ModelRequest) ([]byte, error) {
	modelName := strings.TrimSpace(req.Config.Model)
	if modelName == "" {
		return nil, errors.New("model is required")
	}
	maxTokens := req.Config.MaxOutputTokens
	if maxTokens <= 0 {
		maxTokens = defaultAnthropicMaxTok
	}

	var systemParts []string
	if strings.TrimSpace(req.Instructions) != "" {
		systemParts = append(systemParts, req.Instructions)
	}
	messages, systems, err := convertAnthropicMessages(req.Messages)
	if err != nil {
		return nil, err
	}
	systemParts = append(systemParts, systems...)

	tools, err := convertAnthropicTools(req.Tools)
	if err != nil {
		return nil, err
	}
	if len(messages) == 0 {
		return nil, errors.New("at least one message is required")
	}

	wire := anthropicRequest{
		Model:     modelName,
		MaxTokens: maxTokens,
		System:    strings.Join(systemParts, "\n\n"),
		Messages:  messages,
		Tools:     tools,
		Stream:    true,
	}
	return json.Marshal(wire)
}

func convertAnthropicMessages(msgs []harness.Message) ([]anthropicMessage, []string, error) {
	var out []anthropicMessage
	var systems []string
	for _, msg := range msgs {
		switch msg.Role {
		case harness.RoleSystem:
			if text := textFromBlocks(msg.Content); text != "" {
				systems = append(systems, text)
			}

		case harness.RoleUser:
			blocks, err := anthropicUserBlocks(msg.Content)
			if err != nil {
				return nil, nil, err
			}
			out = appendAnthropicMessage(out, "user", blocks)

		case harness.RoleAssistant:
			blocks, err := anthropicAssistantBlocks(msg.Content)
			if err != nil {
				return nil, nil, err
			}
			out = appendAnthropicMessage(out, "assistant", blocks)

		case harness.RoleTool:
			blocks, err := anthropicUserBlocks(msg.Content)
			if err != nil {
				return nil, nil, err
			}
			out = appendAnthropicMessage(out, "user", blocks)

		default:
			return nil, nil, fmt.Errorf("unsupported message role %q", msg.Role)
		}
	}
	return out, systems, nil
}

func appendAnthropicMessage(msgs []anthropicMessage, role string, blocks []anthropicBlock) []anthropicMessage {
	if len(blocks) == 0 {
		return msgs
	}
	if n := len(msgs); n > 0 && msgs[n-1].Role == role {
		msgs[n-1].Content = append(msgs[n-1].Content, blocks...)
		return msgs
	}
	return append(msgs, anthropicMessage{Role: role, Content: blocks})
}

func anthropicUserBlocks(content []harness.ContentBlock) ([]anthropicBlock, error) {
	// tool_result blocks must precede other content in the user turn.
	var toolResults, texts []anthropicBlock
	for _, block := range content {
		switch block.Type {
		case harness.ContentTypeToolResult:
			result, err := anthropicToolResultBlock(block)
			if err != nil {
				return nil, err
			}
			toolResults = append(toolResults, result)
		case harness.ContentTypeText:
			if block.Text != "" {
				texts = append(texts, anthropicBlock{Type: "text", Text: block.Text})
			}
		case harness.ContentTypeThinking, harness.ContentTypeToolCall:
			// not sent in user messages
		default:
			if block.Text != "" {
				texts = append(texts, anthropicBlock{Type: "text", Text: block.Text})
			}
		}
	}
	return append(toolResults, texts...), nil
}

func anthropicToolResultBlock(block harness.ContentBlock) (anthropicBlock, error) {
	if strings.TrimSpace(block.CallID) == "" {
		return anthropicBlock{}, errors.New("tool_result block requires call_id")
	}
	content := toolResultText(block)
	return anthropicBlock{
		Type:      "tool_result",
		ToolUseID: block.CallID,
		Content:   &content,
		IsError:   block.Status == string(harness.ToolResultError) || block.Status == string(harness.ToolResultDenied),
	}, nil
}

func anthropicAssistantBlocks(content []harness.ContentBlock) ([]anthropicBlock, error) {
	var out []anthropicBlock
	for _, block := range content {
		switch block.Type {
		case harness.ContentTypeText:
			if block.Text != "" {
				out = append(out, anthropicBlock{Type: "text", Text: block.Text})
			}
		case harness.ContentTypeToolCall:
			if strings.TrimSpace(block.CallID) == "" || strings.TrimSpace(block.Name) == "" {
				return nil, errors.New("assistant tool_call block requires call_id and name")
			}
			args := block.Arguments
			if len(args) == 0 {
				args = json.RawMessage(`{}`)
			}
			if !isJSONObject(args) {
				return nil, fmt.Errorf("assistant tool call %q arguments must be a JSON object", block.CallID)
			}
			out = append(out, anthropicBlock{
				Type:  "tool_use",
				ID:    block.CallID,
				Name:  block.Name,
				Input: args,
			})
		case harness.ContentTypeThinking:
			// Thinking blocks require provider signatures; v0.1 does not replay them.
		default:
			if block.Text != "" {
				out = append(out, anthropicBlock{Type: "text", Text: block.Text})
			}
		}
	}
	return out, nil
}

func convertAnthropicTools(defs []harness.ToolDefinition) ([]anthropicTool, error) {
	if len(defs) == 0 {
		return nil, nil
	}
	out := make([]anthropicTool, 0, len(defs))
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
		out = append(out, anthropicTool{
			Name:        def.Name,
			Description: def.Description,
			InputSchema: schema,
		})
	}
	return out, nil
}

type anthropicUsage struct {
	InputTokens              int `json:"input_tokens"`
	OutputTokens             int `json:"output_tokens"`
	CacheCreationInputTokens int `json:"cache_creation_input_tokens"`
	CacheReadInputTokens     int `json:"cache_read_input_tokens"`
}

func (u *anthropicUsage) toHarness() harness.Usage {
	if u == nil {
		return harness.Usage{}
	}
	// Anthropic reports cached tokens separately from input_tokens; fold them
	// into InputTokens so Usage.Total matches OpenAI semantics.
	return harness.Usage{
		InputTokens:       u.InputTokens + u.CacheCreationInputTokens + u.CacheReadInputTokens,
		OutputTokens:      u.OutputTokens,
		CachedInputTokens: u.CacheReadInputTokens,
	}
}

func (u *anthropicUsage) merge(other *anthropicUsage) {
	if other == nil {
		return
	}
	if other.InputTokens > 0 {
		u.InputTokens = other.InputTokens
	}
	if other.OutputTokens > 0 {
		u.OutputTokens = other.OutputTokens
	}
	if other.CacheCreationInputTokens > 0 {
		u.CacheCreationInputTokens = other.CacheCreationInputTokens
	}
	if other.CacheReadInputTokens > 0 {
		u.CacheReadInputTokens = other.CacheReadInputTokens
	}
}

type anthropicWireBlock struct {
	Type     string          `json:"type"`
	Text     string          `json:"text"`
	Thinking string          `json:"thinking"`
	ID       string          `json:"id"`
	Name     string          `json:"name"`
	Input    json.RawMessage `json:"input"`
	Data     string          `json:"data"`
}

type anthropicResponse struct {
	ID         string               `json:"id"`
	Type       string               `json:"type"`
	Role       string               `json:"role"`
	Content    []anthropicWireBlock `json:"content"`
	StopReason string               `json:"stop_reason"`
	Usage      *anthropicUsage      `json:"usage"`
	Error      *providerErrorDetail `json:"error"`
}

func parseAnthropicJSON(r io.Reader) (harness.ModelResponse, error) {
	var wire anthropicResponse
	if err := json.NewDecoder(io.LimitReader(r, maxJSONResponseSize)).Decode(&wire); err != nil {
		return harness.ModelResponse{}, invalidResponse("anthropic", "decode response: "+err.Error())
	}
	if wire.Error != nil {
		return harness.ModelResponse{}, anthropicErrorFromDetail(wire.Error)
	}
	if wire.Type == "error" {
		return harness.ModelResponse{}, &harness.ModelError{
			Code:    "provider_error",
			Message: "anthropic error response",
		}
	}
	if wire.Content == nil && wire.StopReason == "" {
		return harness.ModelResponse{}, invalidResponse("anthropic", "response has no content")
	}

	resp := harness.ModelResponse{
		FinishReason: mapAnthropicStopReason(wire.StopReason),
		Usage:        wire.Usage.toHarness(),
	}
	for _, block := range wire.Content {
		switch block.Type {
		case "text":
			if block.Text != "" {
				resp.Content = append(resp.Content, harness.ContentBlock{
					Type: harness.ContentTypeText,
					Text: block.Text,
				})
			}
		case "thinking":
			if block.Thinking != "" {
				resp.Content = append(resp.Content, harness.ContentBlock{
					Type: harness.ContentTypeThinking,
					Text: block.Thinking,
				})
			}
		case "tool_use":
			cb, err := anthropicToolUseBlock(block)
			if err != nil {
				return harness.ModelResponse{}, err
			}
			resp.Content = append(resp.Content, cb)
		case "redacted_thinking":
			// Encrypted reasoning; not representable in the canonical model.
		default:
			// Ignore unknown/future block types.
		}
	}
	return resp, nil
}

func anthropicToolUseBlock(block anthropicWireBlock) (harness.ContentBlock, error) {
	if strings.TrimSpace(block.ID) == "" || strings.TrimSpace(block.Name) == "" {
		return harness.ContentBlock{}, invalidResponse("anthropic", "tool_use block missing id or name")
	}
	args := bytes.TrimSpace(block.Input)
	if len(args) == 0 || string(args) == "null" {
		args = []byte("{}")
	}
	if !isJSONObject(args) {
		return harness.ContentBlock{}, invalidResponse("anthropic",
			fmt.Sprintf("tool_use %q input is not a JSON object", block.Name))
	}
	return harness.ContentBlock{
		Type:      harness.ContentTypeToolCall,
		CallID:    block.ID,
		Name:      block.Name,
		Arguments: append(json.RawMessage(nil), args...),
	}, nil
}

type anthropicStreamEnvelope struct {
	Type         string                  `json:"type"`
	Message      *anthropicStreamMessage `json:"message"`
	Index        int                     `json:"index"`
	ContentBlock *anthropicWireBlock     `json:"content_block"`
	Delta        *anthropicStreamDelta   `json:"delta"`
	Usage        *anthropicUsage         `json:"usage"`
	Error        *providerErrorDetail    `json:"error"`
}

type anthropicStreamMessage struct {
	ID         string          `json:"id"`
	Type       string          `json:"type"`
	Role       string          `json:"role"`
	Model      string          `json:"model"`
	StopReason *string         `json:"stop_reason"`
	Usage      *anthropicUsage `json:"usage"`
}

type anthropicStreamDelta struct {
	Type         string  `json:"type"`
	Text         string  `json:"text"`
	Thinking     string  `json:"thinking"`
	PartialJSON  string  `json:"partial_json"`
	Signature    string  `json:"signature"`
	StopReason   *string `json:"stop_reason"`
	StopSequence *string `json:"stop_sequence"`
}

type anthropicBlockAccumulator struct {
	typ       string
	id        string
	name      string
	initial   []byte
	text      strings.Builder
	reasoning strings.Builder
	partial   strings.Builder
}

func parseAnthropicStream(
	ctx context.Context,
	r io.Reader,
	onPart func(harness.StreamPart),
) (harness.ModelResponse, error) {
	blocks := make(map[int]*anthropicBlockAccumulator)
	var order []int
	getBlock := func(index int, typ string) *anthropicBlockAccumulator {
		acc := blocks[index]
		if acc == nil {
			acc = &anthropicBlockAccumulator{typ: typ}
			blocks[index] = acc
			order = append(order, index)
		}
		if acc.typ == "" && typ != "" {
			acc.typ = typ
		}
		return acc
	}

	var (
		usage      anthropicUsage
		stopReason string
		sawEvent   bool
	)

	err := readSSE(ctx, r, func(ev sseEvent) error {
		data := strings.TrimSpace(string(ev.Data))
		if data == "" {
			return nil
		}
		var env anthropicStreamEnvelope
		if err := json.Unmarshal([]byte(data), &env); err != nil {
			return invalidResponse("anthropic", "decode stream event: "+err.Error())
		}
		eventType := env.Type
		if eventType == "" {
			eventType = ev.Event
		}
		if eventType == "" {
			return nil
		}
		sawEvent = true

		switch eventType {
		case "ping":
			return nil

		case "error":
			if env.Error != nil {
				return anthropicErrorFromDetail(env.Error)
			}
			return &harness.ModelError{
				Code:    "provider_error",
				Message: truncateMessage(data),
			}

		case "message_start":
			if env.Message != nil {
				usage.merge(env.Message.Usage)
				if env.Message.StopReason != nil && *env.Message.StopReason != "" {
					stopReason = *env.Message.StopReason
				}
			}

		case "content_block_start":
			cb := env.ContentBlock
			if cb == nil {
				return invalidResponse("anthropic", "content_block_start missing content_block")
			}
			acc := getBlock(env.Index, cb.Type)
			switch cb.Type {
			case "tool_use":
				if cb.ID != "" {
					acc.id = cb.ID
				}
				if cb.Name != "" {
					acc.name = cb.Name
				}
				initial := bytes.TrimSpace(cb.Input)
				if len(initial) > 0 && string(initial) != "{}" && string(initial) != "null" {
					acc.initial = append([]byte(nil), initial...)
				}
			case "text":
				if cb.Text != "" {
					acc.text.WriteString(cb.Text)
					emitPart(onPart, harness.StreamPart{Type: harness.StreamTextDelta, Text: cb.Text})
				}
			case "thinking":
				if cb.Thinking != "" {
					acc.reasoning.WriteString(cb.Thinking)
					emitPart(onPart, harness.StreamPart{Type: harness.StreamReasoningDelta, Text: cb.Thinking})
				}
			}

		case "content_block_delta":
			d := env.Delta
			if d == nil {
				return nil
			}
			acc := getBlock(env.Index, "")
			if d.Text != "" {
				if acc.typ == "" {
					acc.typ = "text"
				}
				acc.text.WriteString(d.Text)
				emitPart(onPart, harness.StreamPart{Type: harness.StreamTextDelta, Text: d.Text})
			}
			if d.Thinking != "" {
				if acc.typ == "" {
					acc.typ = "thinking"
				}
				acc.reasoning.WriteString(d.Thinking)
				emitPart(onPart, harness.StreamPart{Type: harness.StreamReasoningDelta, Text: d.Thinking})
			}
			if d.PartialJSON != "" {
				if acc.typ == "" {
					acc.typ = "tool_use"
				}
				acc.partial.WriteString(d.PartialJSON)
				emitPart(onPart, harness.StreamPart{
					Type:   harness.StreamToolInputDelta,
					CallID: acc.id,
					Name:   acc.name,
					Text:   d.PartialJSON,
				})
			}

		case "content_block_stop":
			// Blocks are materialized in index order after the stream ends.

		case "message_delta":
			if env.Delta != nil && env.Delta.StopReason != nil && *env.Delta.StopReason != "" {
				stopReason = *env.Delta.StopReason
			}
			usage.merge(env.Usage)

		case "message_stop":
			return errSSEStop

		default:
			// Ignore unknown/future events for forward compatibility.
		}
		return nil
	})
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return harness.ModelResponse{}, ctxErr
		}
		return harness.ModelResponse{}, err
	}
	if !sawEvent {
		return harness.ModelResponse{}, invalidResponse("anthropic", "empty stream")
	}

	sort.Ints(order)
	resp := harness.ModelResponse{
		FinishReason: mapAnthropicStopReason(stopReason),
		Usage:        usage.toHarness(),
	}
	for _, idx := range order {
		acc := blocks[idx]
		switch acc.typ {
		case "text":
			if acc.text.Len() > 0 {
				resp.Content = append(resp.Content, harness.ContentBlock{
					Type: harness.ContentTypeText,
					Text: acc.text.String(),
				})
			}
		case "thinking":
			if acc.reasoning.Len() > 0 {
				resp.Content = append(resp.Content, harness.ContentBlock{
					Type: harness.ContentTypeThinking,
					Text: acc.reasoning.String(),
				})
			}
		case "tool_use":
			if strings.TrimSpace(acc.id) == "" || strings.TrimSpace(acc.name) == "" {
				return harness.ModelResponse{}, invalidResponse("anthropic", "streamed tool_use missing id or name")
			}
			args := strings.TrimSpace(acc.partial.String())
			if args == "" && len(acc.initial) > 0 {
				args = strings.TrimSpace(string(acc.initial))
			}
			if args == "" {
				args = "{}"
			}
			if !isJSONObject([]byte(args)) {
				return harness.ModelResponse{}, invalidResponse("anthropic",
					fmt.Sprintf("streamed tool_use %q input is not a JSON object", acc.name))
			}
			resp.Content = append(resp.Content, harness.ContentBlock{
				Type:      harness.ContentTypeToolCall,
				CallID:    acc.id,
				Name:      acc.name,
				Arguments: json.RawMessage(args),
			})
		}
	}
	if len(resp.Content) == 0 && stopReason == "" {
		return harness.ModelResponse{}, invalidResponse("anthropic", "stream contained no content")
	}
	return resp, nil
}

func mapAnthropicStopReason(raw string) harness.FinishReason {
	switch raw {
	case "end_turn", "stop_sequence":
		return harness.FinishStop
	case "tool_use":
		return harness.FinishToolCalls
	case "max_tokens", "model_context_window_exceeded":
		return harness.FinishLength
	case "refusal":
		return harness.FinishContentFilter
	case "pause_turn":
		return harness.FinishOther
	default:
		return harness.FinishOther
	}
}

func anthropicErrorFromDetail(detail *providerErrorDetail) error {
	code := "provider_error"
	message := "anthropic error"
	if detail != nil {
		switch {
		case detail.Type != "":
			code = detail.Type
		case detail.Code != "":
			code = detail.Code
		}
		if detail.Message != "" {
			message = detail.Message
		}
	}
	return &harness.ModelError{
		Code:      code,
		Message:   truncateMessage(message),
		Retryable: isRetryableAnthropicError(code),
	}
}

func isRetryableAnthropicError(code string) bool {
	switch strings.ToLower(code) {
	case "overloaded_error", "api_error", "rate_limit_error", "timeout_error", "server_error":
		return true
	default:
		return false
	}
}
