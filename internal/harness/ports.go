// SPDX-License-Identifier: AGPL-3.0-or-later

package harness

import (
	"context"
	"errors"
)

// ModelRequest is the normalized request passed to a provider adapter.
type ModelRequest struct {
	Config       ModelConfig
	Instructions string
	Messages     []Message
	Tools        []ToolDefinition
}

// ModelResponse is a completed, normalized model response.
type ModelResponse struct {
	Content      []ContentBlock
	FinishReason FinishReason
	Usage        Usage
}

// ModelGateway is implemented by provider adapters (OpenAI-compatible, etc.).
// Streaming deltas are reported through onPart as ephemeral stream parts.
type ModelGateway interface {
	Call(ctx context.Context, req ModelRequest, onPart func(StreamPart)) (ModelResponse, error)
}

// ToolEnv is the scoped context passed to tool definitions, authorization,
// and execution. Secrets belong in the adapter, not in prompt context.
type ToolEnv struct {
	Agent   AgentConfig
	Runtime RuntimeContext
}

// Toolbox is implemented by the tool layer (built-ins, sandbox, MCP, custom).
type Toolbox interface {
	Definitions(ctx context.Context, env ToolEnv) ([]ToolDefinition, error)
	Authorize(ctx context.Context, env ToolEnv, call ToolCall) (Authorization, error)
	Execute(ctx context.Context, env ToolEnv, call ToolCall, onUpdate func(StreamPart)) (ToolResult, error)
}

// ModelError describes a model provider failure and whether retrying the step
// may succeed.
type ModelError struct {
	Code      string
	Message   string
	Retryable bool
	Err       error
}

func (e *ModelError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	if e.Err != nil {
		return e.Err.Error()
	}
	return e.Code
}

// Unwrap exposes the underlying provider error, if any.
func (e *ModelError) Unwrap() error { return e.Err }

// IsRetryable reports whether err is a retryable model error.
func IsRetryable(err error) bool {
	var me *ModelError
	if errors.As(err, &me) {
		return me.Retryable
	}
	return false
}
