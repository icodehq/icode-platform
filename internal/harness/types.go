// SPDX-License-Identifier: AGPL-3.0-or-later

// Package harness implements the stateless agent step executor.
package harness

import (
	"encoding/json"
	"time"

	"github.com/icodehq/icode-platform/internal/events"
)

// StepKind identifies the durable work unit executed by the harness.
type StepKind string

const (
	StepModelCall StepKind = "model_call"
	StepToolBatch StepKind = "tool_batch"
)

// Step is one claimed durable unit of work.
type Step struct {
	ID      string          `json:"id"`
	Kind    StepKind        `json:"kind"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

// ModelConfig selects the model and its basic limits.
type ModelConfig struct {
	Provider            string `json:"provider,omitempty"`
	Model               string `json:"model"`
	ContextWindowTokens int    `json:"context_window_tokens,omitempty"`
	MaxOutputTokens     int    `json:"max_output_tokens,omitempty"`
}

// ApprovalMode controls whether a tool call runs immediately, asks a human,
// or is denied without execution.
type ApprovalMode string

const (
	ApprovalModeAllow ApprovalMode = "allow"
	ApprovalModeAsk   ApprovalMode = "ask"
	ApprovalModeDeny  ApprovalMode = "deny"
)

// Valid reports whether m is a known approval mode.
func (m ApprovalMode) Valid() bool {
	switch m {
	case ApprovalModeAllow, ApprovalModeAsk, ApprovalModeDeny:
		return true
	default:
		return false
	}
}

// ToolBinding enables one tool for an agent and optionally overrides its mode.
type ToolBinding struct {
	Name         string       `json:"name"`
	Enabled      bool         `json:"enabled"`
	ApprovalMode ApprovalMode `json:"approval_mode,omitempty"`
}

// StopPolicy bounds one turn or task execution.
type StopPolicy struct {
	MaxSteps     int `json:"max_steps,omitempty"`
	MaxToolCalls int `json:"max_tool_calls,omitempty"`
	MaxTokens    int `json:"max_tokens,omitempty"`
}

// AgentConfig is the compiled, immutable view of an Agent App used for a step.
type AgentConfig struct {
	Instructions string        `json:"instructions"`
	Model        ModelConfig   `json:"model"`
	Tools        []ToolBinding `json:"tools,omitempty"`
	StopWhen     StopPolicy    `json:"stop_when,omitempty"`
}

// RuntimeContext identifies the call site and external attribution for a step.
// Secrets must not be placed here.
type RuntimeContext struct {
	TaskID      string `json:"task_id,omitempty"`
	SessionID   string `json:"session_id,omitempty"`
	RunID       string `json:"run_id,omitempty"`
	ActorID     string `json:"actor_id,omitempty"`
	ExternalRef string `json:"external_ref,omitempty"`
	WorkspaceID string `json:"workspace_id,omitempty"`
	TraceID     string `json:"trace_id,omitempty"`
}

// Usage is token usage for one model call or accumulated execution.
type Usage struct {
	InputTokens       int `json:"input_tokens"`
	OutputTokens      int `json:"output_tokens"`
	CachedInputTokens int `json:"cached_input_tokens,omitempty"`
	ReasoningTokens   int `json:"reasoning_tokens,omitempty"`
}

// Total returns input plus output tokens.
func (u Usage) Total() int { return u.InputTokens + u.OutputTokens }

// Add returns the sum of two usage records.
func (u Usage) Add(other Usage) Usage {
	return Usage{
		InputTokens:       u.InputTokens + other.InputTokens,
		OutputTokens:      u.OutputTokens + other.OutputTokens,
		CachedInputTokens: u.CachedInputTokens + other.CachedInputTokens,
		ReasoningTokens:   u.ReasoningTokens + other.ReasoningTokens,
	}
}

// RunState is the worker-supplied execution state before the current step.
type RunState struct {
	StepCount     int   `json:"step_count"`
	ToolCallCount int   `json:"tool_call_count"`
	Usage         Usage `json:"usage"`
}

// Message roles used by the canonical model conversation.
const (
	RoleSystem    = "system"
	RoleUser      = "user"
	RoleAssistant = "assistant"
	RoleTool      = "tool"
)

// Content block types used by the canonical model conversation.
const (
	ContentTypeText       = "text"
	ContentTypeThinking   = "thinking"
	ContentTypeToolCall   = "tool_call"
	ContentTypeToolResult = "tool_result"
)

// ContentBlock is a provider-neutral piece of a message.
type ContentBlock struct {
	Type      string          `json:"type"`
	Text      string          `json:"text,omitempty"`
	CallID    string          `json:"call_id,omitempty"`
	Name      string          `json:"name,omitempty"`
	Arguments json.RawMessage `json:"arguments,omitempty"`
	Status    string          `json:"status,omitempty"`
	Output    json.RawMessage `json:"output,omitempty"`
	Error     string          `json:"error,omitempty"`
}

// Message is a provider-neutral conversation message.
type Message struct {
	Role    string         `json:"role"`
	Content []ContentBlock `json:"content"`
}

// ToolDefinition describes one tool exposed to the model.
type ToolDefinition struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	InputSchema json.RawMessage `json:"input_schema,omitempty"`
}

// ToolCall is one model-requested tool invocation.
type ToolCall struct {
	CallID    string          `json:"call_id"`
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments,omitempty"`
}

// ToolResultStatus is the outcome status of a tool invocation.
type ToolResultStatus string

const (
	ToolResultOK     ToolResultStatus = "ok"
	ToolResultError  ToolResultStatus = "error"
	ToolResultDenied ToolResultStatus = "denied"
)

// ToolResult is the execution result of one tool call.
type ToolResult struct {
	CallID string           `json:"call_id"`
	Name   string           `json:"name"`
	Status ToolResultStatus `json:"status"`
	Output json.RawMessage  `json:"output,omitempty"`
	Error  string           `json:"error,omitempty"`
}

// AuthorizationKind is the policy outcome for a tool call.
type AuthorizationKind string

const (
	AuthorizationAllow           AuthorizationKind = "allow"
	AuthorizationDeny            AuthorizationKind = "deny"
	AuthorizationRequireApproval AuthorizationKind = "require_approval"
)

// Authorization is returned by Toolbox.Authorize.
type Authorization struct {
	Kind     AuthorizationKind
	Reason   string
	Approval *ApprovalRequest
}

// ApprovalRequest is a pending human decision for one tool call.
type ApprovalRequest struct {
	ToolCallID string          `json:"tool_call_id"`
	ToolName   string          `json:"tool_name"`
	Title      string          `json:"title,omitempty"`
	Prompt     string          `json:"prompt,omitempty"`
	Arguments  json.RawMessage `json:"arguments,omitempty"`
}

// ApprovalOutcome is a human decision for a pending approval.
type ApprovalOutcome string

const (
	ApprovalOutcomeApproved ApprovalOutcome = "approved"
	ApprovalOutcomeRejected ApprovalOutcome = "rejected"
)

// ApprovalDecision is supplied back to the harness for a resumed tool batch.
type ApprovalDecision struct {
	Outcome ApprovalOutcome `json:"outcome"`
	Reason  string          `json:"reason,omitempty"`
}

// PendingToolCall is a call waiting for an external/custom tool result.
type PendingToolCall struct {
	CallID    string          `json:"call_id"`
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments,omitempty"`
}

// FinishReason is the normalized reason a model call ended.
type FinishReason string

const (
	FinishStop          FinishReason = "stop"
	FinishToolCalls     FinishReason = "tool_calls"
	FinishLength        FinishReason = "length"
	FinishContentFilter FinishReason = "content_filter"
	FinishError         FinishReason = "error"
	FinishOther         FinishReason = "other"
)

// ToolBatchPayload is the Step.Payload for a tool_batch step.
type ToolBatchPayload struct {
	Calls []ToolCall `json:"calls"`
}

// Agent input payload kinds.
const (
	AgentInputKindMessage = "message"
	AgentInputKindCancel  = "cancel"
)

// AgentInputPayload is stored in the agent_input event.
type AgentInputPayload struct {
	Kind    string         `json:"kind,omitempty"`
	Content []ContentBlock `json:"content,omitempty"`
}

// ModelOutputPayload is stored in the model_output event.
type ModelOutputPayload struct {
	Provider     string         `json:"provider,omitempty"`
	Model        string         `json:"model,omitempty"`
	Content      []ContentBlock `json:"content"`
	FinishReason FinishReason   `json:"finish_reason"`
	Usage        Usage          `json:"usage"`
}

// ToolResultPayload is stored in the tool_result event.
type ToolResultPayload struct {
	CallID     string           `json:"call_id"`
	ToolName   string           `json:"tool_name"`
	Status     ToolResultStatus `json:"status"`
	Output     json.RawMessage  `json:"output,omitempty"`
	Error      string           `json:"error,omitempty"`
	DurationMS int64            `json:"duration_ms,omitempty"`
}

// StreamPartType identifies an ephemeral UI/SSE stream frame.
type StreamPartType string

const (
	StreamStepStart      StreamPartType = "step-start"
	StreamTextDelta      StreamPartType = "text-delta"
	StreamReasoningDelta StreamPartType = "reasoning-delta"
	StreamToolInputDelta StreamPartType = "tool-input-delta"
	StreamToolCall       StreamPartType = "tool-call"
	StreamToolResult     StreamPartType = "tool-result"
	StreamToolError      StreamPartType = "tool-error"
	StreamToolDenied     StreamPartType = "tool-denied"
	StreamStepFinish     StreamPartType = "step-finish"
	StreamFinish         StreamPartType = "finish"
	StreamError          StreamPartType = "error"
)

// StreamPart is an ephemeral stream frame. It is never durable truth.
type StreamPart struct {
	Type   StreamPartType  `json:"type"`
	StepID string          `json:"step_id,omitempty"`
	CallID string          `json:"call_id,omitempty"`
	Name   string          `json:"name,omitempty"`
	Text   string          `json:"text,omitempty"`
	Data   json.RawMessage `json:"data,omitempty"`
}

// Checkpoint is a materialized conversation prefix from earlier compaction.
type Checkpoint struct {
	ID            string    `json:"id,omitempty"`
	UpToSequence  int64     `json:"up_to_sequence"`
	Messages      []Message `json:"messages,omitempty"`
	Summary       string    `json:"summary,omitempty"`
	TokenEstimate int       `json:"token_estimate,omitempty"`
}

// StepInput is the complete, immutable input snapshot for one step.
type StepInput struct {
	Agent      AgentConfig                 `json:"agent"`
	Step       Step                        `json:"step"`
	History    []events.Durable            `json:"history,omitempty"`
	Checkpoint *Checkpoint                 `json:"checkpoint,omitempty"`
	State      RunState                    `json:"state,omitempty"`
	Runtime    RuntimeContext              `json:"runtime,omitempty"`
	Approvals  map[string]ApprovalDecision `json:"approvals,omitempty"`
}

// Signal tells the worker what to do after a step.
type Signal string

const (
	SignalContinue     Signal = "continue"
	SignalWaitInput    Signal = "wait_input"
	SignalWaitApproval Signal = "wait_approval"
	SignalWaitTool     Signal = "wait_tool"
	SignalComplete     Signal = "complete"
	SignalFailed       Signal = "failed"
)

// StoppedBy explains why the harness stopped a loop or step sequence.
type StoppedBy string

const (
	StoppedByModel              StoppedBy = "model"
	StoppedByStopCondition      StoppedBy = "stop-condition"
	StoppedByApproval           StoppedBy = "approval"
	StoppedByToolWithoutExecute StoppedBy = "tool-without-execute"
	StoppedByInputRequired      StoppedBy = "input-required"
	StoppedByError              StoppedBy = "error"
)

// NextStep is the plan for the durable step the worker should create next.
type NextStep struct {
	Kind    StepKind        `json:"kind"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

// Failure is a structured terminal failure.
type Failure struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// StepOutcome is the uncommitted result of one step.
type StepOutcome struct {
	Events           []events.Draft    `json:"events,omitempty"`
	Signal           Signal            `json:"signal"`
	Next             *NextStep         `json:"next,omitempty"`
	StoppedBy        StoppedBy         `json:"stopped_by,omitempty"`
	PendingApprovals []ApprovalRequest `json:"pending_approvals,omitempty"`
	PendingToolCalls []PendingToolCall `json:"pending_tool_calls,omitempty"`
	Usage            Usage             `json:"usage,omitempty"`
	Failure          *Failure          `json:"failure,omitempty"`
}

// Now returns the current UTC time. It exists for future clock injection.
func Now() time.Time { return time.Now().UTC() }
