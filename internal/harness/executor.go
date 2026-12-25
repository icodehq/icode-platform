// SPDX-License-Identifier: AGPL-3.0-or-later

package harness

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/icodehq/icode-platform/internal/events"
)

// Harness executes one durable step at a time. It owns no persistent state.
type Harness struct {
	model ModelGateway
	tools Toolbox
}

// New constructs a harness with its model gateway and tool layer.
func New(model ModelGateway, tools Toolbox) *Harness {
	return &Harness{model: model, tools: tools}
}

// ExecuteStep runs exactly one step (model_call or tool_batch) and returns
// uncommitted event drafts plus the next decision. It never writes to the
// database or creates the next step; the worker/store owns persistence and
// scheduling.
func (h *Harness) ExecuteStep(
	ctx context.Context,
	in StepInput,
	emit func(StreamPart),
) (StepOutcome, error) {
	if h == nil {
		return StepOutcome{}, errors.New("harness is nil")
	}
	if h.model == nil {
		return StepOutcome{}, errors.New("model gateway is nil")
	}
	if h.tools == nil {
		return StepOutcome{}, errors.New("toolbox is nil")
	}
	if err := ctx.Err(); err != nil {
		return StepOutcome{}, err
	}
	if strings.TrimSpace(in.Step.ID) == "" {
		return StepOutcome{}, errors.New("step id is required")
	}

	emitPart(emit, StreamPart{Type: StreamStepStart, StepID: in.Step.ID})

	var (
		out StepOutcome
		err error
	)
	switch in.Step.Kind {
	case StepModelCall:
		out, err = h.executeModelCall(ctx, in, emit)
	case StepToolBatch:
		out, err = h.executeToolBatch(ctx, in, emit)
	default:
		err = fmt.Errorf("unsupported step kind %q", in.Step.Kind)
	}
	if err != nil {
		emitPart(emit, StreamPart{Type: StreamError, StepID: in.Step.ID, Text: err.Error()})
		return StepOutcome{}, err
	}

	emitPart(emit, StreamPart{
		Type:   StreamStepFinish,
		StepID: in.Step.ID,
		Data: mustJSON(struct {
			Signal    Signal    `json:"signal"`
			StoppedBy StoppedBy `json:"stopped_by,omitempty"`
		}{Signal: out.Signal, StoppedBy: out.StoppedBy}),
	})
	if out.Signal == SignalComplete || out.Signal == SignalFailed {
		emitPart(emit, StreamPart{Type: StreamFinish, StepID: in.Step.ID})
	}
	return out, nil
}

func (h *Harness) executeModelCall(
	ctx context.Context,
	in StepInput,
	emit func(StreamPart),
) (StepOutcome, error) {
	if failure := checkStartLimits(in); failure != nil {
		return failedOutcome(failure, nil), nil
	}

	messages, err := buildMessages(in)
	if err != nil {
		return StepOutcome{}, err
	}

	defs, err := h.tools.Definitions(ctx, ToolEnv{Agent: in.Agent, Runtime: in.Runtime})
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return StepOutcome{}, ctxErr
		}
		return StepOutcome{}, fmt.Errorf("tool definitions: %w", err)
	}
	toolDefs := enabledToolDefinitions(in.Agent, defs)

	req := ModelRequest{
		Config:       in.Agent.Model,
		Instructions: in.Agent.Instructions,
		Messages:     messages,
		Tools:        toolDefs,
	}

	resp, err := h.model.Call(ctx, req, func(part StreamPart) {
		if part.StepID == "" {
			part.StepID = in.Step.ID
		}
		emitPart(emit, part)
	})
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return StepOutcome{}, ctxErr
		}
		return StepOutcome{}, err
	}

	toolCalls, err := toolCallsFromContent(resp.Content)
	if err != nil {
		return StepOutcome{}, err
	}

	payload := ModelOutputPayload{
		Provider:     in.Agent.Model.Provider,
		Model:        in.Agent.Model.Model,
		Content:      resp.Content,
		FinishReason: resp.FinishReason,
		Usage:        resp.Usage,
	}
	draft := events.Draft{Kind: events.KindModelOutput, Payload: mustJSON(payload)}

	for _, call := range toolCalls {
		emitPart(emit, StreamPart{
			Type:   StreamToolCall,
			StepID: in.Step.ID,
			CallID: call.CallID,
			Name:   call.Name,
			Data:   call.Arguments,
		})
	}

	out := StepOutcome{
		Events: []events.Draft{draft},
		Usage:  resp.Usage,
	}

	if len(toolCalls) == 0 {
		out.Signal = SignalComplete
		out.StoppedBy = StoppedByModel
		return out, nil
	}

	if failure := checkToolCallLimit(in, len(toolCalls)); failure != nil {
		out.Signal = SignalFailed
		out.StoppedBy = StoppedByStopCondition
		out.Failure = failure
		return out, nil
	}

	policy := in.Agent.StopWhen
	totalUsage := in.State.Usage.Add(resp.Usage)
	if policy.MaxTokens > 0 && totalUsage.Total() >= policy.MaxTokens {
		out.Signal = SignalFailed
		out.StoppedBy = StoppedByStopCondition
		out.Failure = &Failure{Code: "token_limit_exceeded", Message: "token budget exhausted"}
		return out, nil
	}
	if stepLimitReachedForNext(in) {
		out.Signal = SignalFailed
		out.StoppedBy = StoppedByStopCondition
		out.Failure = &Failure{Code: "step_limit_exceeded", Message: "step budget exhausted"}
		return out, nil
	}

	out.Signal = SignalContinue
	out.Next = &NextStep{
		Kind:    StepToolBatch,
		Payload: mustJSON(ToolBatchPayload{Calls: toolCalls}),
	}
	return out, nil
}

func (h *Harness) executeToolBatch(
	ctx context.Context,
	in StepInput,
	emit func(StreamPart),
) (StepOutcome, error) {
	if failure := checkStartLimits(in); failure != nil {
		return failedOutcome(failure, nil), nil
	}

	if len(in.Step.Payload) == 0 {
		return StepOutcome{}, errors.New("tool_batch payload is required")
	}
	var payload ToolBatchPayload
	if err := json.Unmarshal(in.Step.Payload, &payload); err != nil {
		return StepOutcome{}, fmt.Errorf("decode tool_batch payload: %w", err)
	}
	calls, err := normalizeToolCalls(payload.Calls)
	if err != nil {
		return StepOutcome{}, err
	}
	if failure := checkToolCallLimit(in, len(calls)); failure != nil {
		return failedOutcome(failure, nil), nil
	}

	env := ToolEnv{Agent: in.Agent, Runtime: in.Runtime}

	type plannedCall struct {
		call       ToolCall
		execute    bool
		denyReason string
	}
	plans := make([]plannedCall, 0, len(calls))
	var pendingApprovals []ApprovalRequest

	for _, call := range calls {
		if decision, ok := in.Approvals[call.CallID]; ok {
			switch decision.Outcome {
			case ApprovalOutcomeApproved:
				plans = append(plans, plannedCall{call: call, execute: true})
			case ApprovalOutcomeRejected:
				reason := decision.Reason
				if reason == "" {
					reason = "rejected by user"
				}
				plans = append(plans, plannedCall{call: call, denyReason: reason})
			default:
				return StepOutcome{}, fmt.Errorf("invalid approval outcome %q for call %q", decision.Outcome, call.CallID)
			}
			continue
		}

		auth, err := h.tools.Authorize(ctx, env, call)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return StepOutcome{}, ctxErr
			}
			return StepOutcome{}, fmt.Errorf("authorize tool %q: %w", call.Name, err)
		}
		switch auth.Kind {
		case AuthorizationAllow:
			plans = append(plans, plannedCall{call: call, execute: true})
		case AuthorizationDeny:
			reason := auth.Reason
			if reason == "" {
				reason = "denied by policy"
			}
			plans = append(plans, plannedCall{call: call, denyReason: reason})
		case AuthorizationRequireApproval:
			request := ApprovalRequest{
				ToolCallID: call.CallID,
				ToolName:   call.Name,
				Title:      fmt.Sprintf("Approve %s?", call.Name),
				Prompt:     "Allow this tool call to run?",
				Arguments:  call.Arguments,
			}
			if auth.Approval != nil {
				request = *auth.Approval
				if request.ToolCallID == "" {
					request.ToolCallID = call.CallID
				}
				if request.ToolName == "" {
					request.ToolName = call.Name
				}
				if len(request.Arguments) == 0 {
					request.Arguments = call.Arguments
				}
			}
			pendingApprovals = append(pendingApprovals, request)
		default:
			return StepOutcome{}, fmt.Errorf("invalid authorization kind %q for tool %q", auth.Kind, call.Name)
		}
	}

	// v0.1 uses an atomic batch approval policy: if any call needs approval,
	// nothing in this batch executes until all pending decisions arrive.
	if len(pendingApprovals) > 0 {
		return StepOutcome{
			Signal:           SignalWaitApproval,
			StoppedBy:        StoppedByApproval,
			PendingApprovals: pendingApprovals,
		}, nil
	}

	var drafts []events.Draft
	for _, plan := range plans {
		started := time.Now()
		var result ToolResult

		if plan.denyReason != "" {
			result = ToolResult{
				CallID: plan.call.CallID,
				Name:   plan.call.Name,
				Status: ToolResultDenied,
				Error:  plan.denyReason,
			}
		} else {
			res, execErr := h.tools.Execute(ctx, env, plan.call, func(part StreamPart) {
				if part.StepID == "" {
					part.StepID = in.Step.ID
				}
				if part.CallID == "" {
					part.CallID = plan.call.CallID
				}
				if part.Name == "" {
					part.Name = plan.call.Name
				}
				emitPart(emit, part)
			})
			if execErr != nil {
				if ctxErr := ctx.Err(); ctxErr != nil {
					return StepOutcome{}, ctxErr
				}
				res = ToolResult{
					CallID: plan.call.CallID,
					Name:   plan.call.Name,
					Status: ToolResultError,
					Error:  execErr.Error(),
				}
			}
			if res.CallID == "" {
				res.CallID = plan.call.CallID
			}
			if res.Name == "" {
				res.Name = plan.call.Name
			}
			switch res.Status {
			case "":
				res.Status = ToolResultOK
			case ToolResultOK, ToolResultError, ToolResultDenied:
			default:
				return StepOutcome{}, fmt.Errorf("tool %q returned invalid status %q", plan.call.Name, res.Status)
			}
			result = res
		}

		resultPayload := ToolResultPayload{
			CallID:     result.CallID,
			ToolName:   result.Name,
			Status:     result.Status,
			Output:     result.Output,
			Error:      result.Error,
			DurationMS: time.Since(started).Milliseconds(),
		}
		data := mustJSON(resultPayload)
		drafts = append(drafts, events.Draft{Kind: events.KindToolResult, Payload: data})

		partType := StreamToolResult
		switch result.Status {
		case ToolResultError:
			partType = StreamToolError
		case ToolResultDenied:
			partType = StreamToolDenied
		}
		emitPart(emit, StreamPart{
			Type:   partType,
			StepID: in.Step.ID,
			CallID: result.CallID,
			Name:   result.Name,
			Text:   result.Error,
			Data:   data,
		})
	}

	out := StepOutcome{Events: drafts}
	if stepLimitReachedForNext(in) {
		failure := &Failure{Code: "step_limit_exceeded", Message: "step budget exhausted"}
		return failedOutcome(failure, drafts), nil
	}
	out.Signal = SignalContinue
	out.Next = &NextStep{Kind: StepModelCall, Payload: json.RawMessage(`{}`)}
	return out, nil
}

func checkStartLimits(in StepInput) *Failure {
	policy := in.Agent.StopWhen
	if policy.MaxSteps > 0 && in.State.StepCount >= policy.MaxSteps {
		return &Failure{Code: "step_limit_exceeded", Message: "step budget exhausted"}
	}
	if policy.MaxTokens > 0 && in.State.Usage.Total() >= policy.MaxTokens {
		return &Failure{Code: "token_limit_exceeded", Message: "token budget exhausted"}
	}
	return nil
}

func checkToolCallLimit(in StepInput, count int) *Failure {
	policy := in.Agent.StopWhen
	if policy.MaxToolCalls > 0 && in.State.ToolCallCount+count > policy.MaxToolCalls {
		return &Failure{Code: "tool_call_limit_exceeded", Message: "tool call budget exhausted"}
	}
	return nil
}

// stepLimitReachedForNext reports whether no durable step budget remains after
// the current step completes.
func stepLimitReachedForNext(in StepInput) bool {
	policy := in.Agent.StopWhen
	return policy.MaxSteps > 0 && in.State.StepCount+1 >= policy.MaxSteps
}

func failedOutcome(failure *Failure, drafts []events.Draft) StepOutcome {
	return StepOutcome{
		Events:    drafts,
		Signal:    SignalFailed,
		StoppedBy: StoppedByStopCondition,
		Failure:   failure,
	}
}

func emitPart(emit func(StreamPart), part StreamPart) {
	if emit != nil {
		emit(part)
	}
}

func mustJSON(v any) json.RawMessage {
	raw, err := json.Marshal(v)
	if err != nil {
		// All values passed here are controlled internal structs.
		panic(fmt.Sprintf("marshal harness JSON: %v", err))
	}
	return raw
}
