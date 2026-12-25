// SPDX-License-Identifier: AGPL-3.0-or-later

package harness

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/icodehq/icode-platform/internal/events"
)

type fakeModel struct {
	calls int
	req   ModelRequest
	resp  ModelResponse
	err   error
	parts []StreamPart
}

func (f *fakeModel) Call(_ context.Context, req ModelRequest, onPart func(StreamPart)) (ModelResponse, error) {
	f.calls++
	f.req = req
	for _, part := range f.parts {
		onPart(part)
	}
	return f.resp, f.err
}

type fakeToolbox struct {
	defs       []ToolDefinition
	auth       map[string]Authorization
	authErr    error
	results    map[string]ToolResult
	execErrs   map[string]error
	authorized []ToolCall
	executed   []ToolCall
}

func (f *fakeToolbox) Definitions(_ context.Context, _ ToolEnv) ([]ToolDefinition, error) {
	return f.defs, nil
}

func (f *fakeToolbox) Authorize(_ context.Context, _ ToolEnv, call ToolCall) (Authorization, error) {
	f.authorized = append(f.authorized, call)
	if f.authErr != nil {
		return Authorization{}, f.authErr
	}
	if auth, ok := f.auth[call.Name]; ok {
		return auth, nil
	}
	return Authorization{Kind: AuthorizationAllow}, nil
}

func (f *fakeToolbox) Execute(_ context.Context, _ ToolEnv, call ToolCall, onUpdate func(StreamPart)) (ToolResult, error) {
	f.executed = append(f.executed, call)
	if err := f.execErrs[call.Name]; err != nil {
		return ToolResult{}, err
	}
	if result, ok := f.results[call.Name]; ok {
		return result, nil
	}
	return ToolResult{
		CallID: call.CallID,
		Name:   call.Name,
		Status: ToolResultOK,
		Output: mustJSON(map[string]string{"ok": "true"}),
	}, nil
}

func userInput(sequence int64, text string) events.Durable {
	return events.Durable{
		Sequence: sequence,
		Kind:     events.KindAgentInput,
		Payload: mustJSON(AgentInputPayload{
			Kind:    AgentInputKindMessage,
			Content: []ContentBlock{{Type: ContentTypeText, Text: text}},
		}),
	}
}

func assistantOutput(sequence int64, text string, calls ...ToolCall) events.Durable {
	content := []ContentBlock{{Type: ContentTypeText, Text: text}}
	for _, call := range calls {
		content = append(content, ContentBlock{
			Type:      ContentTypeToolCall,
			CallID:    call.CallID,
			Name:      call.Name,
			Arguments: call.Arguments,
		})
	}
	return events.Durable{
		Sequence: sequence,
		Kind:     events.KindModelOutput,
		Payload: mustJSON(ModelOutputPayload{
			Content:      content,
			FinishReason: FinishStop,
		}),
	}
}

func toolResultEvent(sequence int64, callID, name string, status ToolResultStatus, output string) events.Durable {
	var raw json.RawMessage
	if output != "" {
		raw = json.RawMessage(output)
	}
	return events.Durable{
		Sequence: sequence,
		Kind:     events.KindToolResult,
		Payload: mustJSON(ToolResultPayload{
			CallID:   callID,
			ToolName: name,
			Status:   status,
			Output:   raw,
		}),
	}
}

func baseAgent() AgentConfig {
	return AgentConfig{
		Instructions: "You are helpful.",
		Model:        ModelConfig{Provider: "ollama", Model: "test-model"},
	}
}

func modelCallStep() Step {
	return Step{ID: "step-1", Kind: StepModelCall}
}

func toolBatchStep(calls ...ToolCall) Step {
	return Step{ID: "step-2", Kind: StepToolBatch, Payload: mustJSON(ToolBatchPayload{Calls: calls})}
}

func TestModelCallCompletesWithText(t *testing.T) {
	model := &fakeModel{
		resp: ModelResponse{
			Content:      []ContentBlock{{Type: ContentTypeText, Text: "hi there"}},
			FinishReason: FinishStop,
			Usage:        Usage{InputTokens: 10, OutputTokens: 4},
		},
		parts: []StreamPart{{Type: StreamTextDelta, Text: "hi "}},
	}
	tools := &fakeToolbox{}
	h := New(model, tools)

	var parts []StreamPart
	out, err := h.ExecuteStep(context.Background(), StepInput{
		Agent:   baseAgent(),
		Step:    modelCallStep(),
		History: []events.Durable{userInput(1, "hello")},
	}, func(p StreamPart) { parts = append(parts, p) })
	if err != nil {
		t.Fatalf("ExecuteStep returned error: %v", err)
	}

	if model.calls != 1 {
		t.Fatalf("model calls = %d, want 1", model.calls)
	}
	if model.req.Instructions != "You are helpful." {
		t.Fatalf("instructions = %q", model.req.Instructions)
	}
	if model.req.Config.Model != "test-model" {
		t.Fatalf("model = %q", model.req.Config.Model)
	}
	if len(model.req.Messages) != 1 || model.req.Messages[0].Role != RoleUser {
		t.Fatalf("messages = %+v", model.req.Messages)
	}
	if got := model.req.Messages[0].Content[0].Text; got != "hello" {
		t.Fatalf("user message text = %q", got)
	}

	if out.Signal != SignalComplete || out.StoppedBy != StoppedByModel {
		t.Fatalf("signal/stoppedBy = %q/%q, want complete/model", out.Signal, out.StoppedBy)
	}
	if out.Next != nil {
		t.Fatalf("unexpected next step: %+v", out.Next)
	}
	if out.Usage.Total() != 14 {
		t.Fatalf("usage total = %d, want 14", out.Usage.Total())
	}
	if len(out.Events) != 1 || out.Events[0].Kind != events.KindModelOutput {
		t.Fatalf("events = %+v", out.Events)
	}
	var payload ModelOutputPayload
	if err := json.Unmarshal(out.Events[0].Payload, &payload); err != nil {
		t.Fatalf("decode event payload: %v", err)
	}
	if len(payload.Content) != 1 || payload.Content[0].Text != "hi there" {
		t.Fatalf("event content = %+v", payload.Content)
	}
	if payload.Provider != "ollama" || payload.Model != "test-model" {
		t.Fatalf("event provider/model = %q/%q", payload.Provider, payload.Model)
	}

	assertPartTypes(t, parts, StreamStepStart, StreamTextDelta, StreamStepFinish, StreamFinish)
	for _, p := range parts {
		if p.StepID != "step-1" {
			t.Fatalf("part %q missing step ID: %+v", p.Type, p)
		}
	}
}

func assertPartTypes(t *testing.T, parts []StreamPart, want ...StreamPartType) {
	t.Helper()
	if len(parts) != len(want) {
		t.Fatalf("stream parts = %v, want %v", partTypes(parts), want)
	}
	for i := range want {
		if parts[i].Type != want[i] {
			t.Fatalf("part %d = %q, want %q", i, parts[i].Type, want[i])
		}
	}
}

func partTypes(parts []StreamPart) []StreamPartType {
	out := make([]StreamPartType, len(parts))
	for i, p := range parts {
		out[i] = p.Type
	}
	return out
}

func TestModelCallPlansToolBatchAndFiltersTools(t *testing.T) {
	call := ToolCall{CallID: "call_1", Name: "shell", Arguments: json.RawMessage(`{"cmd":"ls"}`)}
	model := &fakeModel{
		resp: ModelResponse{
			Content: []ContentBlock{
				{Type: ContentTypeText, Text: "Checking."},
				{Type: ContentTypeToolCall, CallID: call.CallID, Name: call.Name, Arguments: call.Arguments},
			},
			FinishReason: FinishToolCalls,
		},
	}
	tools := &fakeToolbox{defs: []ToolDefinition{
		{Name: "shell", Description: "run commands"},
		{Name: "disabled", Description: "not enabled"},
	}}
	h := New(model, tools)

	agent := baseAgent()
	agent.Tools = []ToolBinding{
		{Name: "shell", Enabled: true},
		{Name: "disabled", Enabled: false},
	}

	var parts []StreamPart
	out, err := h.ExecuteStep(context.Background(), StepInput{Agent: agent, Step: modelCallStep()}, func(p StreamPart) {
		parts = append(parts, p)
	})
	if err != nil {
		t.Fatalf("ExecuteStep returned error: %v", err)
	}

	if len(model.req.Tools) != 1 || model.req.Tools[0].Name != "shell" {
		t.Fatalf("tools = %+v, want only shell", model.req.Tools)
	}
	if out.Signal != SignalContinue {
		t.Fatalf("signal = %q, want continue", out.Signal)
	}
	if out.StoppedBy != "" {
		t.Fatalf("stoppedBy = %q, want empty", out.StoppedBy)
	}
	if out.Next == nil || out.Next.Kind != StepToolBatch {
		t.Fatalf("next = %+v, want tool_batch", out.Next)
	}
	var planned ToolBatchPayload
	if err := json.Unmarshal(out.Next.Payload, &planned); err != nil {
		t.Fatalf("decode next payload: %v", err)
	}
	if len(planned.Calls) != 1 || planned.Calls[0].CallID != "call_1" || planned.Calls[0].Name != "shell" {
		t.Fatalf("planned calls = %+v", planned.Calls)
	}
	if len(out.Events) != 1 || out.Events[0].Kind != events.KindModelOutput {
		t.Fatalf("events = %+v", out.Events)
	}

	// step-start, text delta (from nothing? no fake parts), tool-call, step-finish
	assertPartTypes(t, parts, StreamStepStart, StreamToolCall, StreamStepFinish)
}

func TestModelCallErrors(t *testing.T) {
	tests := []struct {
		name      string
		err       error
		retryable bool
	}{
		{
			name:      "retryable",
			err:       &ModelError{Code: "rate_limited", Message: "slow down", Retryable: true},
			retryable: true,
		},
		{
			name:      "non-retryable",
			err:       &ModelError{Code: "invalid_request", Message: "bad request", Retryable: false},
			retryable: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			model := &fakeModel{err: tt.err}
			h := New(model, &fakeToolbox{})
			out, err := h.ExecuteStep(context.Background(), StepInput{Agent: baseAgent(), Step: modelCallStep()}, nil)
			if err == nil {
				t.Fatal("expected error")
			}
			if IsRetryable(err) != tt.retryable {
				t.Fatalf("IsRetryable = %v, want %v", IsRetryable(err), tt.retryable)
			}
			if len(out.Events) != 0 || out.Signal != "" {
				t.Fatalf("outcome should be empty on error: %+v", out)
			}
		})
	}
}

func TestModelCallStopPolicies(t *testing.T) {
	t.Run("max steps already reached", func(t *testing.T) {
		model := &fakeModel{}
		h := New(model, &fakeToolbox{})
		agent := baseAgent()
		agent.StopWhen.MaxSteps = 2
		out, err := h.ExecuteStep(context.Background(), StepInput{
			Agent: agent,
			Step:  modelCallStep(),
			State: RunState{StepCount: 2},
		}, nil)
		if err != nil {
			t.Fatalf("ExecuteStep error: %v", err)
		}
		if out.Signal != SignalFailed || out.StoppedBy != StoppedByStopCondition {
			t.Fatalf("signal/stoppedBy = %q/%q", out.Signal, out.StoppedBy)
		}
		if out.Failure == nil || out.Failure.Code != "step_limit_exceeded" {
			t.Fatalf("failure = %+v", out.Failure)
		}
		if model.calls != 0 {
			t.Fatalf("model was called %d times, want 0", model.calls)
		}
	})

	t.Run("next step budget", func(t *testing.T) {
		model := &fakeModel{resp: ModelResponse{
			Content: []ContentBlock{{
				Type:      ContentTypeToolCall,
				CallID:    "call_1",
				Name:      "shell",
				Arguments: json.RawMessage(`{}`),
			}},
			FinishReason: FinishToolCalls,
		}}
		h := New(model, &fakeToolbox{})
		agent := baseAgent()
		agent.StopWhen.MaxSteps = 1
		out, err := h.ExecuteStep(context.Background(), StepInput{Agent: agent, Step: modelCallStep()}, nil)
		if err != nil {
			t.Fatalf("ExecuteStep error: %v", err)
		}
		if out.Signal != SignalFailed || out.Failure == nil || out.Failure.Code != "step_limit_exceeded" {
			t.Fatalf("outcome = %+v", out)
		}
		if len(out.Events) != 1 {
			t.Fatalf("expected model_output event to be preserved, got %d", len(out.Events))
		}
	})

	t.Run("max tool calls from model", func(t *testing.T) {
		model := &fakeModel{resp: ModelResponse{
			Content: []ContentBlock{{Type: ContentTypeToolCall, CallID: "c1", Name: "shell", Arguments: json.RawMessage(`{}`)}},
		}}
		h := New(model, &fakeToolbox{})
		agent := baseAgent()
		agent.StopWhen.MaxToolCalls = 1
		out, err := h.ExecuteStep(context.Background(), StepInput{
			Agent: agent,
			Step:  modelCallStep(),
			State: RunState{ToolCallCount: 1},
		}, nil)
		if err != nil {
			t.Fatalf("ExecuteStep error: %v", err)
		}
		if out.Signal != SignalFailed || out.Failure == nil || out.Failure.Code != "tool_call_limit_exceeded" {
			t.Fatalf("outcome = %+v", out)
		}
	})

	t.Run("token budget at start", func(t *testing.T) {
		model := &fakeModel{}
		h := New(model, &fakeToolbox{})
		agent := baseAgent()
		agent.StopWhen.MaxTokens = 100
		out, err := h.ExecuteStep(context.Background(), StepInput{
			Agent: agent,
			Step:  modelCallStep(),
			State: RunState{Usage: Usage{InputTokens: 100}},
		}, nil)
		if err != nil {
			t.Fatalf("ExecuteStep error: %v", err)
		}
		if out.Signal != SignalFailed || out.Failure == nil || out.Failure.Code != "token_limit_exceeded" {
			t.Fatalf("outcome = %+v", out)
		}
		if model.calls != 0 {
			t.Fatalf("model called %d times, want 0", model.calls)
		}
	})
}

func TestToolBatchExecutesAllowedCalls(t *testing.T) {
	calls := []ToolCall{
		{CallID: "c1", Name: "shell", Arguments: json.RawMessage(`{"cmd":"ls"}`)},
		{CallID: "c2", Name: "read_file", Arguments: nil}, // normalized to {}
	}
	tools := &fakeToolbox{
		results: map[string]ToolResult{
			"shell":     {Status: ToolResultOK, Output: json.RawMessage(`{"stdout":"a.txt"}`)},
			"read_file": {Status: ToolResultOK, Output: json.RawMessage(`{"content":"hello"}`)},
		},
	}
	h := New(&fakeModel{}, tools)

	var parts []StreamPart
	out, err := h.ExecuteStep(context.Background(), StepInput{
		Agent: baseAgent(),
		Step:  toolBatchStep(calls...),
	}, func(p StreamPart) { parts = append(parts, p) })
	if err != nil {
		t.Fatalf("ExecuteStep error: %v", err)
	}

	if out.Signal != SignalContinue || out.Next == nil || out.Next.Kind != StepModelCall {
		t.Fatalf("outcome = %+v, want continue to model_call", out)
	}
	if len(out.Events) != 2 {
		t.Fatalf("events = %d, want 2", len(out.Events))
	}
	if len(tools.authorized) != 2 || len(tools.executed) != 2 {
		t.Fatalf("authorized=%d executed=%d", len(tools.authorized), len(tools.executed))
	}
	if string(tools.executed[1].Arguments) != `{}` {
		t.Fatalf("empty arguments not normalized: %s", tools.executed[1].Arguments)
	}

	var first ToolResultPayload
	if err := json.Unmarshal(out.Events[0].Payload, &first); err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	if first.CallID != "c1" || first.ToolName != "shell" || first.Status != ToolResultOK {
		t.Fatalf("first result payload = %+v", first)
	}
	if string(first.Output) != `{"stdout":"a.txt"}` {
		t.Fatalf("first output = %s", first.Output)
	}

	// step-start, tool-result, tool-result, step-finish
	assertPartTypes(t, parts, StreamStepStart, StreamToolResult, StreamToolResult, StreamStepFinish)
}

func TestToolBatchApprovalFlow(t *testing.T) {
	call := ToolCall{CallID: "c1", Name: "shell", Arguments: json.RawMessage(`{"cmd":"rm -rf /tmp/x"}`)}
	tools := &fakeToolbox{
		auth: map[string]Authorization{
			"shell": {
				Kind:   AuthorizationRequireApproval,
				Reason: "shell requires approval",
				Approval: &ApprovalRequest{
					Title:  "Run shell command?",
					Prompt: "This will delete files.",
				},
			},
		},
	}
	h := New(&fakeModel{}, tools)

	out, err := h.ExecuteStep(context.Background(), StepInput{
		Agent: baseAgent(),
		Step:  toolBatchStep(call),
	}, nil)
	if err != nil {
		t.Fatalf("ExecuteStep error: %v", err)
	}
	if out.Signal != SignalWaitApproval || out.StoppedBy != StoppedByApproval {
		t.Fatalf("signal/stoppedBy = %q/%q", out.Signal, out.StoppedBy)
	}
	if len(out.Events) != 0 {
		t.Fatalf("approval wait must not emit tool results yet: %+v", out.Events)
	}
	if len(tools.executed) != 0 {
		t.Fatalf("tool executed before approval: %+v", tools.executed)
	}
	if len(out.PendingApprovals) != 1 {
		t.Fatalf("pending approvals = %+v", out.PendingApprovals)
	}
	req := out.PendingApprovals[0]
	if req.ToolCallID != "c1" || req.ToolName != "shell" || req.Title != "Run shell command?" {
		t.Fatalf("approval request = %+v", req)
	}
	if string(req.Arguments) != `{"cmd":"rm -rf /tmp/x"}` {
		t.Fatalf("approval args = %s", req.Arguments)
	}
}

func TestToolBatchResumesWithApprovalDecisions(t *testing.T) {
	calls := []ToolCall{
		{CallID: "c1", Name: "shell", Arguments: json.RawMessage(`{"cmd":"ls"}`)},
		{CallID: "c2", Name: "read_file", Arguments: json.RawMessage(`{"path":"secret"}`)},
	}
	tools := &fakeToolbox{}
	h := New(&fakeModel{}, tools)

	out, err := h.ExecuteStep(context.Background(), StepInput{
		Agent: baseAgent(),
		Step:  toolBatchStep(calls...),
		Approvals: map[string]ApprovalDecision{
			"c1": {Outcome: ApprovalOutcomeApproved},
			"c2": {Outcome: ApprovalOutcomeRejected, Reason: "not needed"},
		},
	}, nil)
	if err != nil {
		t.Fatalf("ExecuteStep error: %v", err)
	}
	if out.Signal != SignalContinue || out.Next == nil || out.Next.Kind != StepModelCall {
		t.Fatalf("outcome = %+v, want continue to model_call", out)
	}
	if len(tools.authorized) != 0 {
		t.Fatalf("authorize should not run for already-decided calls: %+v", tools.authorized)
	}
	if len(tools.executed) != 1 || tools.executed[0].CallID != "c1" {
		t.Fatalf("executed = %+v, want only c1", tools.executed)
	}
	if len(out.Events) != 2 {
		t.Fatalf("events = %d, want 2", len(out.Events))
	}
	var first, second ToolResultPayload
	if err := json.Unmarshal(out.Events[0].Payload, &first); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(out.Events[1].Payload, &second); err != nil {
		t.Fatal(err)
	}
	if first.Status != ToolResultOK {
		t.Fatalf("first status = %q", first.Status)
	}
	if second.Status != ToolResultDenied || second.Error != "not needed" {
		t.Fatalf("second result = %+v", second)
	}
}

func TestToolBatchDenyAndExecutionError(t *testing.T) {
	t.Run("denied by policy", func(t *testing.T) {
		tools := &fakeToolbox{auth: map[string]Authorization{
			"shell": {Kind: AuthorizationDeny, Reason: "shell disabled"},
		}}
		h := New(&fakeModel{}, tools)
		out, err := h.ExecuteStep(context.Background(), StepInput{
			Agent: baseAgent(),
			Step:  toolBatchStep(ToolCall{CallID: "c1", Name: "shell", Arguments: json.RawMessage(`{}`)}),
		}, nil)
		if err != nil {
			t.Fatalf("ExecuteStep error: %v", err)
		}
		if len(tools.executed) != 0 {
			t.Fatalf("denied tool executed: %+v", tools.executed)
		}
		if len(out.Events) != 1 {
			t.Fatalf("events = %d, want 1", len(out.Events))
		}
		var payload ToolResultPayload
		if err := json.Unmarshal(out.Events[0].Payload, &payload); err != nil {
			t.Fatal(err)
		}
		if payload.Status != ToolResultDenied || payload.Error != "shell disabled" {
			t.Fatalf("payload = %+v", payload)
		}
	})

	t.Run("execution error becomes tool result", func(t *testing.T) {
		tools := &fakeToolbox{execErrs: map[string]error{"shell": errors.New("boom")}}
		h := New(&fakeModel{}, tools)
		var parts []StreamPart
		out, err := h.ExecuteStep(context.Background(), StepInput{
			Agent: baseAgent(),
			Step:  toolBatchStep(ToolCall{CallID: "c1", Name: "shell", Arguments: json.RawMessage(`{}`)}),
		}, func(p StreamPart) { parts = append(parts, p) })
		if err != nil {
			t.Fatalf("tool error must not fail the step: %v", err)
		}
		if out.Signal != SignalContinue {
			t.Fatalf("signal = %q", out.Signal)
		}
		var payload ToolResultPayload
		if err := json.Unmarshal(out.Events[0].Payload, &payload); err != nil {
			t.Fatal(err)
		}
		if payload.Status != ToolResultError || payload.Error != "boom" {
			t.Fatalf("payload = %+v", payload)
		}
		assertPartTypes(t, parts, StreamStepStart, StreamToolError, StreamStepFinish)
	})
}

func TestToolBatchStopPolicies(t *testing.T) {
	t.Run("tool call limit", func(t *testing.T) {
		tools := &fakeToolbox{}
		h := New(&fakeModel{}, tools)
		agent := baseAgent()
		agent.StopWhen.MaxToolCalls = 1
		out, err := h.ExecuteStep(context.Background(), StepInput{
			Agent: agent,
			Step: toolBatchStep(
				ToolCall{CallID: "c1", Name: "shell", Arguments: json.RawMessage(`{}`)},
				ToolCall{CallID: "c2", Name: "shell", Arguments: json.RawMessage(`{}`)},
			),
		}, nil)
		if err != nil {
			t.Fatalf("ExecuteStep error: %v", err)
		}
		if out.Signal != SignalFailed || out.Failure == nil || out.Failure.Code != "tool_call_limit_exceeded" {
			t.Fatalf("outcome = %+v", out)
		}
		if len(tools.authorized) != 0 || len(tools.executed) != 0 {
			t.Fatalf("tools should not run: auth=%d exec=%d", len(tools.authorized), len(tools.executed))
		}
	})

	t.Run("step budget exhausted after tools", func(t *testing.T) {
		tools := &fakeToolbox{}
		h := New(&fakeModel{}, tools)
		agent := baseAgent()
		agent.StopWhen.MaxSteps = 2
		out, err := h.ExecuteStep(context.Background(), StepInput{
			Agent: agent,
			Step:  toolBatchStep(ToolCall{CallID: "c1", Name: "shell", Arguments: json.RawMessage(`{}`)}),
			State: RunState{StepCount: 1},
		}, nil)
		if err != nil {
			t.Fatalf("ExecuteStep error: %v", err)
		}
		if out.Signal != SignalFailed || out.StoppedBy != StoppedByStopCondition || out.Failure == nil || out.Failure.Code != "step_limit_exceeded" {
			t.Fatalf("outcome = %+v", out)
		}
		if len(out.Events) != 1 {
			t.Fatalf("events = %d, want preserved tool_result", len(out.Events))
		}
	})
}

func TestContextUsesCheckpointAndFiltersTools(t *testing.T) {
	model := &fakeModel{resp: ModelResponse{
		Content:      []ContentBlock{{Type: ContentTypeText, Text: "done"}},
		FinishReason: FinishStop,
	}}
	tools := &fakeToolbox{defs: []ToolDefinition{{Name: "a"}, {Name: "b"}}}
	h := New(model, tools)

	agent := baseAgent()
	agent.Tools = []ToolBinding{{Name: "a", Enabled: true}, {Name: "b", Enabled: false}}
	input := StepInput{
		Agent: agent,
		Step:  modelCallStep(),
		Checkpoint: &Checkpoint{
			UpToSequence: 1,
			Messages: []Message{{
				Role:    RoleUser,
				Content: []ContentBlock{{Type: ContentTypeText, Text: "checkpoint"}},
			}},
		},
		History: []events.Durable{
			userInput(1, "old"),
			assistantOutput(2, "assistant reply"),
			toolResultEvent(3, "c1", "a", ToolResultOK, `{"ok":true}`),
		},
	}

	if _, err := h.ExecuteStep(context.Background(), input, nil); err != nil {
		t.Fatalf("ExecuteStep error: %v", err)
	}

	if len(model.req.Tools) != 1 || model.req.Tools[0].Name != "a" {
		t.Fatalf("tools = %+v, want only a", model.req.Tools)
	}
	if len(model.req.Messages) != 3 {
		t.Fatalf("messages = %d, want 3: %+v", len(model.req.Messages), model.req.Messages)
	}
	if model.req.Messages[0].Role != RoleUser || model.req.Messages[0].Content[0].Text != "checkpoint" {
		t.Fatalf("msg[0] = %+v", model.req.Messages[0])
	}
	if model.req.Messages[1].Role != RoleAssistant || model.req.Messages[1].Content[0].Text != "assistant reply" {
		t.Fatalf("msg[1] = %+v", model.req.Messages[1])
	}
	if model.req.Messages[2].Role != RoleTool || model.req.Messages[2].Content[0].Type != ContentTypeToolResult {
		t.Fatalf("msg[2] = %+v", model.req.Messages[2])
	}
	if model.req.Messages[2].Content[0].CallID != "c1" {
		t.Fatalf("tool result call id = %q", model.req.Messages[2].Content[0].CallID)
	}
}

func TestInvalidInputs(t *testing.T) {
	h := New(&fakeModel{}, &fakeToolbox{})
	ctx := context.Background()

	if _, err := h.ExecuteStep(ctx, StepInput{Agent: baseAgent(), Step: Step{Kind: StepModelCall}}, nil); err == nil || !strings.Contains(err.Error(), "step id") {
		t.Fatalf("missing step id error = %v", err)
	}
	if _, err := h.ExecuteStep(ctx, StepInput{Agent: baseAgent(), Step: Step{ID: "s", Kind: "bogus"}}, nil); err == nil {
		t.Fatal("unsupported step kind accepted")
	}
	if _, err := h.ExecuteStep(ctx, StepInput{Agent: baseAgent(), Step: Step{ID: "s", Kind: StepToolBatch}}, nil); err == nil {
		t.Fatal("missing tool_batch payload accepted")
	}
	if _, err := h.ExecuteStep(ctx, StepInput{Agent: baseAgent(), Step: toolBatchStep()}, nil); err == nil {
		t.Fatal("empty tool_batch accepted")
	}
	if _, err := h.ExecuteStep(ctx, StepInput{
		Agent: baseAgent(),
		Step: toolBatchStep(
			ToolCall{CallID: "dup", Name: "shell", Arguments: json.RawMessage(`{}`)},
			ToolCall{CallID: "dup", Name: "shell", Arguments: json.RawMessage(`{}`)},
		),
	}, nil); err == nil {
		t.Fatal("duplicate tool call id accepted")
	}
}
