// SPDX-License-Identifier: AGPL-3.0-or-later

package harness

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/icodehq/icode-platform/internal/events"
)

// buildMessages projects durable history (after the latest checkpoint) into
// canonical provider-neutral messages. Instructions are passed separately.
func buildMessages(in StepInput) ([]Message, error) {
	var msgs []Message
	after := int64(0)

	if in.Checkpoint != nil {
		if in.Checkpoint.UpToSequence > 0 {
			after = in.Checkpoint.UpToSequence
		}
		if len(in.Checkpoint.Messages) > 0 {
			msgs = append(msgs, cloneMessages(in.Checkpoint.Messages)...)
		}
		if strings.TrimSpace(in.Checkpoint.Summary) != "" {
			msgs = append(msgs, Message{
				Role:    RoleSystem,
				Content: []ContentBlock{{Type: ContentTypeText, Text: in.Checkpoint.Summary}},
			})
		}
	}

	for _, ev := range in.History {
		if ev.Sequence <= after {
			continue
		}
		switch ev.Kind {
		case events.KindAgentInput:
			var payload AgentInputPayload
			if err := json.Unmarshal(ev.Payload, &payload); err != nil {
				return nil, fmt.Errorf("decode agent_input payload: %w", err)
			}
			if payload.Kind == AgentInputKindCancel || len(payload.Content) == 0 {
				continue
			}
			msgs = append(msgs, Message{Role: RoleUser, Content: payload.Content})

		case events.KindModelOutput:
			var payload ModelOutputPayload
			if err := json.Unmarshal(ev.Payload, &payload); err != nil {
				return nil, fmt.Errorf("decode model_output payload: %w", err)
			}
			if len(payload.Content) == 0 {
				continue
			}
			msgs = append(msgs, Message{Role: RoleAssistant, Content: payload.Content})

		case events.KindToolResult:
			var payload ToolResultPayload
			if err := json.Unmarshal(ev.Payload, &payload); err != nil {
				return nil, fmt.Errorf("decode tool_result payload: %w", err)
			}
			msgs = append(msgs, Message{
				Role: RoleTool,
				Content: []ContentBlock{{
					Type:   ContentTypeToolResult,
					CallID: payload.CallID,
					Name:   payload.ToolName,
					Status: string(payload.Status),
					Output: payload.Output,
					Error:  payload.Error,
				}},
			})

		default:
			// context_checkpoint is supplied via StepInput.Checkpoint;
			// approval_decision and run_failed are control events.
			continue
		}
	}
	return msgs, nil
}

func cloneMessages(in []Message) []Message {
	out := make([]Message, len(in))
	for i, m := range in {
		out[i] = Message{Role: m.Role, Content: append([]ContentBlock(nil), m.Content...)}
	}
	return out
}

// enabledToolDefinitions filters the available tools to those enabled by the
// agent config, preserving definition order.
func enabledToolDefinitions(agent AgentConfig, defs []ToolDefinition) []ToolDefinition {
	allowed := make(map[string]bool, len(agent.Tools))
	for _, b := range agent.Tools {
		if b.Enabled {
			allowed[b.Name] = true
		}
	}
	if len(allowed) == 0 {
		return nil
	}
	out := make([]ToolDefinition, 0, len(defs))
	for _, def := range defs {
		if allowed[def.Name] {
			out = append(out, def)
		}
	}
	return out
}

func toolCallsFromContent(content []ContentBlock) ([]ToolCall, error) {
	seen := make(map[string]bool)
	var calls []ToolCall
	for _, block := range content {
		if block.Type != ContentTypeToolCall {
			continue
		}
		if strings.TrimSpace(block.CallID) == "" || strings.TrimSpace(block.Name) == "" {
			return nil, fmt.Errorf("tool_call block requires call_id and name")
		}
		if seen[block.CallID] {
			return nil, fmt.Errorf("duplicate tool call id %q", block.CallID)
		}
		seen[block.CallID] = true
		args := block.Arguments
		if len(args) == 0 {
			args = json.RawMessage(`{}`)
		}
		if !json.Valid(args) {
			return nil, fmt.Errorf("tool call %q has invalid arguments JSON", block.CallID)
		}
		calls = append(calls, ToolCall{CallID: block.CallID, Name: block.Name, Arguments: args})
	}
	return calls, nil
}

func normalizeToolCalls(calls []ToolCall) ([]ToolCall, error) {
	if len(calls) == 0 {
		return nil, fmt.Errorf("tool_batch requires at least one call")
	}
	seen := make(map[string]bool, len(calls))
	out := make([]ToolCall, 0, len(calls))
	for _, call := range calls {
		if strings.TrimSpace(call.CallID) == "" || strings.TrimSpace(call.Name) == "" {
			return nil, fmt.Errorf("tool call requires call_id and name")
		}
		if seen[call.CallID] {
			return nil, fmt.Errorf("duplicate tool call id %q", call.CallID)
		}
		seen[call.CallID] = true
		args := call.Arguments
		if len(args) == 0 {
			args = json.RawMessage(`{}`)
		}
		if !json.Valid(args) {
			return nil, fmt.Errorf("tool call %q has invalid arguments JSON", call.CallID)
		}
		call.Arguments = args
		out = append(out, call)
	}
	return out, nil
}
