// SPDX-License-Identifier: AGPL-3.0-or-later

// Package events defines the durable and ephemeral event contract shared by
// the harness, storage, API, and streaming layers.
package events

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Class separates durable, replayable events from live-only ephemeral events.
type Class string

const (
	ClassDurable   Class = "durable"
	ClassEphemeral Class = "ephemeral"
)

// Kind identifies an event type within its class.
type Kind string

const (
	// Durable events are persisted in the event log and replayable in order.
	KindAgentInput        Kind = "agent_input"
	KindModelOutput       Kind = "model_output"
	KindToolResult        Kind = "tool_result"
	KindContextCheckpoint Kind = "context_checkpoint"
	KindApprovalDecision  Kind = "approval_decision"
	KindRunFailed         Kind = "run_failed"

	// Ephemeral events are live-only and are never persisted as durable truth.
	KindModelOutputDelta Kind = "model_output_delta"
	KindToolCallUpdate   Kind = "tool_call_update"
	KindError            Kind = "error"
)

var kindClass = map[Kind]Class{
	KindAgentInput:        ClassDurable,
	KindModelOutput:       ClassDurable,
	KindToolResult:        ClassDurable,
	KindContextCheckpoint: ClassDurable,
	KindApprovalDecision:  ClassDurable,
	KindRunFailed:         ClassDurable,

	KindModelOutputDelta: ClassEphemeral,
	KindToolCallUpdate:   ClassEphemeral,
	KindError:            ClassEphemeral,
}

// ClassOf reports the delivery class of k.
func ClassOf(k Kind) (Class, bool) {
	c, ok := kindClass[k]
	return c, ok
}

// IsDurable reports whether k is a durable event kind.
func IsDurable(k Kind) bool {
	c, ok := kindClass[k]
	return ok && c == ClassDurable
}

// IsEphemeral reports whether k is an ephemeral event kind.
func IsEphemeral(k Kind) bool {
	c, ok := kindClass[k]
	return ok && c == ClassEphemeral
}

// Durable is a persisted, replayable event envelope.
type Durable struct {
	ID        string          `json:"id"`
	SessionID string          `json:"session_id"`
	Sequence  int64           `json:"sequence"`
	RunID     string          `json:"run_id,omitempty"`
	StepID    string          `json:"step_id,omitempty"`
	Kind      Kind            `json:"kind"`
	Payload   json.RawMessage `json:"payload"`
	CreatedAt time.Time       `json:"created_at"`
}

// Validate checks envelope invariants for a durable event.
func (e Durable) Validate() error {
	if strings.TrimSpace(e.ID) == "" {
		return errors.New("id is required")
	}
	if strings.TrimSpace(e.SessionID) == "" {
		return errors.New("session_id is required")
	}
	if e.Sequence < 1 {
		return errors.New("sequence must be >= 1")
	}
	if !IsDurable(e.Kind) {
		return fmt.Errorf("kind %q is not durable", e.Kind)
	}
	if err := validatePayload(e.Payload); err != nil {
		return err
	}
	if e.CreatedAt.IsZero() {
		return errors.New("created_at is required")
	}
	return nil
}

// Draft is an event produced by the harness before the store assigns its ID,
// sequence, run/step references, and commit timestamp.
type Draft struct {
	Kind    Kind            `json:"kind"`
	Payload json.RawMessage `json:"payload"`
}

// Validate checks invariants for a draft event.
func (d Draft) Validate() error {
	if !IsDurable(d.Kind) {
		return fmt.Errorf("kind %q is not durable", d.Kind)
	}
	return validatePayload(d.Payload)
}

func validatePayload(raw json.RawMessage) error {
	if len(raw) == 0 || !json.Valid(raw) {
		return errors.New("payload must be valid JSON")
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return errors.New("payload must be a JSON object")
	}
	return nil
}
