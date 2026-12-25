// SPDX-License-Identifier: AGPL-3.0-or-later

package events

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestKindClasses(t *testing.T) {
	durable := []Kind{
		KindAgentInput,
		KindModelOutput,
		KindToolResult,
		KindContextCheckpoint,
		KindApprovalDecision,
		KindRunFailed,
	}
	for _, kind := range durable {
		c, ok := ClassOf(kind)
		if !ok || c != ClassDurable || !IsDurable(kind) || IsEphemeral(kind) {
			t.Errorf("ClassOf(%q) = %q, %v; want durable", kind, c, ok)
		}
	}

	ephemeral := []Kind{KindModelOutputDelta, KindToolCallUpdate, KindError}
	for _, kind := range ephemeral {
		c, ok := ClassOf(kind)
		if !ok || c != ClassEphemeral || !IsEphemeral(kind) || IsDurable(kind) {
			t.Errorf("ClassOf(%q) = %q, %v; want ephemeral", kind, c, ok)
		}
	}

	if _, ok := ClassOf("unknown"); ok {
		t.Error("ClassOf accepted unknown kind")
	}
	if IsDurable("unknown") || IsEphemeral("unknown") {
		t.Error("unknown kind reported as durable or ephemeral")
	}
}

func validDurable() Durable {
	return Durable{
		ID:        "evt-1",
		SessionID: "ses-1",
		Sequence:  1,
		RunID:     "run-1",
		StepID:    "step-1",
		Kind:      KindAgentInput,
		Payload:   json.RawMessage(`{"content":[]}`),
		CreatedAt: time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC),
	}
}

func TestDurableValidateValid(t *testing.T) {
	if err := validDurable().Validate(); err != nil {
		t.Fatalf("valid durable event rejected: %v", err)
	}
}

func TestDurableValidateInvalid(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*Durable)
		substr string
	}{
		{"missing id", func(e *Durable) { e.ID = " " }, "id is required"},
		{"missing session", func(e *Durable) { e.SessionID = "" }, "session_id"},
		{"bad sequence", func(e *Durable) { e.Sequence = 0 }, "sequence"},
		{"ephemeral kind", func(e *Durable) { e.Kind = KindModelOutputDelta }, "not durable"},
		{"unknown kind", func(e *Durable) { e.Kind = "bogus" }, "not durable"},
		{"invalid json", func(e *Durable) { e.Payload = json.RawMessage(`{`) }, "valid JSON"},
		{"null payload", func(e *Durable) { e.Payload = json.RawMessage(`null`) }, "JSON object"},
		{"array payload", func(e *Durable) { e.Payload = json.RawMessage(`[]`) }, "JSON object"},
		{"missing created_at", func(e *Durable) { e.CreatedAt = time.Time{} }, "created_at"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := validDurable()
			tt.mutate(&e)
			err := e.Validate()
			if err == nil || !strings.Contains(err.Error(), tt.substr) {
				t.Fatalf("error = %v, want substring %q", err, tt.substr)
			}
		})
	}
}

func TestDraftValidate(t *testing.T) {
	valid := Draft{Kind: KindModelOutput, Payload: json.RawMessage(`{"content":[]}`)}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid draft rejected: %v", err)
	}
	if err := (Draft{Kind: KindModelOutputDelta, Payload: json.RawMessage(`{}`)}).Validate(); err == nil {
		t.Fatal("ephemeral draft accepted")
	}
	if err := (Draft{Kind: KindModelOutput, Payload: json.RawMessage(`[]`)}).Validate(); err == nil {
		t.Fatal("non-object draft payload accepted")
	}
}
