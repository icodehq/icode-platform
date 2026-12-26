// SPDX-License-Identifier: AGPL-3.0-or-later

package worker

import (
	"context"

	"github.com/icodehq/icode-platform/internal/harness"
)

// StreamFrame is an ephemeral stream part enriched with durable identifiers.
// Implementations must be best-effort and must not block step execution.
type StreamFrame struct {
	SessionID string             `json:"session_id"`
	RunID     string             `json:"run_id"`
	StepID    string             `json:"step_id"`
	Part      harness.StreamPart `json:"part"`
}

// StreamPublisher receives ephemeral stream parts from executing steps.
type StreamPublisher interface {
	Publish(ctx context.Context, frame StreamFrame)
}

// PublisherFunc adapts a function to StreamPublisher.
type PublisherFunc func(ctx context.Context, frame StreamFrame)

// Publish implements StreamPublisher.
func (f PublisherFunc) Publish(ctx context.Context, frame StreamFrame) {
	if f != nil {
		f(ctx, frame)
	}
}
