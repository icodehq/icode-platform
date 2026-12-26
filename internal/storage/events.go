// SPDX-License-Identifier: AGPL-3.0-or-later

package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/icodehq/icode-platform/internal/events"
)

const (
	// DefaultEventLimit is the default page size for ListEvents.
	DefaultEventLimit = 200
	// MaxEventLimit is the maximum page size for ListEvents.
	MaxEventLimit = 1000

	streamNotifyChannel = "icode_stream"
)

// ListEvents returns durable events for a session with sequence greater than
// afterSequence, ordered by sequence. A non-positive limit selects
// DefaultEventLimit; values above MaxEventLimit are clamped.
func (s *Store) ListEvents(
	ctx context.Context,
	sessionID string,
	afterSequence int64,
	limit int,
) ([]events.Durable, error) {
	if sessionID == "" {
		return nil, errors.New("session ID is required")
	}
	if afterSequence < 0 {
		return nil, errors.New("after sequence must not be negative")
	}
	if limit <= 0 {
		limit = DefaultEventLimit
	}
	if limit > MaxEventLimit {
		limit = MaxEventLimit
	}

	rows, err := s.pool.Query(ctx,
		`SELECT id::text, session_id::text, sequence,
		        COALESCE(run_id::text, ''), COALESCE(step_id::text, ''),
		        kind, payload, created_at
		 FROM events
		 WHERE session_id = $1::uuid AND sequence > $2
		 ORDER BY sequence ASC
		 LIMIT $3`,
		sessionID, afterSequence, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("query events: %w", err)
	}
	defer rows.Close()

	var out []events.Durable
	for rows.Next() {
		var (
			ev      events.Durable
			kind    string
			payload []byte
		)
		if err := rows.Scan(
			&ev.ID, &ev.SessionID, &ev.Sequence, &ev.RunID, &ev.StepID,
			&kind, &payload, &ev.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan event: %w", err)
		}
		ev.Kind = events.Kind(kind)
		ev.Payload = json.RawMessage(payload)
		out = append(out, ev)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate events: %w", err)
	}
	return out, nil
}

// notifyStream emits a best-effort wakeup hint inside the caller's
// transaction. It carries only the session ID; durable events remain the
// source of truth and are reloaded by the API.
func notifyStream(ctx context.Context, tx pgx.Tx, sessionID string) error {
	if sessionID == "" {
		return errors.New("session ID is required")
	}
	if _, err := tx.Exec(ctx, `SELECT pg_notify($1, $2)`, streamNotifyChannel, sessionID); err != nil {
		return fmt.Errorf("notify stream: %w", err)
	}
	return nil
}
