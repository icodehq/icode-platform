// SPDX-License-Identifier: AGPL-3.0-or-later

package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/icodehq/icode-platform/internal/events"
	"github.com/icodehq/icode-platform/internal/harness"
)

// CreateSession creates a session bound to an existing agent.
func (s *Store) CreateSession(ctx context.Context, agentID, title string) (Session, error) {
	if agentID == "" {
		return Session{}, errors.New("agent ID is required")
	}
	id, err := newID()
	if err != nil {
		return Session{}, err
	}
	var (
		nextSeq   int64
		createdAt time.Time
		updatedAt time.Time
	)
	if err := s.pool.QueryRow(ctx,
		`INSERT INTO sessions (id, agent_id, title) VALUES ($1::uuid, $2::uuid, $3)
		 RETURNING next_sequence, created_at, updated_at`,
		id, agentID, title,
	).Scan(&nextSeq, &createdAt, &updatedAt); err != nil {
		return Session{}, fmt.Errorf("insert session: %w", err)
	}
	return Session{
		ID:           id,
		AgentID:      agentID,
		Title:        title,
		Status:       "active",
		NextSequence: nextSeq,
		CreatedAt:    createdAt,
		UpdatedAt:    updatedAt,
	}, nil
}

// GetSession loads a session by ID.
func (s *Store) GetSession(ctx context.Context, id string) (Session, error) {
	if id == "" {
		return Session{}, errors.New("session ID is required")
	}
	var session Session
	err := s.pool.QueryRow(ctx,
		`SELECT agent_id::text, title, status, next_sequence, created_at, updated_at
		 FROM sessions WHERE id = $1::uuid`, id,
	).Scan(&session.AgentID, &session.Title, &session.Status, &session.NextSequence,
		&session.CreatedAt, &session.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Session{}, ErrNotFound
	}
	if err != nil {
		return Session{}, fmt.Errorf("select session: %w", err)
	}
	session.ID = id
	return session, nil
}

// AppendEvent appends one durable event under the session row lock. If
// idempotencyKey is non-empty and already exists for the session, the existing
// event is returned without allocating a new sequence.
func (s *Store) AppendEvent(
	ctx context.Context,
	sessionID, runID, stepID string,
	draft events.Draft,
	idempotencyKey string,
) (events.Durable, error) {
	if sessionID == "" {
		return events.Durable{}, errors.New("session ID is required")
	}
	if err := draft.Validate(); err != nil {
		return events.Durable{}, err
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return events.Durable{}, fmt.Errorf("begin append event: %w", err)
	}
	defer tx.Rollback(ctx)

	var nextSeq int64
	if err := tx.QueryRow(ctx,
		`SELECT next_sequence FROM sessions WHERE id = $1::uuid FOR UPDATE`, sessionID,
	).Scan(&nextSeq); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return events.Durable{}, ErrNotFound
		}
		return events.Durable{}, fmt.Errorf("lock session: %w", err)
	}

	if idempotencyKey != "" {
		existing, err := queryEventByIdempotency(ctx, tx, sessionID, idempotencyKey)
		if err == nil {
			if err := tx.Commit(ctx); err != nil {
				return events.Durable{}, fmt.Errorf("commit idempotent append: %w", err)
			}
			return existing, nil
		}
		if !errors.Is(err, ErrNotFound) {
			return events.Durable{}, err
		}
	}

	ev, err := appendEventLocked(ctx, tx, sessionID, runID, stepID, draft, idempotencyKey)
	if err != nil {
		return events.Durable{}, err
	}
	if err := notifyStream(ctx, tx, sessionID); err != nil {
		return events.Durable{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return events.Durable{}, fmt.Errorf("commit append event: %w", err)
	}
	return ev, nil
}

// SubmitInput appends an agent_input event and ensures there is a runnable
// model_call step for it. Idempotency keys deduplicate retries.
func (s *Store) SubmitInput(
	ctx context.Context,
	sessionID string,
	input harness.AgentInputPayload,
	idempotencyKey string,
) (InputResult, error) {
	if sessionID == "" {
		return InputResult{}, errors.New("session ID is required")
	}
	if input.Kind == "" {
		input.Kind = harness.AgentInputKindMessage
	}
	if input.Kind != harness.AgentInputKindMessage {
		return InputResult{}, fmt.Errorf("unsupported input kind %q", input.Kind)
	}
	if len(input.Content) == 0 {
		return InputResult{}, errors.New("input content is required")
	}
	payload, err := json.Marshal(input)
	if err != nil {
		return InputResult{}, fmt.Errorf("marshal input: %w", err)
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return InputResult{}, fmt.Errorf("begin submit input: %w", err)
	}
	defer tx.Rollback(ctx)

	var (
		agentID       string
		sessionStatus string
		nextSeq       int64
	)
	if err := tx.QueryRow(ctx,
		`SELECT agent_id::text, status, next_sequence FROM sessions WHERE id = $1::uuid FOR UPDATE`, sessionID,
	).Scan(&agentID, &sessionStatus, &nextSeq); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return InputResult{}, ErrNotFound
		}
		return InputResult{}, fmt.Errorf("lock session: %w", err)
	}
	if sessionStatus != "active" {
		return InputResult{}, ErrInvalidState
	}

	if idempotencyKey != "" {
		existing, err := queryEventByIdempotency(ctx, tx, sessionID, idempotencyKey)
		if err == nil {
			result := InputResult{Event: existing, RunID: existing.RunID, Deduplicated: true}
			if existing.RunID != "" {
				_ = tx.QueryRow(ctx,
					`SELECT id::text FROM steps
					 WHERE run_id = $1::uuid AND status IN ('pending', 'running')
					 ORDER BY ordinal DESC LIMIT 1`, existing.RunID,
				).Scan(&result.StepID)
			}
			if err := tx.Commit(ctx); err != nil {
				return InputResult{}, fmt.Errorf("commit idempotent input: %w", err)
			}
			return result, nil
		}
		if !errors.Is(err, ErrNotFound) {
			return InputResult{}, err
		}
	}

	var (
		runID     string
		runStatus string
		runErr    error
	)
	runErr = tx.QueryRow(ctx,
		`SELECT id::text, status FROM runs
		 WHERE session_id = $1::uuid
		   AND status IN ('queued', 'running', 'waiting_input', 'waiting_approval', 'waiting_tool')
		 ORDER BY created_at DESC LIMIT 1
		 FOR UPDATE`, sessionID,
	).Scan(&runID, &runStatus)

	var stepID string
	switch {
	case errors.Is(runErr, pgx.ErrNoRows):
		runID, err = newID()
		if err != nil {
			return InputResult{}, err
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO runs (id, session_id, agent_id, status) VALUES ($1::uuid, $2::uuid, $3::uuid, 'queued')`,
			runID, sessionID, agentID,
		); err != nil {
			return InputResult{}, fmt.Errorf("insert run: %w", err)
		}
		stepID, err = insertStep(ctx, tx, runID, sessionID, 1, harness.StepModelCall, json.RawMessage(`{}`))
		if err != nil {
			return InputResult{}, err
		}

	case runErr != nil:
		return InputResult{}, fmt.Errorf("find active run: %w", runErr)

	case runStatus == "waiting_input":
		if _, err := tx.Exec(ctx,
			`UPDATE runs SET status = 'queued', updated_at = now() WHERE id = $1::uuid`, runID,
		); err != nil {
			return InputResult{}, fmt.Errorf("resume waiting run: %w", err)
		}
		var ordinal int64
		if err := tx.QueryRow(ctx,
			`SELECT COALESCE(MAX(ordinal), 0) + 1 FROM steps WHERE run_id = $1::uuid`, runID,
		).Scan(&ordinal); err != nil {
			return InputResult{}, fmt.Errorf("next step ordinal: %w", err)
		}
		stepID, err = insertStep(ctx, tx, runID, sessionID, ordinal, harness.StepModelCall, json.RawMessage(`{}`))
		if err != nil {
			return InputResult{}, err
		}

	case runStatus == "queued":
		// The pending step will pick up the new input when claimed.
		err := tx.QueryRow(ctx,
			`SELECT id::text FROM steps
			 WHERE run_id = $1::uuid AND status = 'pending'
			 ORDER BY ordinal DESC LIMIT 1`, runID,
		).Scan(&stepID)
		if errors.Is(err, pgx.ErrNoRows) {
			var ordinal int64
			if qErr := tx.QueryRow(ctx,
				`SELECT COALESCE(MAX(ordinal), 0) + 1 FROM steps WHERE run_id = $1::uuid`, runID,
			).Scan(&ordinal); qErr != nil {
				return InputResult{}, fmt.Errorf("next step ordinal: %w", qErr)
			}
			stepID, err = insertStep(ctx, tx, runID, sessionID, ordinal, harness.StepModelCall, json.RawMessage(`{}`))
			if err != nil {
				return InputResult{}, err
			}
		} else if err != nil {
			return InputResult{}, fmt.Errorf("find pending step: %w", err)
		}

	default:
		return InputResult{}, ErrRunBusy
	}

	ev, err := appendEventLocked(ctx, tx, sessionID, runID, "",
		events.Draft{Kind: events.KindAgentInput, Payload: payload}, idempotencyKey)
	if err != nil {
		return InputResult{}, err
	}
	if err := notifyStream(ctx, tx, sessionID); err != nil {
		return InputResult{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return InputResult{}, fmt.Errorf("commit submit input: %w", err)
	}
	return InputResult{Event: ev, RunID: runID, StepID: stepID}, nil
}

func insertStep(
	ctx context.Context,
	tx pgx.Tx,
	runID, sessionID string,
	ordinal int64,
	kind harness.StepKind,
	payload json.RawMessage,
) (string, error) {
	id, err := newID()
	if err != nil {
		return "", err
	}
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO steps (id, run_id, session_id, ordinal, kind, payload)
		 VALUES ($1::uuid, $2::uuid, $3::uuid, $4, $5, $6::jsonb)`,
		id, runID, sessionID, ordinal, string(kind), string(payload),
	); err != nil {
		return "", fmt.Errorf("insert step: %w", err)
	}
	return id, nil
}

// appendEventLocked allocates a sequence and inserts an event. The caller must
// already hold the session row lock in tx.
func appendEventLocked(
	ctx context.Context,
	tx pgx.Tx,
	sessionID, runID, stepID string,
	draft events.Draft,
	idempotencyKey string,
) (events.Durable, error) {
	var sequence int64
	if err := tx.QueryRow(ctx,
		`UPDATE sessions
		 SET next_sequence = next_sequence + 1, updated_at = now()
		 WHERE id = $1::uuid
		 RETURNING next_sequence - 1`, sessionID,
	).Scan(&sequence); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return events.Durable{}, ErrNotFound
		}
		return events.Durable{}, fmt.Errorf("allocate sequence: %w", err)
	}
	id, err := newID()
	if err != nil {
		return events.Durable{}, err
	}
	var createdAt time.Time
	if err := tx.QueryRow(ctx,
		`INSERT INTO events (id, session_id, sequence, run_id, step_id, kind, payload, idempotency_key)
		 VALUES ($1::uuid, $2::uuid, $3, NULLIF($4::text, '')::uuid, NULLIF($5::text, '')::uuid,
		         $6, $7::jsonb, NULLIF($8::text, ''))
		 RETURNING created_at`,
		id, sessionID, sequence, runID, stepID, string(draft.Kind), string(draft.Payload), idempotencyKey,
	).Scan(&createdAt); err != nil {
		return events.Durable{}, fmt.Errorf("insert event: %w", err)
	}
	return events.Durable{
		ID:        id,
		SessionID: sessionID,
		Sequence:  sequence,
		RunID:     runID,
		StepID:    stepID,
		Kind:      draft.Kind,
		Payload:   draft.Payload,
		CreatedAt: createdAt,
	}, nil
}

func queryEventByIdempotency(
	ctx context.Context,
	tx pgx.Tx,
	sessionID, key string,
) (events.Durable, error) {
	var (
		ev      events.Durable
		kind    string
		payload []byte
	)
	err := tx.QueryRow(ctx,
		`SELECT id::text, session_id::text, sequence,
		        COALESCE(run_id::text, ''), COALESCE(step_id::text, ''),
		        kind, payload, created_at
		 FROM events
		 WHERE session_id = $1::uuid AND idempotency_key = $2`,
		sessionID, key,
	).Scan(&ev.ID, &ev.SessionID, &ev.Sequence, &ev.RunID, &ev.StepID, &kind, &payload, &ev.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return events.Durable{}, ErrNotFound
	}
	if err != nil {
		return events.Durable{}, fmt.Errorf("select event by idempotency key: %w", err)
	}
	ev.Kind = events.Kind(kind)
	ev.Payload = json.RawMessage(payload)
	return ev, nil
}
