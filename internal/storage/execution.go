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

// ClaimStep leases one runnable step for workerID. A runnable step is either
// pending and due, or running with an expired lease (a crashed or stalled
// worker). Expired leases are taken over by bumping the fence and attempt, so
// any stale worker's heartbeat and commit are rejected. It returns ok=false if
// no runnable step is available.
func (s *Store) ClaimStep(
	ctx context.Context,
	workerID string,
	leaseTTL time.Duration,
) (ClaimedStep, bool, error) {
	if workerID == "" {
		return ClaimedStep{}, false, errors.New("worker ID is required")
	}
	ttlMS, err := leaseMillis(leaseTTL)
	if err != nil {
		return ClaimedStep{}, false, err
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return ClaimedStep{}, false, fmt.Errorf("begin claim step: %w", err)
	}
	defer tx.Rollback(ctx)

	var (
		claim   ClaimedStep
		kind    string
		payload []byte
	)
	err = tx.QueryRow(ctx,
		`SELECT st.id::text, st.run_id::text, st.session_id::text, st.kind, st.payload,
		        st.fence, st.attempt, st.max_attempts
		 FROM steps st
		 JOIN runs r ON r.id = st.run_id
		 WHERE st.attempt < st.max_attempts
		   AND r.status IN ('queued', 'running')
		   AND (
		       (st.status = 'pending' AND st.available_at <= now())
		       OR (st.status = 'running' AND st.lease_expires_at IS NOT NULL AND st.lease_expires_at < now())
		   )
		 ORDER BY COALESCE(st.lease_expires_at, st.available_at), st.created_at
		 FOR UPDATE OF st SKIP LOCKED
		 LIMIT 1`,
	).Scan(&claim.StepID, &claim.RunID, &claim.SessionID, &kind, &payload,
		&claim.Fence, &claim.Attempt, &claim.MaxAttempts)
	if errors.Is(err, pgx.ErrNoRows) {
		if err := tx.Rollback(ctx); err != nil {
			return ClaimedStep{}, false, fmt.Errorf("rollback empty claim: %w", err)
		}
		return ClaimedStep{}, false, nil
	}
	if err != nil {
		return ClaimedStep{}, false, fmt.Errorf("select claimable step: %w", err)
	}

	if err := tx.QueryRow(ctx,
		`UPDATE steps
		 SET status = 'running',
		     lease_owner = $2,
		     lease_expires_at = now() + ($3::bigint * interval '1 millisecond'),
		     fence = fence + 1,
		     attempt = attempt + 1,
		     started_at = COALESCE(started_at, now()),
		     updated_at = now()
		 WHERE id = $1::uuid
		 RETURNING fence, attempt, lease_expires_at`,
		claim.StepID, workerID, ttlMS,
	).Scan(&claim.Fence, &claim.Attempt, &claim.LeaseExpiresAt); err != nil {
		return ClaimedStep{}, false, fmt.Errorf("lease step: %w", err)
	}

	if _, err := tx.Exec(ctx,
		`UPDATE runs
		 SET status = 'running',
		     started_at = COALESCE(started_at, now()),
		     updated_at = now()
		 WHERE id = $1::uuid AND status IN ('queued', 'running')`,
		claim.RunID,
	); err != nil {
		return ClaimedStep{}, false, fmt.Errorf("mark run running: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return ClaimedStep{}, false, fmt.Errorf("commit claim step: %w", err)
	}
	claim.Kind = harness.StepKind(kind)
	claim.Payload = payload
	claim.WorkerID = workerID
	return claim, true, nil
}

// HeartbeatStep extends the step lease while the worker is executing.
func (s *Store) HeartbeatStep(ctx context.Context, claim ClaimedStep, leaseTTL time.Duration) (bool, error) {
	ttlMS, err := leaseMillis(leaseTTL)
	if err != nil {
		return false, err
	}
	tag, err := s.pool.Exec(ctx,
		`UPDATE steps
		 SET lease_expires_at = now() + ($4::bigint * interval '1 millisecond'),
		     updated_at = now()
		 WHERE id = $1::uuid AND lease_owner = $2 AND fence = $3 AND status = 'running'`,
		claim.StepID, claim.WorkerID, claim.Fence, ttlMS,
	)
	if err != nil {
		return false, fmt.Errorf("heartbeat step: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}

// ReleaseStep returns a still-owned running step to pending with a bumped
// fence, allowing another worker to retry it after graceful shutdown.
func (s *Store) ReleaseStep(ctx context.Context, claim ClaimedStep) (bool, error) {
	return s.ReleaseStepAfter(ctx, claim, 0)
}

// ReleaseStepAfter returns a still-owned running step to pending after delay.
// The delay is written to steps.available_at so retry backoff is enforced by
// ClaimStep without sleeping in the worker.
func (s *Store) ReleaseStepAfter(ctx context.Context, claim ClaimedStep, delay time.Duration) (bool, error) {
	if delay < 0 {
		return false, errors.New("release delay must not be negative")
	}
	delayMS := delay.Milliseconds()
	if delay > 0 && delayMS == 0 {
		delayMS = 1
	}
	tag, err := s.pool.Exec(ctx,
		`UPDATE steps
		 SET status = 'pending',
		     lease_owner = NULL,
		     lease_expires_at = NULL,
		     fence = fence + 1,
		     available_at = now() + ($4::bigint * interval '1 millisecond'),
		     updated_at = now()
		 WHERE id = $1::uuid AND lease_owner = $2 AND fence = $3 AND status = 'running'`,
		claim.StepID, claim.WorkerID, claim.Fence, delayMS,
	)
	if err != nil {
		return false, fmt.Errorf("release step: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}

// LoadStepInput reconstructs the complete harness input for a claimed step.
func (s *Store) LoadStepInput(ctx context.Context, claim ClaimedStep) (harness.StepInput, error) {
	if claim.StepID == "" {
		return harness.StepInput{}, errors.New("step ID is required")
	}
	var (
		configRaw []byte
		kind      string
		payload   []byte
		ordinal   int64
		runID     string
		sessionID string
	)
	err := s.pool.QueryRow(ctx,
		`SELECT a.config, st.kind, st.payload, st.ordinal, st.run_id::text, st.session_id::text
		 FROM steps st
		 JOIN sessions se ON se.id = st.session_id
		 JOIN agents a ON a.id = se.agent_id
		 WHERE st.id = $1::uuid`, claim.StepID,
	).Scan(&configRaw, &kind, &payload, &ordinal, &runID, &sessionID)
	if errors.Is(err, pgx.ErrNoRows) {
		return harness.StepInput{}, ErrNotFound
	}
	if err != nil {
		return harness.StepInput{}, fmt.Errorf("load step: %w", err)
	}

	var cfg harness.AgentConfig
	if err := json.Unmarshal(configRaw, &cfg); err != nil {
		return harness.StepInput{}, fmt.Errorf("decode agent config: %w", err)
	}

	history, err := s.loadSessionEvents(ctx, sessionID)
	if err != nil {
		return harness.StepInput{}, err
	}

	var stepCount int64
	if err := s.pool.QueryRow(ctx,
		`SELECT count(*) FROM steps WHERE run_id = $1::uuid AND ordinal < $2`,
		runID, ordinal,
	).Scan(&stepCount); err != nil {
		return harness.StepInput{}, fmt.Errorf("count prior steps: %w", err)
	}

	var (
		toolCalls int
		usage     harness.Usage
	)
	for _, ev := range history {
		if ev.RunID != runID {
			continue
		}
		switch ev.Kind {
		case events.KindToolResult:
			toolCalls++
		case events.KindModelOutput:
			var out harness.ModelOutputPayload
			if err := json.Unmarshal(ev.Payload, &out); err == nil {
				usage = usage.Add(out.Usage)
			}
		}
	}

	approvals, err := s.loadApprovals(ctx, runID)
	if err != nil {
		return harness.StepInput{}, err
	}

	if len(payload) == 0 {
		payload = []byte(`{}`)
	}
	return harness.StepInput{
		Agent: cfg,
		Step: harness.Step{
			ID:      claim.StepID,
			Kind:    harness.StepKind(kind),
			Payload: json.RawMessage(payload),
		},
		History: history,
		State: harness.RunState{
			StepCount:     int(stepCount),
			ToolCallCount: toolCalls,
			Usage:         usage,
		},
		Runtime: harness.RuntimeContext{
			SessionID: sessionID,
			RunID:     runID,
		},
		Approvals: approvals,
	}, nil
}

func (s *Store) loadSessionEvents(ctx context.Context, sessionID string) ([]events.Durable, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT id::text, session_id::text, sequence,
		        COALESCE(run_id::text, ''), COALESCE(step_id::text, ''),
		        kind, payload, created_at
		 FROM events
		 WHERE session_id = $1::uuid
		 ORDER BY sequence ASC`, sessionID,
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
		if err := rows.Scan(&ev.ID, &ev.SessionID, &ev.Sequence, &ev.RunID, &ev.StepID, &kind, &payload, &ev.CreatedAt); err != nil {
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

func (s *Store) loadApprovals(ctx context.Context, runID string) (map[string]harness.ApprovalDecision, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT tool_call_id, status, COALESCE(decision_comment, '')
		 FROM approvals
		 WHERE run_id = $1::uuid AND status IN ('approved', 'rejected')
		 ORDER BY created_at ASC`, runID,
	)
	if err != nil {
		return nil, fmt.Errorf("query approvals: %w", err)
	}
	defer rows.Close()

	var out map[string]harness.ApprovalDecision
	for rows.Next() {
		var (
			callID string
			status string
			reason string
		)
		if err := rows.Scan(&callID, &status, &reason); err != nil {
			return nil, fmt.Errorf("scan approval: %w", err)
		}
		if out == nil {
			out = make(map[string]harness.ApprovalDecision)
		}
		switch status {
		case "approved":
			out[callID] = harness.ApprovalDecision{Outcome: harness.ApprovalOutcomeApproved, Reason: reason}
		case "rejected":
			out[callID] = harness.ApprovalDecision{Outcome: harness.ApprovalOutcomeRejected, Reason: reason}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate approvals: %w", err)
	}
	return out, nil
}

// CommitOutcome commits the harness outcome for a claimed step in one
// transaction: sequence allocation, fence validation, event inserts, step/run
// transitions, approvals, and next-step creation.
func (s *Store) CommitOutcome(
	ctx context.Context,
	claim ClaimedStep,
	outcome harness.StepOutcome,
) (CommitResult, error) {
	if err := validateOutcome(outcome); err != nil {
		return CommitResult{}, err
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return CommitResult{}, fmt.Errorf("begin commit outcome: %w", err)
	}
	defer tx.Rollback(ctx)

	var nextSeq int64
	if err := tx.QueryRow(ctx,
		`SELECT next_sequence FROM sessions WHERE id = $1::uuid FOR UPDATE`, claim.SessionID,
	).Scan(&nextSeq); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return CommitResult{}, ErrNotFound
		}
		return CommitResult{}, fmt.Errorf("lock session: %w", err)
	}

	var (
		status    string
		owner     string
		fence     int64
		runID     string
		sessionID string
	)
	if err := tx.QueryRow(ctx,
		`SELECT status, COALESCE(lease_owner, ''), fence, run_id::text, session_id::text
		 FROM steps WHERE id = $1::uuid FOR UPDATE`, claim.StepID,
	).Scan(&status, &owner, &fence, &runID, &sessionID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return CommitResult{}, ErrNotFound
		}
		return CommitResult{}, fmt.Errorf("lock step: %w", err)
	}
	if sessionID != claim.SessionID || runID != claim.RunID || status != "running" ||
		owner != claim.WorkerID || fence != claim.Fence {
		return CommitResult{}, ErrStaleLease
	}

	var result CommitResult
	for _, draft := range outcome.Events {
		ev, err := appendEventLocked(ctx, tx, claim.SessionID, claim.RunID, claim.StepID, draft, "")
		if err != nil {
			return CommitResult{}, err
		}
		result.EventIDs = append(result.EventIDs, ev.ID)
	}

	var failure *harness.Failure
	if outcome.Signal == harness.SignalFailed {
		failure = outcome.Failure
		if failure == nil {
			failure = &harness.Failure{Code: "step_failed", Message: "step failed"}
		}
		hasRunFailed := false
		for _, draft := range outcome.Events {
			if draft.Kind == events.KindRunFailed {
				hasRunFailed = true
				break
			}
		}
		if !hasRunFailed {
			payload, err := json.Marshal(failure)
			if err != nil {
				return CommitResult{}, fmt.Errorf("marshal run_failed: %w", err)
			}
			ev, err := appendEventLocked(ctx, tx, claim.SessionID, claim.RunID, claim.StepID,
				events.Draft{Kind: events.KindRunFailed, Payload: payload}, "")
			if err != nil {
				return CommitResult{}, err
			}
			result.EventIDs = append(result.EventIDs, ev.ID)
		}
	}

	stepStatus := "succeeded"
	if outcome.Signal == harness.SignalFailed {
		stepStatus = "failed"
	}
	if _, err := tx.Exec(ctx,
		`UPDATE steps
		 SET status = $2,
		     lease_owner = NULL,
		     lease_expires_at = NULL,
		     finished_at = now(),
		     updated_at = now()
		 WHERE id = $1::uuid`, claim.StepID, stepStatus,
	); err != nil {
		return CommitResult{}, fmt.Errorf("finish step: %w", err)
	}

	switch outcome.Signal {
	case harness.SignalContinue:
		payload := outcome.Next.Payload
		if len(payload) == 0 {
			payload = json.RawMessage(`{}`)
		}
		var ordinal int64
		if err := tx.QueryRow(ctx,
			`SELECT COALESCE(MAX(ordinal), 0) + 1 FROM steps WHERE run_id = $1::uuid`, claim.RunID,
		).Scan(&ordinal); err != nil {
			return CommitResult{}, fmt.Errorf("next step ordinal: %w", err)
		}
		nextID, err := newID()
		if err != nil {
			return CommitResult{}, err
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO steps (id, run_id, session_id, ordinal, kind, payload)
			 VALUES ($1::uuid, $2::uuid, $3::uuid, $4, $5, $6::jsonb)`,
			nextID, claim.RunID, claim.SessionID, ordinal, string(outcome.Next.Kind), string(payload),
		); err != nil {
			return CommitResult{}, fmt.Errorf("insert next step: %w", err)
		}
		if _, err := tx.Exec(ctx,
			`UPDATE runs
			 SET status = 'queued',
			     started_at = COALESCE(started_at, now()),
			     updated_at = now()
			 WHERE id = $1::uuid`, claim.RunID,
		); err != nil {
			return CommitResult{}, fmt.Errorf("requeue run: %w", err)
		}
		result.NextStepID = nextID
		result.RunStatus = "queued"

	case harness.SignalWaitApproval:
		for _, req := range outcome.PendingApprovals {
			id, err := newID()
			if err != nil {
				return CommitResult{}, err
			}
			raw, err := json.Marshal(req)
			if err != nil {
				return CommitResult{}, fmt.Errorf("marshal approval request: %w", err)
			}
			if _, err := tx.Exec(ctx,
				`INSERT INTO approvals (id, session_id, run_id, step_id, tool_call_id, tool_name, request)
				 VALUES ($1::uuid, $2::uuid, $3::uuid, $4::uuid, $5, $6, $7::jsonb)`,
				id, claim.SessionID, claim.RunID, claim.StepID, req.ToolCallID, req.ToolName, string(raw),
			); err != nil {
				return CommitResult{}, fmt.Errorf("insert approval: %w", err)
			}
		}
		if _, err := tx.Exec(ctx,
			`UPDATE runs SET status = 'waiting_approval', updated_at = now() WHERE id = $1::uuid`,
			claim.RunID,
		); err != nil {
			return CommitResult{}, fmt.Errorf("mark waiting_approval: %w", err)
		}
		result.RunStatus = "waiting_approval"

	case harness.SignalWaitInput:
		if _, err := tx.Exec(ctx,
			`UPDATE runs SET status = 'waiting_input', updated_at = now() WHERE id = $1::uuid`,
			claim.RunID,
		); err != nil {
			return CommitResult{}, fmt.Errorf("mark waiting_input: %w", err)
		}
		result.RunStatus = "waiting_input"

	case harness.SignalWaitTool:
		if _, err := tx.Exec(ctx,
			`UPDATE runs SET status = 'waiting_tool', updated_at = now() WHERE id = $1::uuid`,
			claim.RunID,
		); err != nil {
			return CommitResult{}, fmt.Errorf("mark waiting_tool: %w", err)
		}
		result.RunStatus = "waiting_tool"

	case harness.SignalComplete:
		if _, err := tx.Exec(ctx,
			`UPDATE runs
			 SET status = 'completed',
			     error_code = NULL,
			     error_message = NULL,
			     finished_at = now(),
			     updated_at = now()
			 WHERE id = $1::uuid`, claim.RunID,
		); err != nil {
			return CommitResult{}, fmt.Errorf("mark completed: %w", err)
		}
		result.RunStatus = "completed"

	case harness.SignalFailed:
		if _, err := tx.Exec(ctx,
			`UPDATE runs
			 SET status = 'failed',
			     error_code = $2,
			     error_message = $3,
			     finished_at = now(),
			     updated_at = now()
			 WHERE id = $1::uuid`, claim.RunID, failure.Code, failure.Message,
		); err != nil {
			return CommitResult{}, fmt.Errorf("mark failed: %w", err)
		}
		result.RunStatus = "failed"
	}

	if len(result.EventIDs) > 0 {
		if err := notifyStream(ctx, tx, claim.SessionID); err != nil {
			return CommitResult{}, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return CommitResult{}, fmt.Errorf("commit outcome: %w", err)
	}
	return result, nil
}

func validateOutcome(outcome harness.StepOutcome) error {
	for _, draft := range outcome.Events {
		if err := draft.Validate(); err != nil {
			return fmt.Errorf("invalid outcome event: %w", err)
		}
	}
	switch outcome.Signal {
	case harness.SignalContinue:
		if outcome.Next == nil {
			return errors.New("continue signal requires next step")
		}
		if outcome.Next.Kind != harness.StepModelCall && outcome.Next.Kind != harness.StepToolBatch {
			return fmt.Errorf("invalid next step kind %q", outcome.Next.Kind)
		}
		if len(outcome.Next.Payload) > 0 && !isJSONObject(outcome.Next.Payload) {
			return errors.New("next step payload must be a JSON object")
		}
	case harness.SignalWaitApproval:
		if len(outcome.PendingApprovals) == 0 {
			return errors.New("wait_approval signal requires pending approvals")
		}
		for _, req := range outcome.PendingApprovals {
			if req.ToolCallID == "" || req.ToolName == "" {
				return errors.New("approval request requires tool_call_id and tool_name")
			}
		}
	case harness.SignalWaitInput, harness.SignalWaitTool, harness.SignalComplete, harness.SignalFailed:
	default:
		return fmt.Errorf("invalid signal %q", outcome.Signal)
	}
	return nil
}

func isJSONObject(raw []byte) bool {
	if len(raw) == 0 || !json.Valid(raw) {
		return false
	}
	var obj map[string]json.RawMessage
	return json.Unmarshal(raw, &obj) == nil && obj != nil
}
