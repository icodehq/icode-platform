// SPDX-License-Identifier: AGPL-3.0-or-later

package api

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/icodehq/icode-platform/internal/events"
	"github.com/icodehq/icode-platform/internal/harness"
	"github.com/icodehq/icode-platform/internal/storage"
)

type createSessionRequest struct {
	AgentID string `json:"agent_id"`
	Title   string `json:"title"`
}

type sessionResponse struct {
	ID        string    `json:"id"`
	AgentID   string    `json:"agent_id"`
	Title     string    `json:"title"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

func toSessionResponse(session storage.Session) sessionResponse {
	return sessionResponse{
		ID:        session.ID,
		AgentID:   session.AgentID,
		Title:     session.Title,
		Status:    session.Status,
		CreatedAt: session.CreatedAt,
		UpdatedAt: session.UpdatedAt,
	}
}

func (s *Server) handleCreateSession(w http.ResponseWriter, r *http.Request) {
	var req createSessionRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}
	agentID := strings.TrimSpace(req.AgentID)
	if !isUUID(agentID) {
		writeError(w, r, http.StatusBadRequest, "invalid_request", "agent_id must be a valid UUID")
		return
	}
	if _, err := s.store.GetAgent(r.Context(), agentID); err != nil {
		s.writeStoreError(w, r, err, "agent")
		return
	}
	session, err := s.store.CreateSession(r.Context(), agentID, strings.TrimSpace(req.Title))
	if err != nil {
		s.writeStoreError(w, r, err, "session")
		return
	}
	writeJSON(w, http.StatusCreated, toSessionResponse(session))
}

type submitInputRequest struct {
	Kind    string                 `json:"kind"`
	Text    string                 `json:"text"`
	Content []harness.ContentBlock `json:"content"`
}

func (req submitInputRequest) toPayload() (harness.AgentInputPayload, error) {
	kind := strings.TrimSpace(req.Kind)
	if kind == "" {
		kind = harness.AgentInputKindMessage
	}
	if kind != harness.AgentInputKindMessage {
		return harness.AgentInputPayload{}, fmt.Errorf("unsupported input kind %q", kind)
	}
	text := strings.TrimSpace(req.Text)
	if text != "" && len(req.Content) > 0 {
		return harness.AgentInputPayload{}, errors.New("provide either text or content, not both")
	}

	var content []harness.ContentBlock
	switch {
	case len(req.Content) > 0:
		for _, block := range req.Content {
			if block.Type != harness.ContentTypeText {
				return harness.AgentInputPayload{}, errors.New("only text content blocks are supported")
			}
			if strings.TrimSpace(block.Text) == "" {
				return harness.AgentInputPayload{}, errors.New("content text must not be empty")
			}
		}
		content = req.Content
	case text != "":
		content = []harness.ContentBlock{{Type: harness.ContentTypeText, Text: req.Text}}
	default:
		return harness.AgentInputPayload{}, errors.New("text or content is required")
	}
	return harness.AgentInputPayload{Kind: kind, Content: content}, nil
}

type inputResponse struct {
	Event        events.Durable `json:"event"`
	RunID        string         `json:"run_id"`
	StepID       string         `json:"step_id,omitempty"`
	Deduplicated bool           `json:"deduplicated"`
}

func (s *Server) handleSubmitInput(w http.ResponseWriter, r *http.Request) {
	sessionID := r.PathValue("id")
	if !isUUID(sessionID) {
		writeError(w, r, http.StatusBadRequest, "invalid_request", "session id must be a valid UUID")
		return
	}
	idempotencyKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if len(idempotencyKey) > 255 {
		writeError(w, r, http.StatusBadRequest, "invalid_request", "Idempotency-Key is too long")
		return
	}

	var req submitInputRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}
	input, err := req.toPayload()
	if err != nil {
		writeError(w, r, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	result, err := s.store.SubmitInput(r.Context(), sessionID, input, idempotencyKey)
	if err != nil {
		s.writeStoreError(w, r, err, "session")
		return
	}
	writeJSON(w, http.StatusAccepted, inputResponse{
		Event:        result.Event,
		RunID:        result.RunID,
		StepID:       result.StepID,
		Deduplicated: result.Deduplicated,
	})
}

func isUUID(value string) bool {
	_, err := uuid.Parse(value)
	return err == nil
}
