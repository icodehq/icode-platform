// SPDX-License-Identifier: AGPL-3.0-or-later

package api

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/icodehq/icode-platform/internal/harness"
	"github.com/icodehq/icode-platform/internal/storage"
)

type createAgentRequest struct {
	Name   string              `json:"name"`
	Config harness.AgentConfig `json:"config"`
}

type agentResponse struct {
	ID        string              `json:"id"`
	Name      string              `json:"name"`
	Config    harness.AgentConfig `json:"config"`
	CreatedAt time.Time           `json:"created_at"`
}

func toAgentResponse(agent storage.Agent) agentResponse {
	return agentResponse{
		ID:        agent.ID,
		Name:      agent.Name,
		Config:    agent.Config,
		CreatedAt: agent.CreatedAt,
	}
}

func (s *Server) handleCreateAgent(w http.ResponseWriter, r *http.Request) {
	var req createAgentRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}
	name := strings.TrimSpace(req.Name)
	if name == "" {
		writeError(w, r, http.StatusBadRequest, "invalid_request", "name is required")
		return
	}
	if err := validateAgentConfig(req.Config); err != nil {
		writeError(w, r, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}

	agent, err := s.store.CreateAgent(r.Context(), name, req.Config)
	if err != nil {
		s.writeStoreError(w, r, err, "agent")
		return
	}
	writeJSON(w, http.StatusCreated, toAgentResponse(agent))
}

func validateAgentConfig(cfg harness.AgentConfig) error {
	if strings.TrimSpace(cfg.Model.Model) == "" {
		return errors.New("config.model.model is required")
	}
	if cfg.Model.ContextWindowTokens < 0 {
		return errors.New("config.model.context_window_tokens must not be negative")
	}
	if cfg.Model.MaxOutputTokens < 0 {
		return errors.New("config.model.max_output_tokens must not be negative")
	}
	if cfg.StopWhen.MaxSteps < 0 {
		return errors.New("config.stop_when.max_steps must not be negative")
	}
	if cfg.StopWhen.MaxToolCalls < 0 {
		return errors.New("config.stop_when.max_tool_calls must not be negative")
	}
	if cfg.StopWhen.MaxTokens < 0 {
		return errors.New("config.stop_when.max_tokens must not be negative")
	}

	seen := make(map[string]bool, len(cfg.Tools))
	for _, binding := range cfg.Tools {
		name := strings.TrimSpace(binding.Name)
		if name == "" {
			return errors.New("config.tools[].name is required")
		}
		if seen[name] {
			return fmt.Errorf("duplicate tool binding %q", name)
		}
		seen[name] = true
		if binding.ApprovalMode != "" && !binding.ApprovalMode.Valid() {
			return fmt.Errorf("tool %q has invalid approval_mode %q", name, binding.ApprovalMode)
		}
	}
	return nil
}
