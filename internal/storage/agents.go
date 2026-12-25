// SPDX-License-Identifier: AGPL-3.0-or-later

package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/icodehq/icode-platform/internal/harness"
)

// CreateAgent stores a new agent with its compiled config.
func (s *Store) CreateAgent(ctx context.Context, name string, cfg harness.AgentConfig) (Agent, error) {
	if name == "" {
		return Agent{}, errors.New("agent name is required")
	}
	raw, err := json.Marshal(cfg)
	if err != nil {
		return Agent{}, fmt.Errorf("marshal agent config: %w", err)
	}
	id, err := newID()
	if err != nil {
		return Agent{}, err
	}
	var createdAt time.Time
	if err := s.pool.QueryRow(ctx,
		`INSERT INTO agents (id, name, config) VALUES ($1::uuid, $2, $3::jsonb) RETURNING created_at`,
		id, name, string(raw),
	).Scan(&createdAt); err != nil {
		return Agent{}, fmt.Errorf("insert agent: %w", err)
	}
	return Agent{ID: id, Name: name, Config: cfg, CreatedAt: createdAt}, nil
}

// GetAgent loads an agent by ID.
func (s *Store) GetAgent(ctx context.Context, id string) (Agent, error) {
	var (
		name      string
		raw       []byte
		createdAt time.Time
	)
	err := s.pool.QueryRow(ctx,
		`SELECT name, config, created_at FROM agents WHERE id = $1::uuid`, id,
	).Scan(&name, &raw, &createdAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Agent{}, ErrNotFound
	}
	if err != nil {
		return Agent{}, fmt.Errorf("select agent: %w", err)
	}
	var cfg harness.AgentConfig
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return Agent{}, fmt.Errorf("decode agent config: %w", err)
	}
	return Agent{ID: id, Name: name, Config: cfg, CreatedAt: createdAt}, nil
}
