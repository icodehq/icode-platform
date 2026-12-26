// SPDX-License-Identifier: AGPL-3.0-or-later

// Package storage provides the PostgreSQL execution store for the durable
// harness: agents, sessions, runs, steps, events, approvals, and migrations.
package storage

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"

	"github.com/icodehq/icode-platform/internal/events"
	"github.com/icodehq/icode-platform/internal/harness"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

// Sentinel errors returned by Store methods.
var (
	ErrNotFound     = errors.New("not found")
	ErrRunBusy      = errors.New("session has an active run accepting no input")
	ErrStaleLease   = errors.New("step lease is no longer owned by this worker")
	ErrInvalidState = errors.New("invalid state")
)

// Store is the PostgreSQL-backed execution store.
type Store struct {
	pool *pgxpool.Pool
}

// Open connects to PostgreSQL and verifies connectivity.
func Open(ctx context.Context, databaseURL string) (*Store, error) {
	if databaseURL == "" {
		return nil, errors.New("database URL is required")
	}
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		return nil, fmt.Errorf("create pgx pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	return &Store{pool: pool}, nil
}

// Close releases all database connections.
func (s *Store) Close() {
	if s != nil && s.pool != nil {
		s.pool.Close()
	}
}

// Migrate applies the embedded goose migrations to the database.
func Migrate(ctx context.Context, databaseURL string) error {
	if databaseURL == "" {
		return errors.New("database URL is required")
	}
	db, err := sql.Open("pgx", databaseURL)
	if err != nil {
		return fmt.Errorf("open migration connection: %w", err)
	}
	defer db.Close()

	if err := db.PingContext(ctx); err != nil {
		return fmt.Errorf("ping migration connection: %w", err)
	}
	goose.SetBaseFS(migrationsFS)
	if err := goose.SetDialect("postgres"); err != nil {
		return fmt.Errorf("set goose dialect: %w", err)
	}
	if err := goose.UpContext(ctx, db, "migrations"); err != nil {
		return fmt.Errorf("apply migrations: %w", err)
	}
	return nil
}

// Agent is a stored agent definition.
type Agent struct {
	ID        string
	Name      string
	Config    harness.AgentConfig
	CreatedAt time.Time
}

// Session is a stored conversation/timeline owner.
type Session struct {
	ID           string
	AgentID      string
	Title        string
	Status       string
	NextSequence int64
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

// InputResult is returned by SubmitInput.
type InputResult struct {
	Event        events.Durable
	RunID        string
	StepID       string
	Deduplicated bool
}

// ClaimedStep is a lease owned by a worker for one step.
type ClaimedStep struct {
	StepID         string
	RunID          string
	SessionID      string
	Kind           harness.StepKind
	Payload        []byte
	Fence          int64
	Attempt        int
	MaxAttempts    int
	WorkerID       string
	LeaseExpiresAt time.Time
}

// CommitResult describes the durable effects of CommitOutcome.
type CommitResult struct {
	EventIDs   []string
	NextStepID string
	RunStatus  string
}

func newID() (string, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return "", fmt.Errorf("generate uuidv7: %w", err)
	}
	return id.String(), nil
}

func leaseMillis(ttl time.Duration) (int64, error) {
	if ttl <= 0 {
		return 0, errors.New("lease TTL must be positive")
	}
	ms := ttl.Milliseconds()
	if ms <= 0 {
		return 1, nil
	}
	return ms, nil
}
