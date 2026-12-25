-- +goose Up
CREATE TABLE agents (
    id         uuid PRIMARY KEY,
    name       text NOT NULL,
    config     jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE sessions (
    id            uuid PRIMARY KEY,
    agent_id      uuid NOT NULL REFERENCES agents(id) ON DELETE RESTRICT,
    title         text NOT NULL DEFAULT '',
    status        text NOT NULL DEFAULT 'active'
                  CHECK (status IN ('active', 'archived')),
    next_sequence bigint NOT NULL DEFAULT 1 CHECK (next_sequence >= 1),
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX sessions_agent_idx ON sessions (agent_id, created_at);

CREATE TABLE runs (
    id            uuid PRIMARY KEY,
    session_id    uuid NOT NULL REFERENCES sessions(id) ON DELETE RESTRICT,
    agent_id      uuid NOT NULL REFERENCES agents(id) ON DELETE RESTRICT,
    status        text NOT NULL DEFAULT 'queued'
                  CHECK (status IN (
                      'queued', 'running', 'waiting_input', 'waiting_approval',
                      'waiting_tool', 'completed', 'failed', 'canceled'
                  )),
    error_code    text,
    error_message text,
    created_at    timestamptz NOT NULL DEFAULT now(),
    started_at    timestamptz,
    finished_at   timestamptz,
    updated_at    timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX runs_session_idx ON runs (session_id, created_at);
CREATE UNIQUE INDEX runs_one_active_per_session
    ON runs (session_id)
    WHERE status IN ('queued', 'running', 'waiting_input', 'waiting_approval', 'waiting_tool');

CREATE TABLE steps (
    id               uuid PRIMARY KEY,
    run_id           uuid NOT NULL REFERENCES runs(id) ON DELETE RESTRICT,
    session_id       uuid NOT NULL REFERENCES sessions(id) ON DELETE RESTRICT,
    ordinal          bigint NOT NULL CHECK (ordinal > 0),
    kind             text NOT NULL CHECK (kind IN ('model_call', 'tool_batch')),
    status           text NOT NULL DEFAULT 'pending'
                     CHECK (status IN ('pending', 'running', 'succeeded', 'failed', 'canceled')),
    payload          jsonb NOT NULL DEFAULT '{}'::jsonb,
    available_at     timestamptz NOT NULL DEFAULT now(),
    lease_owner      text,
    lease_expires_at timestamptz,
    fence            bigint NOT NULL DEFAULT 0,
    attempt          integer NOT NULL DEFAULT 0,
    max_attempts     integer NOT NULL DEFAULT 3 CHECK (max_attempts >= 1),
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    started_at       timestamptz,
    finished_at      timestamptz,
    UNIQUE (run_id, ordinal),
    CHECK (status <> 'running' OR (lease_owner IS NOT NULL AND lease_expires_at IS NOT NULL))
);
CREATE INDEX steps_pending_claim_idx
    ON steps (available_at, created_at)
    WHERE status = 'pending';
CREATE INDEX steps_expired_lease_idx
    ON steps (lease_expires_at)
    WHERE status = 'running';

CREATE TABLE events (
    id              uuid PRIMARY KEY,
    session_id      uuid NOT NULL REFERENCES sessions(id) ON DELETE RESTRICT,
    sequence        bigint NOT NULL CHECK (sequence > 0),
    run_id          uuid REFERENCES runs(id) ON DELETE RESTRICT,
    step_id         uuid REFERENCES steps(id) ON DELETE RESTRICT,
    kind            text NOT NULL CHECK (kind IN (
                        'agent_input', 'model_output', 'tool_result',
                        'context_checkpoint', 'approval_decision', 'run_failed'
                    )),
    payload         jsonb NOT NULL,
    idempotency_key text,
    created_at      timestamptz NOT NULL DEFAULT now(),
    UNIQUE (session_id, sequence)
);
CREATE INDEX events_run_idx ON events (run_id);
CREATE INDEX events_step_idx ON events (step_id);
CREATE UNIQUE INDEX events_session_idempotency_idx
    ON events (session_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE TABLE approvals (
    id               uuid PRIMARY KEY,
    session_id       uuid NOT NULL REFERENCES sessions(id) ON DELETE RESTRICT,
    run_id           uuid NOT NULL REFERENCES runs(id) ON DELETE RESTRICT,
    step_id          uuid NOT NULL REFERENCES steps(id) ON DELETE RESTRICT,
    tool_call_id     text NOT NULL,
    tool_name        text NOT NULL,
    request          jsonb NOT NULL DEFAULT '{}'::jsonb,
    status           text NOT NULL DEFAULT 'pending'
                     CHECK (status IN ('pending', 'approved', 'rejected', 'canceled', 'expired')),
    created_at       timestamptz NOT NULL DEFAULT now(),
    decided_at       timestamptz,
    decision_comment text,
    UNIQUE (run_id, tool_call_id)
);
CREATE INDEX approvals_pending_idx
    ON approvals (run_id, created_at)
    WHERE status = 'pending';

CREATE TABLE outbox (
    id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    topic          text NOT NULL,
    aggregate_type text NOT NULL,
    aggregate_id   text NOT NULL,
    payload        jsonb NOT NULL,
    created_at     timestamptz NOT NULL DEFAULT now(),
    available_at   timestamptz NOT NULL DEFAULT now(),
    attempts       integer NOT NULL DEFAULT 0,
    last_error     text,
    locked_by      text,
    locked_until   timestamptz,
    processed_at   timestamptz
);
CREATE INDEX outbox_pending_idx
    ON outbox (available_at)
    WHERE processed_at IS NULL;

-- +goose Down
DROP TABLE IF EXISTS outbox;
DROP TABLE IF EXISTS approvals;
DROP TABLE IF EXISTS events;
DROP TABLE IF EXISTS steps;
DROP TABLE IF EXISTS runs;
DROP TABLE IF EXISTS sessions;
DROP TABLE IF EXISTS agents;
