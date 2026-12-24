# iCode Work

**The private enterprise agent platform.**

iCode Work is self-hosted infrastructure where employees delegate real work to
long-lived AI agents. Agents use files, skills, tools, memory, and shared team
channels inside an isolated workspace — while IT keeps control of data, models,
permissions, and audit.

> **Status: pre-alpha design.** No runnable platform exists yet.

## The problem

Enterprises want employees to use agents for real work — not just chat — but
cannot send that work to a cloud SaaS:

- **Chatbots forget and cannot act.** They are stateless, confined to a text
  box, and lose everything when a process restarts or a tab closes.
- **Workflow builders force predefined graphs.** Open-ended knowledge work does
  not fit a fixed sequence of nodes.
- **Developer-local agent tools are not an enterprise system.** A CLI on one
  laptop has no shared identity, durable execution, team workspace, sandbox
  policy, or audit trail.
- **Cloud products assume data can leave the building.** Regulated and
  security-conscious organizations need self-hosting, private models, and
  air-gapped operation.

## What iCode Work is

An employee assigns a task to an agent in a channel. The agent runs it in an
isolated sandbox, reads and writes real files, uses skills and tools, asks for
approval before risky actions, survives crashes and multi-day waits, and
returns finished artifacts — not just a message.

The platform is built around these objects:

- **Agent** — a long-lived worker with instructions, model, skills, connected
  tools, permissions, and memory.
- **Channel** — a shared team room where people and agents collaborate.
- **Task / Run** — one delegated piece of work with a durable, replayable
  timeline.
- **Workspace** — versioned files and artifacts, snapshotted in object storage.
- **Skill** — a reusable `SKILL.md` procedure an agent can follow or author.
- **Approval** — a persisted gate on a risky action; waiting holds no worker.
- **Admin** — users/roles, model providers, tool connections, sandbox limits,
  audit, and usage.

It is deliberately **not** a workflow canvas, a chatbot wrapper, or a
coding-only tool.

## Core principles

> An agent is a row in the database plus an ordered event timeline, not a
> process.

1. **The agent loop runs in the worker, not in the sandbox.** A worker claims
   one step (model call or tool-call batch), executes it, commits events and
   state atomically, and releases the lease. Waiting for input or approval
   holds no worker.
2. **Two event classes.** Durable/replayable events have a monotonic
   per-session sequence in PostgreSQL; ephemeral live progress is never durable
   truth.
3. **Stream is decoupled from the process.** The stateless API replays durable
   events from `Last-Event-ID`, then follows best-effort PostgreSQL wakeups.
   The database is authoritative.
4. **Sandbox on demand.** Sandboxes start when work needs them; workspaces
   persist as git bundles in object storage and restore into fresh sandboxes.
   There is no silent fallback to host execution.

## Architecture at a glance

| Component | Responsibility |
| --- | --- |
| `icoded api` | Stateless HTTP/SSE API, auth, sessions, admin, live fan-out |
| `icoded worker` | Claims steps, calls models, executes tool batches through `sandboxd` |
| `icoded maintenance` | Lease recovery, stuck-run repair, orphan sandbox cleanup, outbox |
| `icoded migrate` | Embedded database migrations |
| `sandboxd` | Per-node sandbox supervisor; containerd/runc first, provider interface for stronger isolation tiers |
| PostgreSQL 16+ | System of record, event log, queues, wakeups |
| S3-compatible storage | Blobs, workspace snapshots, library (MinIO in development) |

Sandboxes run per session/task as non-root, with a read-only root filesystem,
dropped capabilities, seccomp/AppArmor confinement, cgroup v2 CPU/memory/PID
limits, a size-limited workspace volume, no host container socket, and network
egress disabled by default.

## Open-core boundary

iCode Work is open core. The public core is complete and useful for one team
or self-hoster. Enterprise capabilities live in a separate private repository
under commercial terms.

| Open-source core | Enterprise edition (separate, commercial) |
| --- | --- |
| Control plane (`api`, `worker`, `maintenance`, `migrate`) and `sandboxd` | SSO/OIDC/SAML/LDAP, SCIM, multi-org/department RBAC/ABAC |
| Postgres event log, sessions, runs/steps, checkpoints, approvals, SSE replay | Policy engine, approval chains, WORM audit export, SIEM, retention/legal hold, DLP |
| Agent loop, model adapters (OpenAI-compatible, Anthropic, DeepSeek, Ollama) | Quotas, chargeback/showback/billing, enterprise connectors |
| Skills (`SKILL.md`), MCP client, basic tool execution | HA/multi-replica orchestration, Helm/operator, backup/DR, signed releases/SBOM |
| Workspace files, object storage, basic library | Advanced isolation tiers (gVisor/Kata/microVM), dedicated worker pools |
| Basic runc isolation, basic approvals, local audit/usage | Enterprise admin UI |
| Local admin auth, users/roles, minimal React workbench UI | |
| Docker Compose quickstart, public API, embed SDK | |

The core contains no artificial limits and no stubs pretending to be enterprise
features.

## Quickstart (placeholder)

One-command self-hosting with Docker Compose is a launch requirement:

- PostgreSQL 16+
- MinIO (or external S3-compatible storage)
- `icoded` (API, worker, maintenance, migrations)
- `sandboxd` (host-level sandbox supervisor)

The full Compose quickstart lands after the event store, worker loop, sandbox
backend, and auth/setup wizard are implemented. Air-gapped installation — local
models, mirrored images, no external CDN, no telemetry — is a first-class goal.
