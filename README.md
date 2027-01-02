**English** | [简体中文](README.zh-CN.md)

<p align="center">
  <img src=".github/assets/branding/banner.png" alt="iCode Platform — Delegate the work. Keep the control. Private enterprise agent platform." width="100%" />
</p>

# iCode Platform

**Delegate the work. Keep the control.**

iCode Platform is the open-source, self-hostable agent platform for enterprises — delegate real work to long-lived AI agents, running on your machines, with your models, under your control.

**Open source · Self-hosted · Private enterprise agent platform**

**For whom:** Enterprise platform and IT teams, developers, and regulated or data-sensitive organizations that need agents to do real work without sending data, models, or access outside their infrastructure.

**Why choose it:** You keep the machines, files, tools, credentials, and models you already run; agents survive crashes, restarts, and long waits; and every shared resource and action sits behind org and project grants with a full audit trail.

## Why iCode Platform exists

Most AI tools stop at conversation. Real work is messier:

- **Chat assistants do not finish work.** They answer in a thread and forget. They run out of context, cannot reach your files or systems, and lose everything when a tab closes or a service restarts.
- **Workflow canvases need a blueprint.** Every branch has to be drawn before work starts. Open-ended problems — reviewing contracts, reconciling data, chasing exceptions — do not fit a fixed diagram.
- **Hosted agents ask you to hand over data.** Managed-agent APIs are convenient, but they move files, credentials, and context to someone else's cloud. Regulated and security-conscious organizations cannot make that trade.
- **Developer tools are not a team system.** A script on one laptop has no shared workspace, no approvals, no audit trail, and no way to survive a reboot.

If you have looked at hosted managed-agent APIs — Claude Managed Agents or OpenAI's Agents API — and want durable-agent capabilities inside your own infrastructure, that is the gap iCode Platform fills.

## Who it is for

- **Enterprise platform and IT teams** that need one controlled place to run agents across teams, with shared machines, models, and audit.
- **Developers** creating internal agents and tools who want durable execution, skills, and MCP without running their own orchestration layer.
- **Regulated and data-sensitive organizations** that have a hard data boundary and cannot send files, credentials, or context to a hosted agent service.

## Core capabilities

### Long-lived agents that finish real work

Work arrives as a work item in a shared channel or workspace, not in a private chat window. The agent reads files, applies skills, calls tools, keeps memory, and uses team context to produce the deliverable: a document, a spreadsheet, a report, or an updated set of files. A turn ends with artifacts in the workspace, not just a reply.

### Durable execution

Agent state is an append-only event log in Postgres, and the scheduling unit is the step: one model call or one batch of tool calls. Stateless workers claim steps, execute them, and commit the results; after a crash, restart, or lost machine, the next worker resumes from the last committed event without re-running completed steps. An idle agent is a few rows of data, not a reserved worker.

### Resource reuse

Keep the machines, workspaces, tools, and credentials you already have. A machine joins with an outbound-only daemon, so it needs no inbound ports or firewall openings, and tools execute on the machine where the data lives. Bring your own models through OpenAI-compatible endpoints, Anthropic, or private and local deployments.

### Shared resources and governance

Resources live at org and project scope. Machines, model providers, skills, and secrets are shared resources; a project reaches them through a grant. Every model call passes through the model gateway, the single entry point for quota, usage, and audit.

### Human in the loop

Approvals and questions are durable waiting states, not held threads: tool bindings mark calls as allow, ask, or deny, and an ask pauses the work item. A waiting agent occupies no worker and survives restarts for as long as the decision takes. The decision is appended to the event log as an event, which wakes the agent.

### Private by design

A complete deployment is Postgres, stateless workers, and machine daemons; it fits on a single host or inside a private cloud, including air-gapped networks. There is no call-home and no telemetry. Data, models, access, and audit stay inside the enterprise.

### The harness

The harness reconstructs context from the event log at every step, compacts long histories, and runs sub-agents, background processes, MCP servers, and skills. A good approach can be saved as a skill, so the next work item starts further along.

## A day in the life

A procurement analyst has 30 vendor contracts to review before renewal.

1. She opens `#vendor-renewals` and posts the contracts to the procurement agent as a work item.
2. The agent reads the contracts and the internal policy, creates an exceptions register, and drafts the renewal memo in the shared workspace.
3. Before emailing Legal, it requests approval on the send. The work item waits as a durable state: no worker is held, and a restart overnight loses nothing.
4. The analyst approves in the channel. The decision wakes the agent, which sends the memo and files the finished documents.
5. A colleague asks a follow-up the next week; the agent still has the files, the event log, and the context of the work item.
6. IT sees which model provider was used, what the agent did, which tool calls ran, who approved them, and what the work consumed.

The analyst delegated the work and approved one decision. She did not draw a workflow or keep a chat window open.

## Architecture

The platform has five parts:

- **Control-plane API** accepts work, channels, and resource changes.
- **PostgreSQL** holds the append-only event log, the source of truth for agent state, plus resources, grants, and audit records.
- **Stateless workers** claim steps, run the harness, and commit new events; they keep no local run state.
- **Machine daemons** run on machines you own, connect outbound, and execute tools where the data lives.
- **Model gateway** is the single route to model providers for quota, usage, and audit.

```mermaid
flowchart TB
    CP["Control-plane API<br/>channels · work items · resources · grants"]
    DB[("PostgreSQL<br/>append-only event log · resources · audit")]
    W["Stateless workers<br/>claim a step · run harness · commit events"]
    GW["Model gateway<br/>quota · usage · audit"]
    MP["OpenAI-compatible · Anthropic · private models"]
    MD["Machine daemon<br/>outbound connection · no inbound ports"]
    TOOLS["Tools and files on your machines"]

    CP -->|"read / append"| DB
    DB -->|"claim step"| W
    W -->|"commit events"| DB
    W -->|"model call"| GW
    GW --> MP
    W -->|"tool batch"| MD
    MD --> TOOLS
```

Work on a work item proceeds in turns. A turn is a series of steps that ends with a reply, a finished deliverable, or a wait on a person.

1. An input event — a new message, an approval decision, or an answer to a question — is appended to the event log and makes the next step available.
2. A stateless worker claims the step, reconstructs context from the event log and checkpoints, and executes it: one model call or one batch of tool calls.
3. The worker commits the resulting events and the next step in one transaction, then discards all local state. If it dies before committing, the step becomes available again and another worker claims it.
4. If the step needs approval or an answer, the work item enters a durable waiting state. Nothing is scheduled until a new decision event arrives.

## What IT and security get

- **Data stays inside your boundary.** Files, prompts, traces, and results stay on your infrastructure — a single host, a private cluster, or an air-gapped network.
- **Your models, your endpoints.** Use OpenAI-compatible endpoints, Anthropic, or private deployments; restrict which projects can use which providers.
- **Access and audit by design.** Org and project scopes, grants over shared resources, per-tool approval modes, and a complete event log of actions, approvals, and usage.
- **No silent fallback.** Agent work runs in isolated workspaces with explicit tools and bindings; untrusted work never quietly runs on the host.
- **No call-home, no telemetry.** The platform does not phone home or require a vendor account.

## Open-core model

iCode Platform is open core. The open-source core is complete and useful for a single team or a self-hoster; larger organizations can add a separate commercial enterprise edition.

| Open-source core | Enterprise edition (separate, commercial) |
| --- | --- |
| Agent workspace, shared channels, work items, files, skills, and tools | Company-wide sign-in (SSO), directory sync, departments and roles |
| Risk approvals, local admin, users and roles, audit history, usage view | Policy engine, approval chains, compliance-grade audit and export, retention, DLP |
| Self-hosting, private and local models, air-gapped installation | High availability, backup and disaster recovery, enterprise admin console |
| Public API and embed SDK | Advanced isolation tiers, dedicated worker pools, cost allocation and billing |

The open-source core has no artificial limits and no empty placeholders for paid features.

## What iCode Platform is not

- Not a drag-and-drop workflow canvas or a low-code app editor. You describe the outcome; the agent works out the steps.
- Not a chatbot shell around a model API. It is a durable execution system with workspaces, tools, approvals, and audit.
- Not a coding-only tool. The same platform handles contracts, spreadsheets, reports, research, and operations work.
- Not a SaaS that needs your data to leave your environment. It runs on your machines, with your models.

## Deployment

iCode Platform is self-hosted by design. A deployment has three parts:

- **PostgreSQL** — the event log and resource store.
- **Stateless workers** — processes that claim and execute steps; run more of them for throughput, and none is held by an idle agent.
- **Machine daemons** — one per machine agents may use, each connecting outbound to the control plane.

Point the model gateway at your providers, define org and project scopes, and grant projects access to machines, skills, and secrets. The same setup runs on one host for a single team and across a private cluster for more capacity; machines need only an outbound path to the control plane.

---

[github.com/icodehq/icode-platform](https://github.com/icodehq/icode-platform) · License: AGPL-3.0-or-later
