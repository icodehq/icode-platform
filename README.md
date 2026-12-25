# iCode Platform

<p align="center">
  <img src=".github/assets/branding/banner.png" alt="iCode Platform — Delegate the work. Keep the control. Private enterprise agent platform." width="100%" />
</p>

**The private enterprise agent platform.**

iCode Platform gives employees long-lived AI agents they can hand real work to —
inside their own company's infrastructure. Agents use files, skills, tools,
memory, and shared team channels to get work done, while IT keeps control of
data, models, access, and audit.

> **Status: pre-alpha.** This project is at the design stage; there is no
> runnable product yet.

## Why iCode Platform exists

Most AI tools stop at conversation. Real work is messier:

- **Chat assistants forget and cannot act.** They lose context, cannot touch
  files or systems, and start over when a tab closes or a service restarts.
- **Workflow builders require a blueprint.** Someone has to define every step
  in advance, which does not fit open-ended work.
- **Cloud tools assume data can leave the building.** Regulated and
  security-conscious organizations cannot send internal files and systems to a
  third-party service.
- **Developer-only agents are not a team system.** A tool running on one
  laptop has no shared workspace, oversight, or reliability.

## What employees get

- **Delegate the outcome, not the steps.** Describe what you need in a channel;
  the agent works out how to do it.
- **Finished results, not just replies.** Agents produce documents,
  spreadsheets, reports, and updated files in a real workspace.
- **Work that keeps going.** Tasks continue in the background and survive
  restarts, deployments, and long waits for a human decision.
- **A human in the loop when it matters.** Risky actions pause for approval;
  the work does not hold up a machine while waiting.
- **Shared team channels.** People and agents work together in one place, with
  shared context instead of isolated chat windows.
- **Agents that improve at the job.** A successful approach can be saved as a
  reusable skill for the next time.

## A day in the life

A procurement analyst needs 30 vendor contracts reviewed before renewal.

1. She opens the `#vendor-renewals` channel and assigns the contracts to the
   procurement agent.
2. The agent reads the contracts and internal policy, builds an exceptions
   register, and drafts a renewal memo.
3. Before emailing Legal, the agent asks for approval.
4. The analyst approves. The agent sends the memo and files the finished
   documents in the workspace.
5. A colleague follows up in the channel; the agent still has the task context.
6. IT can see what was used, what the agent did, what was approved, and what it
   cost.

The analyst delegated a task and approved a decision. She did not build a
workflow or babysit a chat window.

## What IT and security get

- **Your data stays in your environment.** Run iCode Platform on your own servers,
  in a private cloud, or in an air-gapped network.
- **Your choice of models.** Use commercial providers, private deployments, or
  local models where required.
- **Isolated execution.** Every task runs in a disposable, locked-down
  workspace. There is no silent fallback to running untrusted work on the host.
- **Control and accountability.** Decide who can use which agents and tools,
  require approvals for sensitive actions, and review a complete history.
- **No call-home.** The platform does not phone home or require a vendor
  account.
- **Self-hosting without drama.** One-command installation and offline
  installation are launch requirements.

## Open-core model

iCode Platform is open core. The open-source core is complete and useful for a
single team or self-hoster. Larger organizations can add a separate commercial
edition.

| Open-source core | Enterprise edition (separate, commercial) |
| --- | --- |
| Agent workspace, shared channels, tasks, files, skills, and tools | Company-wide sign-in (SSO), directory sync, departments and roles |
| Risk approvals, local admin, users and roles, audit history, usage view | Policy engine, approval chains, compliance-grade audit and export, retention, DLP |
| Self-hosting, private and local models, air-gapped installation | High availability, backup and disaster recovery, enterprise admin console |
| Public API and embed SDK | Advanced isolation tiers, dedicated worker pools, cost allocation and billing |

The open-source core has no artificial limits and no empty placeholders for
paid features.

## What iCode Platform is not

- Not a workflow canvas where someone draws every step.
- Not a chatbot wrapper around a model.
- Not a coding-only tool.
- Not a cloud service that requires your data to leave your building.

## Status

iCode Platform is at **pre-alpha**. We are building it in order: durable agent
execution, safe isolated workspaces, private self-hosted setup, a simple web
workbench, and extension points for enterprise deployments.

The one-command self-hosted quickstart and air-gapped installation will arrive
once those foundations are in place.
