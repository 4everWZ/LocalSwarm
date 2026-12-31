# Codex Mission Control Work Plan

- **Goal:** LocalSwarm resumes and steers its explicitly owned Codex coordinator on genuine task events, preserves its durable Git/task protocol, and offers a live, usable workbench.
- **Primary contracts:** [DESIGN](../../DESIGN.md), [README](../../README.md), [Codex App Server](https://learn.chatgpt.com/docs/app-server).
- **Baseline:** `9d1aa6d1abc8f5324fcbaa0c38f50f99820adaeb`. Codex only; preserve CLI/MCP, loopback-only authority, terminal approval and independent verifier. Work started 2027-01-01.

## Work

| Task | Done when | Independent owner |
|---|---|---|
| Codex native adapter | Explicit owned thread/turn start, resume, steer, interrupt, normalized events and actual usage receipts work on the installed app-server; CLI fallback preserved. | App Server: runner.py, new adapter |
| Durable event coordinator | Existing SQLite claim/outbox/DAG wakes bound coordinator once per eligible event; active queue/steer and restart reconcile; no idle model polling; known actual usage recorded. | engine/orchestrator/swarm/budget |
| Mission Control | Real Board, Members, Plans and Graph data are navigable in responsive workbench; live SSE, exact run/source, artifacts, blocking/approval, usage and terminal commands; actual keyboard and browser checks. | board API and browser UI |
| Integration | Independent exact combined revision, genuine Codex workers with scopes and dependency, verifier/terminal SHA approval, cancellation/restart/session recovery, event once-only and no idle model calls, actual browser and measured usage. | Root integrator and independent final review |

## Boundaries

- Reuse durable task and Git transactions, do not create a second scheduler.
- Explicitly bound LocalSwarm-owned coordinator only; no arbitrary session takeover, automatic approval/merge, or new provider.
- Browser stays read-only; existing operator terminal/MCP authority. Direct web mutation would be separate design change.
- Isolated parallel worktrees; agree shared contract before changed callers; preserve user data, no push or external actions, no new paid resources.
- At first meaningful checkpoint yield a worker when needed for Galway research.

## Blockers

- Validate installed app-server features/notifications against actual CLI and same-revision tests.
- Integrated actual release qualification awaits implementation.

