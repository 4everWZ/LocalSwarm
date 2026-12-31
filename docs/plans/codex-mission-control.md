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

## Actual integration acceptance

Integrated the three independent candidates into the dedicated branch (merge `6685841`); all existing Git and owner/browser authority boundaries remain in place.

| Qualification | Observed result |
|---|---|
| Full deterministic regressions | 82/82 passed with the installed Windows Git and a short process-scoped TEMP/TMP (305.27 s). The original long Windows temporary path reproduced the existing Git `$GIT_DIR too big` problem; a short isolated path resolves it without changing global Git settings. |
| Managed event scheduler and restart | Actual SQLite, real disposable Git worktrees and pinned independent verifier. No wake when a report has arrived but verifier remains active; wake after actual pass. Actual child process interruption retains the owned session, cursor and interrupted receipt; explicit resume does not replay the previous claim. Accepted steer does not replay; uncertain delivery blocks. |
| Native integrated Codex runtime | Installed 0.174 CLI, native MXC and actual service `--codex-app-server`; real `gpt-6.2-sol` low produced two completed owned turns, same session/distinct turns, actual MCP board receipts, idempotent start. Actual cancellation of an isolated mock worker wakes its coordinator once; no additional idle turn; target Git unchanged. Observed first input 66,276 (59,384 cached), output 126, 14.82 s; second input 53,342 (52,602 cached), output 104, 13.57 s. Unknown fixture worker usage stays unknown. |
| Actual accounting correction | Native trace showed the scheduler's normal `waiting` receipt could overwrite the provider's earlier `completed` status. Isolated ledger projection corrected to retain the actual provider callback; affected App Server, managed coordinator and Board suites 17/17 passed. The raw native receipt is retained unchanged, from before this metadata correction; the native model execution and token figures are not repackaged as new runs. |
| Native writing plan | Actual Sol-low isolated implementation plus independent pinned native verifier, one attempt each and zero coordinator turns. Worker wrote exact UTF-8 proof bytes through a scoped task and service checkpoint; verifier passed the exact clean revision; the owner key was rejected for terminal integration, then the authorized disposable operator integrated the exact revision/base. Final target clean and only proof.txt changed. Both provider statuses now preserved as completed; actual worker input 99,697 (92,614 cached), output 717, 29.46 s; verifier input 84,626 (77,236 cached), output 866, 31.88 s. |
| Mission Control | Real Edge, actual loopback HTTP, SQLite, SSE and real Git dependency/integration fixture, including keyboard access, 1440 px desktop and 390 px mobile, actual persisted controlled measured/unknown token counters, plan isolation, and browser action denial/terminal exact-SHA integration. 1/1 passed (28.07 s). The visual fixture's token values are controlled test receipts; native provider usage is separately observed above. Rendered screenshots inspected. |

Independent native verifier same-session read-only and exact active interrupt were previously tested by the App Server workstream. The bounded combined managed flow and separate one-task native writing-plan run cover the actual provider entrypoints; the multi-task dependency and re-verification tests additionally exercise the real Git/SQLite protocol with controlled model receipts. No model-written multi-task benchmark or production deployment is claimed.

Private actual acceptance evidence (not included in public Git): `.local/evidence/mission-control/` with `native-coordinator-receipt.json`, `native-writing-plan-receipt.json`, `mission-desktop.png`, `mission-mobile.png`. Reproduction entrypoints: `tests/verify_mission_control.py` (existing optional Playwright/Edge) and `tests/verify_native_coordinator.py` (explicit real model access required). The first native smoke successfully posted its start marker but a wrong test-only member summary field aborted before its second turn; the corrected bounded run above completed. No final evidence is synthesized from that interrupted smoke.

## Release conclusion

The original scoped acceptance is complete. The accepted integrated candidate may fast-forward the unchanged local main from baseline `9d1aa6d` only when the final working tree is clean. The human-authorized operator terminal boundary remains enforced. No public push, installation or production action is part of this delivery. The acceptance evidence here is retained for the implementation and future regression reference.
