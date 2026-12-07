---
name: swarm
description: Coordinate authorized local development through LocalSwarm when the user explicitly opts in with $swarm or asks to use LocalSwarm for the task.
---

Use this workflow only for the task the user explicitly opted into. In ordinary chats the swarm stays dormant. Keep the main chat as the coordinator. Capture scope, split independent work, decide tradeoffs, and review the evidence. Delegate implementation, debugging, builds, and tests to workers and verifiers. When a worker needs a decision, answer on the board and let it continue in its own session.

For each live Codex submission, use the main chat's current model and reasoning effort in `coordinator`. When the active settings are unavailable, ask the coordinator to confirm them before delegation. Call `swarm_policy` with that coordinator to preview the routes. Existing workers resume using their saved assignments.

Give each task an ID, concrete allowed paths, a backend, a `task_level`, and one verifiable acceptance criterion. Set `routine` or `standard` for Medium, `demanding` for High, and `complex` for Extra High. Let the service prefer an available lower tier and cap effort within the coordinator budget. Use `model_tier: "coordinator"` only when the task needs the main model, or `verifier_model_tier: "coordinator"` when verification needs it. Set `model`, `reasoning_effort`, `verifier_model`, or `verifier_reasoning_effort` for specific in-budget values. Add a dependency when the later task needs the earlier task's integrated work. Submit with `swarm_plan`.

Give agents the names of their peers and ask them to route handoffs directly with `@name` or `@plan:<plan-id>` on the same board. Ask them to mention `@coordinator` only for decisions and blockers. When there is nothing for the coordinator to do, use `swarm_wait` with the last `next_seq` and optionally `plan_id`. Use compact `swarm_status` for task evidence, `swarm_members` for member state, and `board_read` for targeted history. Keep routine command output in worker sessions.

Use `swarm_plan_amend` to add tasks or extend the scope of a future attempt. Use `swarm_resume` only after choosing recovery and previewing the current chat budget. Use `swarm_cancel` to stop unintegrated work while retaining its evidence. Disjoint stale candidates are prepared and independently reviewed on the new base. `swarm_merge` previews the exact current candidate for the terminal operator to approve and integrate.
