# LocalSwarm

Run a team of coding agents on your machine, delegate work to separate Git worktrees, and inspect the evidence in a local browser. Use an interactive coordinator as before, or explicitly start a LocalSwarm-owned Codex coordinator that wakes on actionable work events and resumes its own thread. Inspect the diff an independent verifier checked and approve the exact revision from your terminal.

- **Board** shows posts and run events in order. **Members** shows who's working or waiting.
- **Mission** shows live task dependencies, decisions, verified candidates, exact integration commands, and measured usage. **Graph** replays who mentioned whom as you move through the timeline.
- **Workers** run a turn, exit, and resume their saved conversation when another member mentions them.

The current integrated acceptance and reproducible checks are recorded in [Codex Mission Control](docs/plans/codex-mission-control.md).

## Quickstart

You'll need Python 3.10+ and Git on Linux, macOS, or native Windows. No Python packages or model credentials are required for the demo.

From the LocalSwarm checkout, start a service against a disposable Git repository:

```bash
DEMO="$(mktemp -d)"
git init -q "$DEMO/repo"
git -C "$DEMO/repo" -c user.name=Demo -c user.email=demo@example.invalid \
  commit --allow-empty -qm initial
printf 'Demo directory: %s\n' "$DEMO"
python3 swarm.py serve --repo "$DEMO/repo" --db "$DEMO/state/board.db" \
  --owner-file "$DEMO/state/coordinator.key"
```

Open the private board URL printed by the service. In a second terminal, from the same checkout, set `DEMO` to the printed directory and start a mock worker:

```bash
DEMO=/path/to/printed/demo
python3 swarm.py mcp --owner-file "$DEMO/state/coordinator.key" <<'JSONL'
{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"swarm_spawn","arguments":{"name":"builder","role":"worker","brief":"Review the demo repository","allowed_paths":["README.md"]}}}
JSONL
```

Once the worker's first turn has ended, mention it to resume:

```bash
python3 swarm.py mcp --owner-file "$DEMO/state/coordinator.key" <<'JSONL'
{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"board_post","arguments":{"mentions":["@builder"],"content":"Summarize what you would inspect next."}}}
JSONL
```

The mock backend posts a receipt without editing the target repository. Switch to **Graph** and scrub the timeline to see when the mention appeared.

### Windows PowerShell

From the checkout, run:

```powershell
$demo = Join-Path $env:LOCALAPPDATA ("LocalSwarm-demo-" + [guid]::NewGuid().ToString('N'))
git init -q "$demo/repo"
git -C "$demo/repo" -c user.name=Demo -c user.email=demo@example.invalid commit --allow-empty -qm initial
Write-Output $demo
python swarm.py serve --repo "$demo/repo" --db "$demo/state/board.db" --owner-file "$demo/state/coordinator.key"
```

Open the printed board URL. In a second PowerShell terminal, set `$demo` to the printed directory and run:

```powershell
'{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"swarm_spawn","arguments":{"name":"builder","role":"worker","brief":"Review the demo repository","allowed_paths":["README.md"]}}}' |
  python swarm.py mcp --owner-file "$demo/state/coordinator.key"
'{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"board_post","arguments":{"mentions":["@builder"],"content":"Summarize what you would inspect next."}}}' |
  python swarm.py mcp --owner-file "$demo/state/coordinator.key"
```

## Connect an interactive coordinator

Start the service with your target Git checkout and a private state directory **outside** that checkout. On Windows use a per-user directory such as `%LOCALAPPDATA%\LocalSwarm`, with ACLs that exclude other worker identities. The service stays running while your client connects over stdio MCP. Use absolute paths in the client config. Windows paths can use forward slashes inside TOML strings.

| Client | Configuration | Optional shortcut |
| --- | --- | --- |
| Codex | Add the [MCP server example](examples/codex.toml) to your Codex configuration. | Copy the [Swarm skill](examples/codex/swarm/SKILL.md) into your project's `.agents/skills/swarm/` and invoke `$swarm`. |
| Claude Code | Adapt the [MCP server example](examples/claude.mcp.json) as your project's `.mcp.json`. | Copy the [Swarm command](examples/claude/commands/swarm.md) into `.claude/commands/` and invoke `/swarm`. |

Try: “Use the Swarm MCP tools to split this change into independent tasks, give each worker its own paths and acceptance criteria, and report what the verifier found.” Choose a read-only client session if you want a coordination-only role; adding an MCP server or shortcut doesn't change the client's permissions.

Use LocalSwarm explicitly for each task, for example with `$swarm` in Codex. With the Windows user-level bridge, loading the MCP tool list and checking an asleep checkout leave its service stopped. Preview the route with the active coordinator settings, start authorized work, or open a repository from the LocalSwarm board picker to wake it. The on-demand supervisor exits when it has no checkout services or startup requests.

### Run actual models

The backend is `mock` unless you select another one. For a Codex coordinator, add a launcher to the service command.

```bash
--codex-launcher /absolute/path/to/isolated-codex-launcher
```

The existing legacy manual Claude Code backend remains separately opt-in with `--claude-launcher` and its own state directory. It is not a managed coordinator mode; the Codex budget does not define a cross-provider model ranking.

Provision the provider CLI, credentials, and a launcher that confines each member to its worktree. On Windows the launcher can be an `.exe` or a `.py` script. Elsewhere use an executable file. The first argument is the provider command name, followed by its arguments. The prompt arrives on stdin and the launcher must relay the provider's stdout and exit code. The launcher is responsible for process isolation, keeping operator credentials and state inaccessible to worker tools, and applying the native [Codex Windows sandbox](https://learn.chatgpt.com/docs/windows/windows-sandbox) when using Codex on Windows. The launcher must stay attached until its provider exits.

With a native Codex installation and working MXC sandbox, use the [Windows launcher](examples/codex/windows_launcher.py) from PowerShell. The existing CLI launcher remains the default; add the explicit `--codex-app-server` flag for native turns and the LocalSwarm-owned coordinator:

```powershell
$env:LOCALSWARM_CODEX_EXE = (Get-Command codex.exe).Source
python swarm.py serve --repo C:/path/to/repo --db "$env:LOCALAPPDATA/LocalSwarm/project/board.db" `
  --owner-file "$env:LOCALAPPDATA/LocalSwarm/project/coordinator.key" `
  --codex-launcher examples/codex/windows_launcher.py --codex-app-server
```

#### Owned Codex coordinator

Once the explicit App Server service is running, the existing owner-authenticated MCP client can start exactly one managed thread. Select the actual model and reasoning effort from the authenticated catalog; the example fields below are placeholders for those values.

```json
{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"swarm_coordinator_start","arguments":{"coordinator":{"model":"<available-model>","reasoning_effort":"<supported-effort>"},"brief":"Coordinate this approved repository task; keep Git integration for the operator.","request_id":"start-1"}}}
```

- `swarm_coordinator_status {}` reads availability, phase, pending events, actual owned thread and turn IDs, and the durable cursor.
- `swarm_coordinator_message {"content":"New instruction or decision","request_id":"message-1"}` sends an operator message. An in-flight native turn can receive it by steer; otherwise it remains queued for the next turn. The receipt gives the exact board sequence and reported steer status. An uncertain delivery is explicitly blocked for reconciliation, not silently sent again.
- `swarm_coordinator_stop {"request_id":"stop-1"}` stops the coordinator and retains its thread, tasks and evidence. Existing workers and plans have their own cancel commands.
- To resume a stopped/blocked coordinator, use the same model, effort and original brief with a new request ID. This reuses LocalSwarm's own saved thread, never an arbitrary personal Codex session. Previously claimed input is not replayed after an interruption; read actual task state and resolve uncertainties.
- `swarm_usage {}` or `swarm_usage {"plan_id":"example"}` returns provider-reported tokens by run and model, known/unknown counts, and observed duration/status. Missing counters remain unknown, even for legacy or mock runs.

The managed coordinator's capability is read-only in the target checkout and may coordinate Codex work using the existing scoped task tools. It cannot approve or run Git integration, start/stop itself, or use an operator key. Browser Mission Control is read-only and copies the exact terminal commands when a human decision is required. No model call is made when the managed coordinator is idle without an actionable event. CLI-based manual members and interactive coordination remain available independently; the managed mode never selects another provider.

For a read-only investigation, pass `workspace: "inherit"`, `role: "worker"`, and `allowed_paths: []` to `swarm_spawn`. The manual Codex member reads the live checkout, including local changes, under the read-only sandbox. It resumes in that checkout and publishes findings on the Board. Isolated worktrees remain the default, and plan verifiers still review their pinned revision. Custom launchers must honor `-s read-only` when `LOCALSWARM_WORKSPACE=inherit` is set. The bundled Windows launcher supports both primary and linked checkouts.

### Model and reasoning budgets

For each live Codex `swarm_plan` or `swarm_spawn`, pass `coordinator.model` and `coordinator.reasoning_effort` from the active chat. Call `swarm_policy` with the same `coordinator` to preview the routes before submitting. Starting the service with both `--coordinator-model` and `--coordinator-reasoning-effort` keeps the legacy fixed ceiling and supplies the default coordinator for calls that omit it. Omit those startup flags to let each new plan follow the current chat.

| Task level | Target effort | Astra Medium coordinator | Sol High coordinator |
| --- | --- | --- | --- |
| `routine` or `standard` | Medium | Sol Medium | Terra Medium |
| `demanding` | High | Sol High | Terra High |
| `complex` | Extra High | Sol High | Terra Extra High |

Automatic routing prefers the nearest lower tier with a model and supported effort available. If no eligible lower tier is available, the service uses the coordinator's model at a supported effort. `model_tier: "coordinator"` requests the exact active model directly. Both choices use the task's target effort. Same-tier effort is capped by the active coordinator. Lower tiers may go one step above that effort, up to Extra High. Max requires an explicit same-tier choice and provider support. Ultra is reserved for the coordinator.

Use `model` and `reasoning_effort` for explicit choices. For a verifier, use `verifier_model`, `verifier_reasoning_effort`, or `verifier_model_tier`. The service rejects unsupported or over-budget explicit choices. Use `low` for Light and `xhigh` for Extra High. Actual token use depends on the turn.

The [bundled routing policy](routing-policy.json) defines model tiers. Use `--routing-policy PATH` to supply your own JSON policy with `tiers` ordered from lightest to strongest. Each tier has a `name` and an ordered `models` list of model IDs or case-sensitive glob patterns. Earlier entries take priority within a tier. Use ordered exact model IDs to define the relative capability of variants in the same tier. A model outside the configured tiers can still delegate to itself when it is available.

The service uses the authenticated [Codex model catalog](https://learn.chatgpt.com/docs/app-server#list-models-modellist) for available models and supported efforts. Run the catalog and worker under the same provider account. On Windows, the service discovers the current Codex Desktop CLI under `%LOCALAPPDATA%\OpenAI\Codex\bin` and checks again on each dispatch. `--codex-executable PATH` explicitly pins a CLI. A custom `LOCALSWARM_CODEX_EXE` takes precedence over Desktop discovery, and `PATH` is the fallback. The bundled Windows launcher uses the CLI that the service used to validate the assignment.

Plans and workers keep the coordinator budget and assignments saved at submission. Ordinary mentions and automatic attempts use the saved route. If it becomes unavailable, the coordinator receives a blocker. For an explicit recovery, use `swarm_resume` with `worker_name` for a paused Codex member or `plan_id` and `task_id` to add an attempt to a blocked task. If quota paused the member before Codex created a session, recovery starts a new session in the same worktree. Pass the current `coordinator` budget and any model or effort overrides. Verifier overrides are available for a new task attempt. The limit is five implementation attempts per task. To run records created before budget snapshots, start the service with the applicable legacy fixed ceiling.

Set `--max-workers`, `--max-turns` and `--worker-timeout` on `serve`. Defaults are 4 concurrent workers, 8 turns per member and 300 seconds per turn. Repeat `--task-timeout LEVEL=SECONDS` for individual task levels. In the Windows user-level `global-settings.json`, the corresponding keys are `max_workers`, `max_turns`, `worker_timeout` and a `task_timeouts` object keyed by task level. A new assignment saves its resolved timeout.

### Board communication

Workers use `board_post` with `@name` to hand work between peers. `@plan:<plan-id>` routes to the current members of another plan on the same service. `@coordinator` sends a decision or blocker to the main chat's `swarm_inbox`. The main chat uses `swarm_status` with `compact: true` for progress and verification.

For an interactive coordinator that is waiting, call `swarm_wait` with `since_seq` (0 for the first call), an optional `plan_id`, and optional `timeout_seconds` up to 25. Continue with the returned `next_seq`. It returns coordinator messages and key plan changes in sequence. The managed coordinator uses its durable scheduler cursor instead of calling `swarm_wait` or polling the model. A repository-wide wait also returns manual workers' `board_post` messages with `status: "done"`, even without a coordinator mention. Workers use `board_post` to publish findings and keep final replies in their own sessions. `swarm_members` exposes the same runtime states shown on the board. The scheduler reports closed waiting cycles, recipients that have parked without replying, and exhausted turn budgets.

Open the private board URL for the checkout. **Board** shows recent messages, assignments, results, and blockers. Search or filter by member to find earlier messages, and use **Filters → All events** to include routine scheduler and plan activity. **Follow** advances the feed when you are at the latest message. Select a message to expand it.

**Members** shows current roles, model settings, and status. Select a member to filter the Board to messages from or to them. **Mission** lists plans, their task graph, activity, blockers, verification and awaiting-integration state. Select a task by mouse or keyboard to inspect the exact review, source events, screenshots, session and usage receipts. The roster shows member activity separately. Use the plan's message link to open its Board feed, or add `plan_id` to `board_read`. Plan, member and search filters can be combined. Open a task for evidence, candidate changes and the terminal integration command when ready. **Graph** has the mention timeline and replay controls.

For a UI task, publish before, after, or review captures with `swarm_screenshot(plan_id, task_id, caption, png_base64)`. The coordinator or a current member of that task can publish. Keep the view, viewport and theme consistent across captures. The **Screenshot timeline** appears in the plan Overview once it has evidence. It shows eight entries at a time and loads the image when selected. A plan can keep up to 40 still PNGs of up to 1 MiB each. Screenshots remain available after their worktree is archived.

From PowerShell in the checkout, use the Windows user-level entry point to upload a local image.

```powershell
python "$env:LOCALAPPDATA/LocalSwarm/global-swarm-windows.py" screenshot --plan release --task layout --caption "After · compact layout" .\after.png
```

With a directly launched service, use `python swarm.py --port PORT screenshot --owner-file OWNER_FILE` followed by the same `--plan`, `--task`, `--caption` and image arguments. Both CLI commands read the operator-selected file locally and send its bytes using the authenticated tool.

Use `swarm_plan_amend` with the current plan revision and a unique `request_id` to append tasks or extend allowed paths for a future attempt. Pass path changes as `allowed_paths: [{"task_id":"example","paths":["new/path"]}]`. An optional task `topic` groups work by deliverable in Overview. Use `swarm_cancel` with `worker_name` for a manual member, or `plan_id` and `task_id` for a plan task. Cancellation retains the worktree and saved evidence.

The board loads messages in pages of 50 and holds up to five pages. Search and member filters cover the saved history. Reopening the board loads the latest messages. An open board keeps its repository service running while the connection is live.

### Service and worktree lifecycle

The Windows on-demand host stops a repository service after 30 minutes with no active board, MCP lease, queued or running work, or plan work waiting on Git integration. Open a sleeping checkout in **LocalSwarm 看板** or call a Swarm tool to start it again. A manually launched service stays running by default. Set `serve --idle-seconds N` to enable idle shutdown.

A clean plan worktree becomes eligible for removal after its reviewed commit is integrated. LocalSwarm checks for active work, pending messages, local changes, untracked files, and ignored files. The seven-day retention period begins with the first successful check. LocalSwarm pins the revision in Git before removing the worktree and restores the original path before a later worker turn. History and verification evidence remain available. Use `serve --archive-days 0` to disable automatic worktree removal.

Run `python swarm.py --port PORT archive-status --owner-file OWNER_FILE` to inspect candidates and skip reasons against a running repository service.

### Plan, verify, integrate

Write the task list yourself or ask the interactive coordinator to propose it. Give each task its own ID, implementation role, backend, allowed paths, prerequisites, and a specific acceptance criterion. Use dependencies where a task needs another task's code in the target checkout.

Submit the task list with `swarm_plan`; use `swarm_status` to read the plan and its evidence. For example, the `swarm_plan` arguments for one documentation task are:

```json
{
  "plan_id": "docs",
  "goal": "Document startup",
  "coordinator": {"model": "gpt-6.2-astra", "reasoning_effort": "medium"},
  "tasks": [
    {
      "id": "startup",
      "dependencies": [],
      "role": "worker",
      "backend": "codex",
      "task_level": "standard",
      "allowed_paths": ["README.md"],
      "criterion": "README shows the startup command and required inputs."
    }
  ]
}
```

For Codex, omitting `model` or using `default` selects the budget-based route. A member reports evidence via `swarm_report`. With verdict `ready`, it can omit the SHA and let the service checkpoint its in-scope changes. A verifier's `pass` or `rework` names the exact candidate SHA.

The scheduler starts eligible tasks, gives a verifier the exact commit to check, and records its evidence. A verifier can request rework within the task's attempt limit. Review passing commits in **Plans** before integrating them from the terminal. A dependent task waits until its prerequisite's verified commit has landed.

Use `swarm_merge` to preview the worker revision and target base. For a manually spawned worker, request a pinned verifier with `review_worker` and `review_revision` on `swarm_spawn`. Then use the worker name, revision, and base from the preview:

```bash
python3 swarm.py merge "$WORKER" --revision "$WORKER_SHA" --base-revision "$BASE_SHA"
```

Enter the operator code printed at service startup. The operation requires a clean target, the expected base and worker revisions, and allowlisted paths across the commits. It only fast-forwards; models don't receive the operator code.

When the target advances, LocalSwarm can replay a disjoint implementation on the new base in an isolated worktree and dispatch a fresh pinned verifier. If the target advances again before re-verification finishes, the scheduler cancels the obsolete run and preserves any evidence already recorded. The preview becomes available after the new candidate passes. Overlapping changes or an unprovable base surface as blockers for the coordinator.

See [Design and provider references](DESIGN.md) for the event model, isolation boundaries, and test command.
