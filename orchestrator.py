"""Deterministic DAG driver for bounded, operator-approved local coding work."""
from __future__ import annotations

from collections import OrderedDict
from contextlib import contextmanager
import hashlib
import json
import re
import sqlite3
import threading

from integration import Integration


class Orchestrator:
    """Own a plan store beside Engine; serialize with Engine tick at service level."""

    def __init__(self, db_path, engine):
        self.engine = engine
        self.integration = Integration(engine)
        self._lock = threading.RLock()
        self._head = None
        self._ancestry = OrderedDict()
        self._git_view_depth = 0
        self._db = sqlite3.connect(db_path, isolation_level=None, check_same_thread=False)
        self._db.row_factory = sqlite3.Row
        self._db.executescript("""
            PRAGMA journal_mode=WAL;
            PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS plans(
                plan_id TEXT PRIMARY KEY, goal TEXT NOT NULL, definition TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS tasks(
                plan_id TEXT NOT NULL, id TEXT NOT NULL, status TEXT NOT NULL,
                attempt INTEGER NOT NULL, revision TEXT, evidence TEXT,
                ready_evidence TEXT, report_verdict TEXT, report_evidence TEXT,
                PRIMARY KEY(plan_id,id)
            );
            CREATE TABLE IF NOT EXISTS reports(
                plan_id TEXT NOT NULL, id TEXT NOT NULL, attempt INTEGER NOT NULL,
                actor TEXT NOT NULL, revision TEXT NOT NULL, verdict TEXT NOT NULL,
                evidence TEXT NOT NULL, PRIMARY KEY(plan_id,id,attempt,actor)
            );
            CREATE TABLE IF NOT EXISTS candidates(
                generation INTEGER PRIMARY KEY AUTOINCREMENT,
                plan_id TEXT NOT NULL, task_id TEXT NOT NULL, attempt INTEGER NOT NULL,
                source TEXT NOT NULL, source_base TEXT NOT NULL, base TEXT NOT NULL,
                ref TEXT NOT NULL UNIQUE, actor TEXT, revision TEXT, error TEXT,
                UNIQUE(plan_id,task_id,attempt,source,base)
            );
            CREATE TABLE IF NOT EXISTS amendments(
                plan_id TEXT NOT NULL, request_id TEXT NOT NULL, payload TEXT NOT NULL,
                revision INTEGER NOT NULL, PRIMARY KEY(plan_id,request_id)
            );
            CREATE TABLE IF NOT EXISTS outbox(
                id INTEGER PRIMARY KEY AUTOINCREMENT, plan_id TEXT NOT NULL, task_id TEXT,
                content TEXT NOT NULL, status TEXT NOT NULL
            );
        """)
        self._migrate("plans", {"coordinator": "TEXT", "request": "TEXT",
                                "revision_no": "INTEGER NOT NULL DEFAULT 1"})
        self._migrate("tasks", {"source_revision": "TEXT", "source_base": "TEXT",
                               "review_generation": "INTEGER NOT NULL DEFAULT 0",
                               "integrated_revision": "TEXT", "coordinator": "TEXT",
                               "blocked_from": "TEXT", "approved_base": "TEXT",
                               "cancel_complete": "INTEGER NOT NULL DEFAULT 0",
                               "blocked_at": "INTEGER"})
        self._migrate("amendments", {"response": "TEXT"})
        self._migrate("candidates", {"previous_actors": "TEXT NOT NULL DEFAULT '[]'"})
        # Existing plans predate explicit plan membership on members.
        self._associate_legacy_members()
        self._clean_candidate_scratch()

    def _migrate(self, table, fields):
        columns = {row["name"] for row in self._db.execute(f"PRAGMA table_info({table})")}
        for column, type_ in fields.items():
            if column not in columns:
                self._db.execute(f"ALTER TABLE {table} ADD COLUMN {column} {type_}")

    def _associate_legacy_members(self):
        mapping = {}
        rows = self._db.execute("SELECT plan_id,id,attempt FROM tasks").fetchall()
        for row in rows:
            for attempt in range(1, row["attempt"] + 1):
                for name in self._names(row["plan_id"], row["id"], attempt):
                    mapping[name] = row["plan_id"]
        for row in self._db.execute("SELECT plan_id,actor,previous_actors FROM candidates WHERE actor IS NOT NULL"):
            for actor in (row["actor"], *json.loads(row["previous_actors"])):
                mapping[actor] = row["plan_id"]
        if mapping:
            self.engine.associate_members(mapping)
        self.engine.associate_legacy_plans({row["plan_id"] for row in rows},
                                           {(row["plan_id"], row["id"]) for row in rows})

    def _clean_candidate_scratch(self):
        for (reference,) in self._db.execute("SELECT ref FROM candidates WHERE revision IS NULL"):
            try:
                self.integration.clean_scratch(reference)
            except (RuntimeError, ValueError, OSError):
                # Retain unexpectedly occupied locations. A later attempt
                # to use that job can show the concrete error on its task.
                continue

    @contextmanager
    def _transaction(self):
        self._db.execute("BEGIN IMMEDIATE")
        try:
            yield
            self._db.commit()
        except BaseException:
            self._db.rollback()
            raise

    @contextmanager
    def _write(self):
        if self._db.in_transaction:
            yield
        else:
            with self._transaction():
                yield

    def _event(self, plan_id, task_id, content, status):
        self._db.execute("INSERT INTO outbox(plan_id,task_id,content,status) VALUES(?,?,?,?)",
                         (plan_id, task_id, content, status))

    def outbox(self):
        with self._lock:
            rows = self._db.execute("SELECT * FROM outbox ORDER BY id LIMIT 100").fetchall()
            return [{"key": f"plan-event:{row['id']}", **{key: row[key] for key in
                     ("plan_id", "task_id", "content", "status")}} for row in rows]

    def ack_outbox(self, keys):
        with self._lock, self._transaction():
            self._db.executemany("DELETE FROM outbox WHERE id=?",
                                 [(int(key.removeprefix("plan-event:")),) for key in keys])

    @staticmethod
    def _id(s):
        return isinstance(s, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}", s)

    @classmethod
    def _validate(cls, tasks):
        if not isinstance(tasks, list) or not 1 <= len(tasks) <= 64:
            raise ValueError("plan requires 1–64 tasks")
        required = {"id", "dependencies", "role", "backend", "model", "allowed_paths", "criterion"}
        optional = {"max_attempts", "verifier_backend", "verifier_model", "task_level",
                    "reasoning_effort", "verifier_reasoning_effort", "model_tier", "verifier_model_tier",
                    "timeout", "topic"}
        spec = {}
        for item in tasks:
            if not isinstance(item, dict) or not required <= item.keys() or item.keys() - required - optional:
                raise ValueError("invalid task keys")
            t = dict(item)
            task_id = t["id"]
            if not cls._id(task_id) or task_id in spec:
                raise ValueError("invalid or duplicate task ID")
            for field in ("role", "backend", "model", "criterion"):
                if not isinstance(t[field], str) or not t[field].strip() or len(t[field]) > 8192:
                    raise ValueError(f"invalid {field}")
            if t["role"].lower() in ("coordinator", "operator", "verifier"):
                raise ValueError("reserved implementation role")
            ds = t["dependencies"]
            if not isinstance(ds, list) or any(not cls._id(d) for d in ds) or len(set(ds)) != len(ds):
                raise ValueError("invalid dependencies")
            paths = t["allowed_paths"]
            if not isinstance(paths, list) or not paths or any(
                not isinstance(path, str) or not path or path.startswith("/") or "\\" in path
                or any(p.lower() in ("", ".", "..", ".git") for p in path.rstrip("/").split("/"))
                for path in paths
            ):
                raise ValueError("invalid allowed paths")
            n = t.setdefault("max_attempts", 2)
            if type(n) is not int or not 1 <= n <= 5:
                raise ValueError("max_attempts must be 1–5")
            if "topic" in t and (not isinstance(t["topic"], str) or not t["topic"].strip()
                                 or len(t["topic"]) > 128):
                raise ValueError("topic must be a nonempty label of at most 128 characters")
            for target in ("backend", "model"):
                value = t.setdefault("verifier_" + target, t[target])
                if not isinstance(value, str) or not value.strip() or len(value) > 8192:
                    raise ValueError("invalid verifier settings")
            t["dependencies"] = sorted(ds)
            t["allowed_paths"] = sorted(set(paths))
            spec[task_id] = t
        if any(d not in spec for t in spec.values() for d in t["dependencies"]):
            raise ValueError("unknown dependency")
        resolved, order = set(), []
        while len(resolved) < len(spec):
            batch = [k for k in sorted(spec) if k not in resolved and set(spec[k]["dependencies"]) <= resolved]
            if not batch:
                raise ValueError("plan dependencies contain a cycle")
            order.extend(spec[k] for k in batch)
            resolved.update(batch)
        return order

    def replay(self, plan_id, goal, request, coordinator):
        with self._lock:
            row = self._db.execute("SELECT goal, request, coordinator FROM plans WHERE plan_id=?", (plan_id,)).fetchone()
            if row is None or row["request"] is None:
                return None
            if (row["goal"], json.loads(row["request"]), json.loads(row["coordinator"] or "null")) != (goal, request, coordinator):
                raise ValueError("plan already exists with a different definition")
            return self.summary(plan_id)

    def create(self, plan_id, tasks, goal="", *, coordinator=None, request=None):
        if not self._id(plan_id) or not isinstance(goal, str) or len(goal) > 8192:
            raise ValueError("invalid plan ID or goal")
        spec = self._validate(tasks)
        definition = json.dumps(spec, sort_keys=True)
        with self._lock, self._transaction():
            existing = self._db.execute("SELECT goal,definition FROM plans WHERE plan_id=?", (plan_id,)).fetchone()
            if existing:
                if (existing["goal"], existing["definition"]) != (goal, definition):
                    raise ValueError("plan already exists with a different definition")
            else:
                self._db.execute("INSERT INTO plans (plan_id, goal, definition, coordinator, request) VALUES(?,?,?,?,?)",
                                 (plan_id, goal, definition, json.dumps(coordinator) if coordinator is not None else None,
                                  json.dumps(request) if request is not None else None))
                self._db.executemany("INSERT INTO tasks(plan_id,id,status,attempt) VALUES(?,?,'pending',1)",
                                     [(plan_id, t["id"]) for t in spec])
                self._event(plan_id, None, f"Plan {plan_id} submitted", "plan_submitted")
            return self.summary(plan_id)

    @staticmethod
    def _amendment_payload(expected_revision, request):
        return json.dumps([expected_revision, request], sort_keys=True, ensure_ascii=False)

    def replay_amendment(self, plan_id, expected_revision, request_id, request):
        if not self._id(request_id):
            raise ValueError("invalid amendment request ID")
        with self._lock:
            prior = self._db.execute("SELECT payload,response FROM amendments WHERE plan_id=? AND request_id=?",
                                     (plan_id, request_id)).fetchone()
            if prior is None:
                return None
            if prior["payload"] != self._amendment_payload(expected_revision, request):
                raise ValueError("amendment request ID already used for a different change")
            return json.loads(prior["response"])

    def amend(self, plan_id, expected_revision, request_id, tasks, allowed_paths, coordinator, request=None):
        if request is None:
            request = {"tasks": tasks, "allowed_paths": allowed_paths, "coordinator": coordinator}
        if not tasks and not allowed_paths:
            raise ValueError("amendment must add tasks or allowed paths")
        with self.git_view(), self._transaction():
            prior = self.replay_amendment(plan_id, expected_revision, request_id, request)
            if prior is not None:
                return prior
            plan, spec, rows = self._plan(plan_id)
            if plan["revision_no"] != expected_revision:
                raise ValueError(f"plan revision changed; current revision is {plan['revision_no']}")
            for t in spec:
                if t["id"] not in allowed_paths:
                    continue
                row = rows[t["id"]]
                worker, verifier = self._actors(row)
                dispatched = any(member["name"] in (worker, verifier) for member in self.engine.members())
                if row["status"] not in ("pending", "blocked") or (row["status"] == "pending" and dispatched):
                    raise ValueError(f"task {t['id']} is already dispatched")
                additions = allowed_paths[t["id"]]
                if not isinstance(additions, list) or not additions:
                    raise ValueError("allowed_paths amendment requires nonempty path lists")
                t["allowed_paths"] += additions
            if set(allowed_paths) - set(rows):
                raise ValueError("unknown task in allowed_paths amendment")
            validated = self._validate(spec + tasks)
            revision = expected_revision + 1
            self._db.execute("UPDATE plans SET definition=?,revision_no=? WHERE plan_id=?",
                             (json.dumps(validated, sort_keys=True), revision, plan_id))
            new_budget = json.dumps(coordinator) if coordinator is not None else None
            self._db.executemany("""
                INSERT INTO tasks(plan_id,id,status,attempt,coordinator) VALUES(?,?,'pending',1,?)
            """, [(plan_id, t["id"], new_budget) for t in tasks])
            self._event(plan_id, None, f"Plan {plan_id} amended to revision {revision}", "plan_amended")
            response = self.summary(plan_id)
            self._db.execute("INSERT INTO amendments(plan_id,request_id,payload,revision,response) VALUES(?,?,?,?,?)",
                             (plan_id, request_id, self._amendment_payload(expected_revision, request), revision,
                              json.dumps(response)))
            return response

    def _stop_canceled(self, row, members):
        if row["cancel_complete"]:
            return
        names = {n for attempt in range(1, row["attempt"] + 1)
                 for n in self._names(row["plan_id"], row["id"], attempt)}
        names.update(actor for (actor,) in self._db.execute("""
            SELECT actor FROM candidates WHERE plan_id=? AND task_id=? AND actor IS NOT NULL
        """, (row["plan_id"], row["id"])))
        for name in sorted(names & members.keys()):
            if not self.engine.is_cancelled(name):
                self.engine.cancel(name)
        self._change(row, cancel_complete=1)

    def cancel(self, plan_id, task_id):
        with self.git_view():
            _, _, rows = self._plan(plan_id)
            r = rows.get(task_id)
            if r is None:
                raise ValueError("unknown task")
            if r["status"] == "passed" and self._merged(r["revision"]):
                raise ValueError("task is already integrated")
            if r["status"] != "canceled":
                self._change(r, status="canceled", evidence="Canceled by coordinator", blocked_from=r["status"])
            self._stop_canceled(r, self._member_map())
            return self.summary(plan_id)

    def retry_task(self, plan_id, task_id, routing, coordinator, *, expected_attempt=None):
        with self.git_view(), self._transaction():
            _, spec, rows = self._plan(plan_id)
            r = rows.get(task_id)
            if not r or r["status"] != "blocked":
                raise ValueError("only a blocked task can start a new attempt")
            if expected_attempt is not None and r["attempt"] != expected_attempt:
                raise ValueError("task attempt changed while preparing recovery")
            if self._prerequisite_block(r):
                raise ValueError("resolve the prerequisite first")
            if r["attempt"] >= 5:
                raise ValueError("task has reached the maximum of five attempts")
            task = next(t for t in spec if t["id"] == task_id)
            task.update(routing)
            task["max_attempts"] = max(task["max_attempts"], r["attempt"] + 1)
            self._db.execute("UPDATE plans SET definition=? WHERE plan_id=?",
                             (json.dumps(self._validate(spec), sort_keys=True), plan_id))
            self._new_attempt(r, "New attempt authorized by coordinator", coordinator=json.dumps(coordinator))
            self._event(plan_id, task_id, f"{plan_id}/{task_id}: additional attempt authorized", "resumed")
            return self.summary(plan_id)

    def _resumable(self, name):
        placement = self._locate_actor(name)
        if not placement:
            return None
        plan_id, task_id, attempt, role = placement
        row = self._db.execute("SELECT * FROM tasks WHERE plan_id=? AND id=?", (plan_id, task_id)).fetchone()
        current_actor = self._actors(row)[0 if role == "worker" else 1]
        required = "implementing" if role == "worker" else "verifying"
        if (current_actor != name or attempt != row["attempt"]
                or (row["status"] != required
                    and (row["status"] != "blocked" or row["blocked_from"] != required))):
            raise ValueError("only the current paused implementation or verifier can resume")
        return dict(row), required

    def validate_resume_member(self, name):
        with self._lock:
            return self._resumable(name)

    def resume_member(self, name):
        with self._lock, self._transaction():
            resuming = self._resumable(name)
            if resuming:
                row, required = resuming
                self._change(row, status=required, blocked_from=None, blocked_at=None, evidence=None)
                self._event(row["plan_id"], row["id"], f"{row['plan_id']}/{row['id']}: {name} resumed", "resumed")

    def _recover_blocked(self, row, t, rows):
        blocked_from = row["blocked_from"]
        if blocked_from == "pending":
            if not self._prerequisite_block(row):
                # Older versions recorded a failed spawn as a prerequisite block.
                self._change(row, blocked_from="dispatch")
            elif not any(rows[d]["status"] in ("blocked", "canceled") for d in t["dependencies"]):
                self._change(row, status="pending", evidence=None, blocked_from=None, blocked_at=None)
        elif blocked_from in ("implementing", "verifying") and row["blocked_at"] is not None:
            actor = self._actors(row)[0 if blocked_from == "implementing" else 1]
            if self.engine.resumed_after(actor, row["blocked_at"]):
                # Engine owns the durable wake and route change. Adopt it if
                # shutdown happened before the plan transaction committed.
                self.resume_member(actor)
                row.update(status=blocked_from, blocked_from=None, blocked_at=None, evidence=None)

    @staticmethod
    def _prerequisite_block(row):
        return row["blocked_from"] == "pending" and (row["evidence"] or "").startswith("Prerequisite blocked or canceled: ")

    @staticmethod
    def _names(plan_id, task_id, attempt):
        digest = hashlib.sha256(json.dumps([plan_id, task_id], separators=(",", ":")).encode()).hexdigest()[:16]
        return f"plan-{digest}-a{attempt}-worker", f"plan-{digest}-a{attempt}-verifier"

    def _candidate(self, r):
        if r["review_generation"]:
            return self._db.execute("SELECT * FROM candidates WHERE generation=?",
                                    (r["review_generation"],)).fetchone()
        return None

    def _actors(self, r):
        worker, verifier = self._names(r["plan_id"], r["id"], r["attempt"])
        candidate = self._candidate(r)
        if candidate and candidate["actor"]:
            verifier = candidate["actor"]
        return worker, verifier

    def _locate_actor(self, name):
        if not name.startswith("plan-"):
            return None
        row = self._db.execute("""SELECT plan_id,task_id,attempt FROM candidates
            WHERE actor=:name OR EXISTS (SELECT 1 FROM json_each(previous_actors) WHERE value=:name)
        """, {"name": name}).fetchone()
        if row:
            return tuple(row) + ("verifier",)
        for row in self._db.execute("SELECT plan_id,id,attempt FROM tasks"):
            for attempt in range(1, row["attempt"] + 1):
                worker, verifier = self._names(row["plan_id"], row["id"], attempt)
                if name == worker or name == verifier:
                    return row["plan_id"], row["id"], attempt, "worker" if name == worker else "verifier"
        return None

    def task_for_actor(self, name):
        with self._lock:
            placement = self._locate_actor(name)
            return placement[:2] if placement else None

    def plan_for_actor(self, name):
        task = self.task_for_actor(name)
        return task[0] if task else None

    def record_screenshot(self, plan_id, task_id, actor, caption, png):
        with self._lock:
            _, _, rows = self._plan(plan_id)
            row = rows.get(task_id)
            if row is None:
                raise ValueError("unknown task")
            if actor != "coordinator" and (row["status"] == "canceled" or actor not in self._actors(row)):
                raise PermissionError("only the current task members can publish its screenshots")
            return self.engine.record_screenshot(actor, plan_id, task_id, caption, png)

    def _plan(self, plan_id):
        plan = self._db.execute("SELECT * FROM plans WHERE plan_id=?", (plan_id,)).fetchone()
        if plan is None:
            raise ValueError("unknown plan")
        spec = json.loads(plan["definition"])
        rows = {r["id"]: dict(r) for r in self._db.execute("SELECT * FROM tasks WHERE plan_id=?", (plan_id,))}
        return plan, spec, rows

    def _member_map(self):
        return {m["name"]: m for m in self.engine.members()}

    def plan_members(self, plan_id):
        with self._lock:
            _, spec, rows = self._plan(plan_id)
            members = self._member_map()
            return [name for task in spec if rows[task["id"]]["status"] not in
                    ("pending", "blocked", "passed", "canceled", "needs_reverify")
                    for name in self._actors(rows[task["id"]]) if name in members]

    def _git(self, path, *args):
        return self.engine._git(path, *args).strip()

    def _member_head(self, member):
        self.engine.ensure_worktree(member)
        return self._git(member["repo_path"], "rev-parse", "HEAD")

    def refresh_head(self):
        with self._lock:
            try:
                head = self._git(self.engine.repo_path, "rev-parse", "HEAD")
            except (OSError, RuntimeError):
                head = None
            if head != self._head:
                self._ancestry.clear()
                self._head = head
            return head

    @contextmanager
    def git_view(self, refresh=True):
        with self._lock:
            if refresh and not self._git_view_depth:
                self.refresh_head()
            self._git_view_depth += 1
            try:
                yield
            finally:
                self._git_view_depth -= 1

    def _merged(self, revision):
        if not revision or not self._head:
            return False
        if revision in self._ancestry:
            self._ancestry.move_to_end(revision)
            return self._ancestry[revision]
        try:
            self._git(self.engine.repo_path, "merge-base", "--is-ancestor", revision, self._head)
            integrated = True
        except RuntimeError:
            integrated = False
        self._ancestry[revision] = integrated
        if len(self._ancestry) > 1024:
            self._ancestry.popitem(last=False)
        return integrated

    def depends_on_git(self):
        with self.git_view(refresh=False):
            return any(row["status"] == "pending" or not self._merged(row["revision"])
                       for row in self._db.execute("""
                           SELECT status,revision FROM tasks WHERE status IN ('pending','passed','needs_reverify')
                       """))

    def archive_candidates(self):
        with self.git_view():
            candidates = {}
            for row in self._db.execute("SELECT * FROM tasks WHERE status='passed'"):
                revision = row["revision"]
                if not self._merged(revision):
                    continue
                worker, verifier = self._actors(row)
                reports = self._db.execute(
                    """SELECT actor,verdict FROM reports
                       WHERE plan_id=? AND id=? AND attempt=? AND revision=?""",
                    (row["plan_id"], row["id"], row["attempt"], revision),
                )
                proved = {tuple(report) for report in reports}
                if {(worker, "ready"), (verifier, "pass")} <= proved:
                    candidates.update({worker: revision, verifier: revision})
                elif row["review_generation"] and (verifier, "pass") in proved:
                    # The original implementation SHA may not itself be on the
                    # target after replay. Preserve that worker's worktree.
                    candidates[verifier] = revision
            return candidates

    def summary(self, plan_id, *, compact=False):
        with self.git_view():
            plan, spec, rows = self._plan(plan_id)
            tasks = []
            merged = {}
            for t in spec:
                r = rows[t["id"]]
                worker, verifier = self._actors(r)
                candidate = self._candidate(r)
                waiting = [d for d in t["dependencies"] if not merged.get(d)]
                merged[t["id"]] = r["status"] == "passed" and self._merged(r["revision"])
                task = {**t, "status": r["status"], "attempt": r["attempt"],
                              "revision": r["revision"], "evidence": r["evidence"],
                              "worker": worker, "verifier": verifier, "waiting_on": waiting,
                              "integrated": merged[t["id"]], "review_generation": r["review_generation"],
                              "source_revision": r["source_revision"],
                              "candidate_base": candidate["base"] if candidate else r["approved_base"]}
                if compact:
                    for key in ("allowed_paths", "criterion", "dependencies", "max_attempts"):
                        task.pop(key, None)
                    if task["evidence"]:
                        task["evidence"] = task["evidence"][:1200]
                tasks.append(task)
            states = {r["status"] for r in tasks}
            if states == {"passed"}:
                state = "passed"
            elif states == {"canceled"}:
                state = "canceled"
            elif states <= {"passed", "blocked", "canceled"}:
                state = "blocked"
            elif any(t["status"] != "pending" or not t["waiting_on"] for t in tasks
                     if t["status"] not in ("passed", "blocked", "canceled")):
                state = "running"
            else:
                state = "waiting_for_integration"
            goal = plan["goal"][:600] if compact else plan["goal"]
            return {"plan_id": plan_id, "goal": goal, "status": state, "tasks": tasks,
                    "revision_no": plan["revision_no"],
                    "coordinator": json.loads(plan["coordinator"] or "null")}

    def plans(self):
        with self.git_view():
            return [self.summary(r[0]) for r in self._db.execute("SELECT plan_id FROM plans ORDER BY plan_id")]

    def review_history(self, plan_id, task_id, before=None):
        with self._lock:
            rows = self._db.execute("""
                SELECT rowid AS seq,attempt,actor,revision,verdict,evidence FROM reports
                WHERE plan_id=? AND id=? AND (? IS NULL OR rowid<?)
                ORDER BY rowid DESC LIMIT 21
            """, (plan_id, task_id, before, before)).fetchall()
            return {"reports": [dict(r) for r in rows[:20]],
                    "next_before": rows[19]["seq"] if len(rows) > 20 else None}

    def _change(self, r, **updates):
        with self._write():
            if updates.get("status") == "blocked" and r["status"] != "blocked":
                updates["blocked_at"] = self.engine.latest_seq()
            self._db.execute("UPDATE tasks SET " + ",".join(k + "=?" for k in updates) + " WHERE plan_id=? AND id=?",
                             (*updates.values(), r["plan_id"], r["id"]))
            state = updates.get("status")
            if state and (state != r["status"] or updates.get("attempt", r["attempt"]) != r["attempt"]):
                self._event(r["plan_id"], r["id"], f"{r['plan_id']}/{r['id']}: {state}", state)
            if updates.get("integrated_revision") and r["integrated_revision"] != updates["integrated_revision"]:
                self._event(r["plan_id"], r["id"], f"{r['plan_id']}/{r['id']}: integrated", "integrated")
            r.update(updates)

    def _retry(self, t, r, evidence):
        if r["attempt"] >= t["max_attempts"]:
            origin = "dispatch" if r["status"] == "pending" else r["status"]
            self._change(r, status="blocked", evidence=evidence, blocked_from=origin)
        else:
            self._new_attempt(r, evidence)

    def _new_attempt(self, r, evidence, **settings):
        self._change(r, status="pending", attempt=r["attempt"] + 1, revision=None, evidence=evidence,
                     ready_evidence=None, report_verdict=None, report_evidence=None, source_revision=None,
                     source_base=None, review_generation=0, integrated_revision=None, blocked_from=None,
                     approved_base=None, blocked_at=None, **settings)

    @staticmethod
    def _budget(plan, row):
        return json.loads(row["coordinator"] or plan["coordinator"] or "null")

    def _ready_member(self, name, members):
        if name not in members:
            raise ValueError("task actor worktree is unavailable")
        return members[name]

    def checkpoint(self, plan_id, task_id, actor, evidence):
        """Snapshot a scheduled implementation's changed, in-scope paths."""
        if not isinstance(evidence, str) or not evidence.strip() or len(evidence) > 8192:
            raise ValueError("report requires non-empty evidence")
        with self._lock:
            _, _, rows = self._plan(plan_id)
            r = rows.get(task_id)
            if not r:
                raise ValueError("unknown task")
            worker, _ = self._names(plan_id, task_id, r["attempt"])
            if actor != worker or r["status"] not in ("implementing", "ready_for_verification"):
                raise ValueError("only the scheduled implementation actor can checkpoint")
            m = self._ready_member(actor, self._member_map())
            path = m["repo_path"]
            if r["status"] == "ready_for_verification":
                return r["revision"]
            status = self.engine._git(path, "status", "--porcelain=v1", "-z", "--no-renames",
                                      "--untracked-files=all")
            changed = [row[3:] for row in status.split("\0") if row]
            if any(not self.engine._allowed(f, m["allowed_paths"]) for f in changed):
                raise ValueError("working changes outside task path scope")
            if changed:
                self._git(path, "--literal-pathspecs", "add", "-A", "--", *changed)
                staged = self.engine._git(path, "diff", "--cached", "--name-only", "-z", "--no-renames")
                if any(not self.engine._allowed(f, m["allowed_paths"]) for f in staged.split("\0") if f):
                    raise ValueError("staged changes outside task path scope")
                if staged:
                    self._git(path, "-c", "user.name=LocalSwarm", "-c", "user.email=swarm@users.noreply.github.com",
                              "commit", "--no-gpg-sign", "-m", f"LocalSwarm task {plan_id}/{task_id}")
            return self._member_head(m)

    def report(self, plan_id, task_id, actor, revision, verdict, evidence):
        """Accept an explicit report only from the service-authenticated scheduled actor."""
        if not isinstance(revision, str) or not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", revision):
            raise ValueError("report requires full immutable git revision")
        if not isinstance(evidence, str) or not evidence.strip() or len(evidence) > 8192:
            raise ValueError("report requires non-empty evidence (up to 8192 chars)")
        with self._lock, self._transaction():
            _, _, rows = self._plan(plan_id)
            if task_id not in rows:
                raise ValueError("unknown task")
            r = rows[task_id]
            if r["status"] == "canceled":
                raise ValueError("task canceled")
            worker, verifier = self._actors(r)
            prior = self._db.execute("SELECT revision,verdict,evidence FROM reports WHERE plan_id=? AND id=? AND attempt=? AND actor=?",
                                     (plan_id, task_id, r["attempt"], actor)).fetchone()
            if prior:
                if tuple(prior) == (revision, verdict, evidence):
                    return {"accepted": True, "duplicate": True}
                raise ValueError("report already recorded and immutable")
            members = self._member_map()
            if actor == worker and verdict == "ready" and r["status"] == "implementing":
                m = self._ready_member(actor, members)
                if self._member_head(m) != revision or revision == m["base_revision"]:
                    raise ValueError("worker report does not match an actual new commit at its HEAD")
                if self._git(m["repo_path"], "status", "--porcelain"):
                    raise ValueError("worker has uncommitted changes")
                self._change(r, status="ready_for_verification", revision=revision, ready_evidence=evidence,
                             source_revision=revision, source_base=m["base_revision"])
            elif actor == verifier and verdict in ("pass", "rework") and r["status"] == "verifying":
                m = self._ready_member(actor, members)
                if revision != r["revision"] or m["base_revision"] != revision or self._member_head(m) != revision:
                    raise ValueError("verifier report does not match its pinned revision")
                if self._git(m["repo_path"], "status", "--porcelain"):
                    raise ValueError("verification worktree must be clean")
                self._change(r, status="verification_reported", report_verdict=verdict, report_evidence=evidence)
            else:
                raise ValueError("actor, verdict or task state do not match the scheduled action")
            self._db.execute("INSERT INTO reports VALUES(?,?,?,?,?,?,?)",
                             (plan_id, task_id, r["attempt"], actor, revision, verdict, evidence))
            return {"accepted": True, "duplicate": False}

    @staticmethod
    def _brief(plan, t, r, verifier=False):
        identity = f"plan_id={plan['plan_id']}; task_id={t['id']}; attempt={r['attempt']}."
        common = f"{identity}\nPlan goal: {plan['goal']}\nExact acceptance criterion: {t['criterion']}"
        if verifier:
            return (f"{common}\nReview the pinned subject without modifying it. Verify the criterion directly. "
                    f"Use swarm_report with this plan_id and task_id, revision={r['revision']}, verdict=pass or rework, "
                    f"and concrete evidence. Implementation reported: {r['ready_evidence']}")
        prior = f"\nPrior attempt finding: {r['evidence']}" if r["evidence"] else ""
        return (f"{common}{prior}\nWork only within the assigned paths. When the scoped changes are ready, use swarm_report "
                f"with this plan_id and task_id, verdict=ready and concrete evidence. Omit revision to ask the service to checkpoint the change. Do not merge.")

    def _needs_reverify(self, row, explanation):
        self._change(row, status="needs_reverify", evidence=explanation, report_verdict=None,
                     report_evidence=None, approved_base=None, integrated_revision=None)

    def _prepare(self, plan, t, row, member, members):
        if member["active"] or not self._head:
            return
        source = row["source_revision"] or row["revision"]
        source_base = self.integration.original(member, source)
        digest = hashlib.sha256(json.dumps([str(self.engine.db_path), row["plan_id"], row["id"],
                                           row["attempt"], source, self._head]).encode()).hexdigest()[:32]
        reference = f"refs/localswarm/candidate/{digest}"
        # Commit the journal before any worktree/ref operation. Reopening this
        # job adopts the pinned revision or rebuilds uncommitted scratch work.
        with self._transaction():
            self._db.execute("""
                INSERT OR IGNORE INTO candidates(plan_id,task_id,attempt,source,source_base,base,ref)
                VALUES(?,?,?,?,?,?,?)
            """, (row["plan_id"], row["id"], row["attempt"], source, source_base, self._head, reference))
            job = dict(self._db.execute("SELECT * FROM candidates WHERE ref=?", (reference,)).fetchone())
            task_verifier = self._names(row["plan_id"], row["id"], row["attempt"])[1]
            if not job["actor"]:
                initial_verifier = f"{task_verifier}-r{job['generation']}"
                job["actor"] = initial_verifier
                self._db.execute("UPDATE candidates SET actor=? WHERE generation=?", (initial_verifier, job["generation"]))
            self._change(row, source_revision=source, source_base=source_base, review_generation=job["generation"])
        if job["error"]:
            raise ValueError(job["error"])
        revision = job["revision"]
        if revision is None:
            try:
                revision = self.integration.prepare(job, member)
            except (RuntimeError, ValueError, OSError) as exc:
                self._db.execute("UPDATE candidates SET error=? WHERE generation=?", (str(exc), job["generation"]))
                raise
        elif self.integration.pinned(reference) != revision:
            raise ValueError("prepared candidate no longer matches its pinned revision")
        with self._transaction():
            if job["revision"] is None:
                self._db.execute("UPDATE candidates SET revision=? WHERE generation=?", (revision, job["generation"]))
            self._change(row, revision=revision)
        self.refresh_head()
        if self._head != job["base"]:
            # A successor job will run before spending any verifier budget.
            return
        verifier = job["actor"]
        prior = self._db.execute("""
            SELECT verdict,evidence FROM reports WHERE plan_id=? AND id=? AND attempt=? AND actor=? AND revision=?
        """, (row["plan_id"], row["id"], row["attempt"], verifier, revision)).fetchone()
        if prior:
            self._change(row, status="verification_reported", report_verdict=prior["verdict"],
                         report_evidence=prior["evidence"])
            return
        if verifier in members and members[verifier]["cancelled"]:
            # The pinned candidate is reusable, but a canceled actor cannot be revived.
            previous = json.loads(job["previous_actors"])
            previous.append(verifier)
            prefix = task_verifier.removesuffix("-verifier")
            job["actor"] = f"{prefix}-v{job['generation']}-{len(previous)}"
            job["previous_actors"] = json.dumps(previous)
            # Save the replacement before spawning so a restart adopts the same member.
            self._db.execute("UPDATE candidates SET actor=?,previous_actors=? WHERE generation=?",
                             (job["actor"], job["previous_actors"], job["generation"]))
        self._spawn_verifier(plan, t, row, member["name"], job["actor"], members, candidate=job)

    def _spawn_verifier(self, plan, t, row, worker, verifier, members, *, candidate=None):
        revision = row["revision"]
        if verifier not in members:
            brief = self._brief(plan, t, row, True)
            backend, model = t["verifier_backend"], t["verifier_model"]
            effort, timeout = t.get("verifier_reasoning_effort"), t.get("timeout")
            coordinator = self._budget(plan, row) if backend == "codex" else None
            if candidate:
                brief += f"\nIntegration base: {candidate['base']}. Original implementation: {row['source_revision']}."
                pin = {"pinned_revision": revision}
                preceding = list(reversed(json.loads(candidate["previous_actors"])))
                preceding.extend(actor for (actor,) in self._db.execute("""
                    SELECT actor FROM candidates WHERE plan_id=? AND task_id=? AND attempt=?
                    AND generation<? AND actor IS NOT NULL ORDER BY generation DESC
                """, (row["plan_id"], row["id"], row["attempt"], row["review_generation"])))
                preceding.append(self._names(row["plan_id"], row["id"], row["attempt"])[1])
                saved = next((members[name] for name in preceding if name in members), None)
                if saved:
                    backend, model, effort = (saved[key] for key in ("backend", "model", "reasoning_effort"))
                    coordinator, timeout = saved["coordinator"], saved["timeout"]
            else:
                pin = {"review_worker": worker, "review_revision": revision}
            members[verifier] = self.engine.spawn(
                verifier, "verifier", brief, [], backend, model, reasoning_effort=effort,
                coordinator=coordinator, plan_id=row["plan_id"], timeout=timeout,
                task_id=row["id"], plan_attempt=row["attempt"], **pin,
            )
        elif members[verifier]["base_revision"] != revision:
            raise ValueError("recovered verifier is not pinned to the reported revision")
        elif members[verifier]["cancelled"]:
            raise ValueError("the verifier for this base was cancelled before reporting")
        self._change(row, status="verifying")

    def _finish_review(self, t, row, worker, verifier, candidate):
        if worker["active"] or verifier["active"]:
            return
        revision = row["revision"]
        if self._member_head(verifier) != revision or self._git(verifier["repo_path"], "status", "--porcelain"):
            raise ValueError("Verifier changed its pinned tree after reporting")
        source = row["source_revision"] or revision
        source_base = self.integration.original(worker, source)
        self.integration.validate(source_base, source, worker["allowed_paths"])
        if candidate:
            if candidate["revision"] != revision or self.integration.pinned(candidate["ref"]) != revision:
                raise ValueError("prepared candidate no longer matches its pinned revision")
        if row["report_verdict"] == "rework":
            if candidate:
                self._change(row, status="blocked", blocked_from="needs_reverify", evidence=row["report_evidence"])
            else:
                self._retry(t, row, row["report_evidence"])
            return
        if not candidate and self._head != source_base and not self._merged(revision):
            try:
                self.integration._ancestor(self._head, revision)
            except RuntimeError:
                self._needs_reverify(row, "Target advanced before the original implementation could be integrated")
                return
        self._change(row, status="passed", evidence=row["report_evidence"], approved_base=self._head,
                     integrated_revision=revision if self._merged(revision) else None)

    def _advance(self, plan, t, row, rows, members):
        worker, verifier = self._actors(row)
        state = row["status"]
        if state == "pending":
            blocked = [d for d in t["dependencies"] if rows[d]["status"] in ("blocked", "canceled")]
            if blocked:
                if row["evidence"] != "Prerequisite blocked or canceled: " + ", ".join(blocked):
                    self._change(row, status="blocked", blocked_from="pending",
                                 evidence="Prerequisite blocked or canceled: " + ", ".join(blocked))
            elif all(rows[d]["status"] == "passed" and self._merged(rows[d]["revision"]) for d in t["dependencies"]):
                # A committed engine spawn can outlive a crash before this
                # task's state changes; adoption uses the deterministic name.
                if worker not in members:
                    members[worker] = self.engine.spawn(
                        worker, t["role"], self._brief(plan, t, row), t["allowed_paths"], t["backend"], t["model"],
                        reasoning_effort=t.get("reasoning_effort"),
                        coordinator=self._budget(plan, row) if t["backend"] == "codex" else None,
                        plan_id=row["plan_id"], timeout=t.get("timeout"),
                        task_id=row["id"], plan_attempt=row["attempt"],
                    )
                self._change(row, status="implementing", blocked_from=None)
            return
        candidate = self._candidate(row)
        if (candidate and state in ("verifying", "verification_reported")
                and self._head != candidate["base"] and not self._merged(row["revision"])):
            self.engine.cancel(verifier)
            self._needs_reverify(row, "Target advanced while the candidate was in review")
            return
        if state in ("implementing", "verifying"):
            actor = worker if state == "implementing" else verifier
            m = self._ready_member(actor, members)
            if m["active"] or (not m["turns"] and not m["cancelled"]):
                return
            reason = self.engine.blocked_reason(actor)
            if reason:
                self._change(row, status="blocked", evidence=reason, blocked_from=state)
            elif not self.engine.awaiting_reply(actor) and not self.engine.has_pending(actor):
                message = f"{actor} exited without a structured report"
                if candidate:
                    self._change(row, status="blocked", evidence=message, blocked_from=state)
                else:
                    self._retry(t, row, message)
        elif state == "ready_for_verification":
            member = self._ready_member(worker, members)
            if not member["active"]:
                base = self.integration.original(member, row["revision"])
                if self._head != base:
                    try:
                        self.integration._ancestor(self._head, row["revision"])
                    except RuntimeError:
                        self._needs_reverify(row, "Target advanced before initial review")
                        return
                self._spawn_verifier(plan, t, row, worker, verifier, members)
        elif state == "needs_reverify":
            self._prepare(plan, t, row, self._ready_member(worker, members), members)
        elif state == "verification_reported":
            self._finish_review(t, row, self._ready_member(worker, members),
                                self._ready_member(verifier, members), candidate)
        elif state == "passed":
            if self._merged(row["revision"]):
                if row["integrated_revision"] != row["revision"]:
                    self._change(row, integrated_revision=row["revision"])
            else:
                approved_base = row["approved_base"]
                if not approved_base:
                    approved_base = self._ready_member(worker, members)["base_revision"]
                    self._change(row, approved_base=approved_base)
                if self._head != approved_base or row["integrated_revision"]:
                    self._needs_reverify(row, "Target advanced after verification")

    def tick(self):
        """Advance only explicit states; runner execution remains Engine.tick's job."""
        with self.git_view():
            members = self._member_map()
            changed = []
            for (plan_id,) in self._db.execute("SELECT plan_id FROM plans ORDER BY plan_id").fetchall():
                plan, spec, rows = self._plan(plan_id)
                for t in spec:
                    row = rows[t["id"]]
                    before = (row["status"], row["attempt"])
                    if row["status"] == "canceled":
                        self._stop_canceled(row, members)
                    elif row["status"] == "blocked":
                        self._recover_blocked(row, t, rows)
                    elif self._head:
                        try:
                            self._advance(plan, t, row, rows, members)
                        except (OSError, RuntimeError, ValueError) as exc:
                            if row["status"] in ("needs_reverify", "passed") or row["review_generation"]:
                                self._change(row, status="blocked", blocked_from=row["status"], evidence=str(exc))
                            else:
                                self._retry(t, row, str(exc))
                    if before != (row["status"], row["attempt"]):
                        changed.append({"plan_id": plan_id, "task_id": row["id"], "status": row["status"],
                                        "attempt": row["attempt"]})
            return changed

    def _merge_row(self, worker_name):
        placement = self._locate_actor(worker_name)
        if not placement:
            return None
        plan_id, task_id, attempt, role = placement
        if role == "verifier":
            raise ValueError("verification worktrees cannot be merged")
        r = self._db.execute("SELECT * FROM tasks WHERE plan_id=? AND id=?", (plan_id, task_id)).fetchone()
        if attempt != r["attempt"] or r["status"] != "passed":
            raise ValueError("plan task has not passed verification for this worker revision")
        return r

    def require_merge_ready(self, worker_name, revision):
        """Raise unless the current attempt passed for the supplied exact SHA."""
        with self._lock:
            row = self._merge_row(worker_name)
            if row and row["revision"] != revision:
                raise ValueError("plan task has not passed verification for this worker revision")
            return bool(row)

    def integration_preview(self, worker_name):
        with self.git_view():
            row = self._merge_row(worker_name)
            if row is None:
                preview = self.engine.preview_merge(worker_name)
                preview["stat"] = self._git(self.engine.repo_path, "diff", "--no-ext-diff", "--stat",
                                           preview["base_revision"], preview["revision"], "--")
                return preview
            if self._merged(row["revision"]):
                raise ValueError("task is already integrated")
            member = self._ready_member(worker_name, self._member_map())
            source = row["source_revision"] or row["revision"]
            source_base = self.integration.original(member, source)
            candidate = self._candidate(row)
            if self._head != (row["approved_base"] or source_base):
                raise ValueError("target base changed; candidate needs re-verification")
            if candidate and (candidate["revision"] != row["revision"]
                              or self.integration.pinned(candidate["ref"]) != row["revision"]):
                raise ValueError("prepared candidate no longer matches its pinned revision")
            return self.integration.preview(worker_name, self._head, row["revision"], member["allowed_paths"]) | {
                "plan_id": row["plan_id"], "task_id": row["id"],
            }

    def merge(self, worker_name, revision, base_revision):
        with self._lock:
            review = self.integration_preview(worker_name)
            result = self.engine.merge_candidate(review, revision, base_revision)
            self.refresh_head()
            row = self._merge_row(worker_name)
            if row and self._merged(revision):
                self._change(dict(row), integrated_revision=revision)
            return result

    def close(self):
        with self._lock:
            self._db.close()
