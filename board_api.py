"""Bounded, read-only views for the browser board."""
from contextlib import contextmanager
from pathlib import Path
import sqlite3


PAGE_SIZE = 50
GRAPH_NODES = 32
SCREENSHOT_PAGE_SIZE = 8
MESSAGE = """(
    (source = 'board' AND (status IS NULL OR status <> 'plan'))
    OR source IS NULL
    OR source NOT IN ('board', 'scheduler')
    OR (source = 'scheduler' AND (
        status IN ('blocked', 'failed', 'interrupted', 'limited', 'error', 'cancelled', 'canceled', 'spawned')
        OR (
            content <> ''
            AND (json_array_length(mentions) > 0 OR status IN ('done', 'complete', 'completed', 'passed', 'success'))
            AND board_trim(content) <> ''
        )
    ))
)"""
CONNECTIONS = """
WITH connections AS (
    SELECT actor AS sender, targets.value AS recipient, count(*) AS count
    FROM events JOIN json_each(events.mentions) AS targets
    WHERE seq <= :position AND actor <> '' AND targets.value <> ''
        AND (:member = '' OR instr(board_lower(actor), :member) > 0
            OR instr(board_lower(targets.value), :member) > 0)
    GROUP BY actor, targets.value
)
"""


def parameter(query, key, default=""):
    values = query.get(key)
    if values is None:
        return default
    if len(values) != 1:
        raise ValueError(f"{key} must be supplied once")
    return values[0]


def number(query, key, default=None):
    if key not in query:
        return default
    value = parameter(query, key)
    if len(value) > 19 or not value.isascii() or not value.isdecimal():
        raise ValueError(f"{key} must be a non-negative integer")
    parsed = int(value)
    if parsed > 2 ** 63 - 1:
        raise ValueError(f"{key} is too large")
    return parsed


def latest_sequence(db):
    return db.execute("SELECT coalesce(max(seq), 0) FROM events").fetchone()[0]


def last_statuses(db, position, names=None):
    actor_filter = target_filter = ""
    args = {"position": position}
    if names is not None:
        if not names:
            return {}
        names = {f"name{index}": name for index, name in enumerate(names)}
        placeholders = ", ".join(f":{key}" for key in names)
        actor_filter = f" AND actor IN ({placeholders})"
        target_filter = f" AND targets.value IN ({placeholders})"
        args.update(names)
    return dict(db.execute(f"""
        WITH states AS (
            SELECT actor, max(seq) AS seq FROM events
            WHERE seq <= :position AND status IS NOT NULL
                AND status NOT IN ('spawned', 'plan', 'merged', 'screenshot', '')
                {actor_filter}
            GROUP BY actor
            UNION ALL
            SELECT targets.value, max(seq) FROM events JOIN json_each(events.mentions) AS targets
            WHERE seq <= :position AND actor = 'operator' AND status = 'spawned' {target_filter}
            GROUP BY targets.value
        ), latest AS (
            SELECT actor, max(seq) AS seq FROM states GROUP BY actor
        )
        SELECT latest.actor, e.status FROM latest JOIN events AS e ON e.seq = latest.seq
    """, args))


class BoardAPI:
    def __init__(self, app):
        self.app = app
        self.engine = app.engine
        self.orchestrator = app.orchestrator
        self.uri = Path(self.engine.db_path).resolve().as_uri() + "?mode=ro"

    @contextmanager
    def read_db(self):
        db = sqlite3.connect(self.uri, uri=True)
        db.row_factory = sqlite3.Row
        db.create_function("board_lower", 1, str.lower, deterministic=True)
        db.create_function("board_trim", 1, str.strip, deterministic=True)
        try:
            # Use one read snapshot for a response while allowing the scheduler to write to the WAL.
            db.execute("BEGIN")
            yield db
        finally:
            db.close()

    def get(self, path, query):
        routes = {
            "/board/messages": self.messages,
            "/board/members": self.members,
            "/board/plans": self.plans,
            "/board/plan-options": self.plan_options,
            "/board/plan": self.plan,
            "/board/task": self.task,
            "/board/review-history": self.review_history,
            "/board/screenshots": self.screenshots,
            "/board/graph": self.graph,
        }
        return routes[path](query)

    def messages(self, query):
        before = number(query, "before")
        after = number(query, "after")
        requested = number(query, "through")
        if before is not None and after is not None:
            raise ValueError("use either before or after")
        direction = parameter(query, "direction", "either")
        if direction not in ("either", "from", "to"):
            raise ValueError("invalid message direction")
        all_events = parameter(query, "all", "0")
        if all_events not in ("0", "1"):
            raise ValueError("all must be 0 or 1")
        term = parameter(query, "q").strip().lower()
        member = parameter(query, "member")
        plan_id = parameter(query, "plan_id")
        filters = ["1" if all_events == "1" else MESSAGE]
        args = {"limit": PAGE_SIZE, "term": term, "member": member}
        if plan_id:
            filters.append(self.engine.event_plan_sql())
            args["plan_id"] = plan_id
        if term:
            filters.append("instr(board_lower(content), :term) > 0")
        if member:
            match = []
            if direction != "to":
                match.append("actor = :member")
            if direction != "from":
                match.append("EXISTS (SELECT 1 FROM json_each(mentions) WHERE value = :member)")
            filters.append("(" + " OR ".join(match) + ")")
        where = " AND ".join(filters)
        with self.read_db() as db:
            latest = latest_sequence(db)
            through = latest if requested is None else min(requested, latest)
            args["through"] = through
            total, pending = db.execute(
                f"""SELECT count(CASE WHEN seq <= :through THEN 1 END),
                           count(CASE WHEN seq > :through THEN 1 END)
                    FROM events WHERE {where}""", args,
            ).fetchone()
            page = f"SELECT * FROM events WHERE seq <= :through AND {where}"
            if before is not None:
                page += " AND seq < :cursor"
                args["cursor"] = before
            if after is not None:
                page += " AND seq > :cursor"
                args["cursor"] = after
                rows = list(db.execute(page + " ORDER BY seq LIMIT :limit", args))
            else:
                rows = list(reversed(list(db.execute(page + " ORDER BY seq DESC LIMIT :limit", args))))
            next_before = next_after = None
            if rows:
                args.update(first=rows[0]["seq"], last=rows[-1]["seq"])
                older, newer = db.execute(f"""
                    SELECT EXISTS (SELECT 1 FROM events WHERE seq < :first AND {where}),
                           EXISTS (SELECT 1 FROM events WHERE seq > :last AND seq <= :through AND {where})
                """, args).fetchone()
                next_before = args["first"] if older else None
                next_after = args["last"] if newer else None
            events = [self.engine._event(row) for row in rows]
        return dict(events=events, latest_seq=latest, through=through, total=total, pending=pending,
                    next_before=next_before, next_after=next_after)

    def members(self, _query):
        members = self.app.members()
        with self.read_db() as db:
            latest = latest_sequence(db)
            names = [row[0] for row in db.execute("""
                SELECT name FROM workers
                UNION SELECT actor FROM events WHERE actor <> ''
                UNION SELECT value FROM events JOIN json_each(events.mentions) WHERE value <> ''
                ORDER BY 1
            """)]
        return dict(members=members, names=names, latest_seq=latest,
                    coordinator_runtime=self.coordinator_runtime())

    def plan_options(self, _query):
        if self.orchestrator is None:
            return {"plan_ids": []}
        with self.orchestrator._lock:
            ids = [row[0] for row in self.orchestrator._db.execute("SELECT plan_id FROM plans ORDER BY plan_id")]
        return {"plan_ids": ids}

    def plans(self, _query):
        plans = []
        if self.orchestrator is not None:
            with self.orchestrator.git_view(refresh=True):
                ids = self.orchestrator._db.execute("SELECT plan_id FROM plans ORDER BY plan_id")
                for (plan_id,) in ids:
                    summary = self.orchestrator.summary(plan_id)
                    plans.append({key: summary[key] for key in ("plan_id", "goal", "status")} | {
                        "tasks": [{key: task[key] for key in ("id", "status", "integrated")}
                                  for task in summary["tasks"]],
                    })
        with self.read_db() as db:
            return dict(plans=plans, latest_seq=latest_sequence(db))

    def selected_plan(self, query):
        plan_id = parameter(query, "plan_id")
        if self.orchestrator is None or not plan_id:
            raise KeyError("unknown plan")
        try:
            return self.orchestrator.summary(plan_id)
        except ValueError:
            raise KeyError("unknown plan") from None

    def plan(self, query):
        plan = self.selected_plan(query)
        tasks = []
        for task in plan["tasks"]:
            summary = {key: task[key] for key in (
                "id", "status", "integrated", "waiting_on", "worker", "verifier", "dependencies", "attempt"
            )}
            summary["topic"] = task.get("topic")
            if task["status"] in ("blocked", "needs_reverify", "canceled") and task["evidence"]:
                line = " ".join(task["evidence"].split())
                summary["blocker"] = line if len(line) <= 220 else line[:219] + "…"
            tasks.append(summary)
        members = self.app.members(plan["plan_id"])
        with self.read_db() as db:
            latest = latest_sequence(db)
            screenshots = self.screenshot_page(db, plan["plan_id"])
        return {"plan": {key: plan[key] for key in ("plan_id", "goal", "status", "coordinator")} |
                {"tasks": tasks}, "members": members, "screenshots": screenshots, "latest_seq": latest,
                "coordinator_runtime": self.coordinator_runtime(), "usage": self.usage(plan["plan_id"])}

    @staticmethod
    def screenshot_page(db, plan_id, before=None):
        rows = db.execute("""SELECT s.seq,s.task_id,s.width,s.height,e.actor,e.content AS caption,e.created_at
            FROM screenshots s JOIN events e ON e.seq=s.seq
            WHERE s.plan_id=? AND (? IS NULL OR s.seq<?) ORDER BY s.seq DESC LIMIT ?""",
                          (plan_id, before, before, SCREENSHOT_PAGE_SIZE + 1)).fetchall()
        return {"items": [dict(row) for row in rows[:SCREENSHOT_PAGE_SIZE]],
                "next_before": rows[SCREENSHOT_PAGE_SIZE - 1]["seq"] if len(rows) > SCREENSHOT_PAGE_SIZE else None}

    def screenshots(self, query):
        plan_id = parameter(query, "plan_id")
        if not plan_id:
            raise ValueError("plan_id is required")
        with self.read_db() as db:
            return self.screenshot_page(db, plan_id, number(query, "before"))

    def screenshot(self, query):
        with self.read_db() as db:
            row = db.execute("SELECT png FROM screenshots WHERE plan_id=? AND seq=?",
                             (parameter(query, "plan_id"), number(query, "seq"))).fetchone()
        if row is None:
            raise KeyError("screenshot not found")
        return row["png"]

    def selected_task(self, query):
        task_id = parameter(query, "task_id")
        if not task_id:
            raise KeyError("unknown task")
        plan = self.selected_plan(query)
        for task in plan["tasks"]:
            if task["id"] == task_id:
                return task
        raise KeyError("unknown task")

    def task(self, query):
        task = self.selected_task(query)
        plan_id = parameter(query, "plan_id")
        members = tuple(name for name in (task["worker"], task["verifier"]) if name)
        with self.read_db() as db:
            sessions = list(db.execute(
                "SELECT name, role, model, reasoning_effort, session_id, repo_path, workspace "
                "FROM workers WHERE plan_id = ? AND name IN (?, ?)", (plan_id, task["worker"], task["verifier"])
            ))
            events = []
            if members:
                # Only events explicitly associated with this plan and the current task members.
                events = list(db.execute(
                    "SELECT * FROM events WHERE " + self.engine.event_plan_sql() + " AND "
                    "(actor IN (:worker,:verifier) OR EXISTS (SELECT 1 FROM json_each(mentions) "
                    "WHERE value IN (:worker,:verifier))) ORDER BY seq DESC LIMIT 10",
                    {"plan_id": plan_id, "worker": task["worker"], "verifier": task["verifier"]},
                ))
            screenshots = db.execute(
                "SELECT s.seq,s.task_id,s.width,s.height,e.actor,e.content AS caption,e.created_at "
                "FROM screenshots s JOIN events e ON e.seq=s.seq "
                "WHERE s.plan_id=? AND s.task_id=? ORDER BY s.seq DESC LIMIT ?", (plan_id, task["id"], SCREENSHOT_PAGE_SIZE)
            ).fetchall()
        result = {"task": task, "sessions": [dict(row) for row in sessions],
                  "timeline": [self.engine._event(row) for row in reversed(events)],
                  "artifacts": [dict(row) for row in screenshots]}
        if task["status"] == "passed" and not task["integrated"]:
            try:
                preview = self.app.integration_preview(task["worker"])
            except (OSError, RuntimeError, ValueError):
                # The target or candidate can move between the summary and the preview.
                result["integration_unavailable"] = True
            else:
                if preview["revision"] == task["revision"]:
                    result["integration"] = {key: preview[key] for key in (
                        "worker", "revision", "base_revision", "paths", "stat", "ready", "blocker"
                    ) if key in preview}
                else:
                    result["integration_unavailable"] = True
        return result

    def coordinator_runtime(self):
        reader = getattr(self.app, "coordinator_status", None)
        return reader() if callable(reader) else None

    def usage(self, plan_id=None):
        reader = getattr(self.app, "usage_summary", None)
        return reader(plan_id=plan_id) if callable(reader) else None

    def review_history(self, query):
        task = self.selected_task(query)
        return self.orchestrator.review_history(parameter(query, "plan_id"), task["id"], number(query, "before"))

    @staticmethod
    def _edge(row):
        return {"from": row["sender"], "to": row["recipient"], "count": row["count"]}

    def graph(self, query):
        requested_index = number(query, "index")
        requested_through = number(query, "through")
        offset = number(query, "offset", 0)
        member = parameter(query, "member").strip().lower()
        with self.read_db() as db:
            latest = latest_sequence(db)
            through = latest if requested_through is None else min(requested_through, latest)
            total = db.execute("SELECT count(*) FROM events WHERE seq <= ?", (through,)).fetchone()[0]
            index = total if requested_index is None else min(total, requested_index)
            if index:
                seq, stamp = db.execute(
                    "SELECT seq, created_at FROM events WHERE seq <= ? ORDER BY seq LIMIT 1 OFFSET ?",
                    (through, index - 1),
                ).fetchone()
            else:
                seq, stamp = 0, None
            args = dict(position=seq, member=member, offset=offset, limit=PAGE_SIZE)
            rows = list(db.execute(CONNECTIONS + """
                , page AS (
                    SELECT * FROM connections ORDER BY count DESC, sender, recipient
                    LIMIT :limit OFFSET :offset
                )
                SELECT page.*, totals.total FROM (SELECT count(*) AS total FROM connections) AS totals
                LEFT JOIN page ON 1 ORDER BY page.count DESC, page.sender, page.recipient
            """, args))
            connection_total = rows[0]["total"]
            connections = [self._edge(row) for row in rows if row["sender"] is not None]
            strongest = connections if not offset else [
                self._edge(row) for row in db.execute(CONNECTIONS + """
                    SELECT * FROM connections ORDER BY count DESC, sender, recipient LIMIT :limit
                """, args)
            ]
            live = requested_index is None and requested_through is None
            nodes, edges = self._graph_nodes(db, seq, member, strongest, live)
        return dict(index=index, total=total, through=through, seq=seq, created_at=stamp, nodes=nodes,
                    edges=edges, connections=connections, connections_total=connection_total,
                    next_offset=offset + PAGE_SIZE if offset + PAGE_SIZE < connection_total else None)

    @staticmethod
    def _graph_nodes(db, seq, member, edges, live):
        names = {}
        endpoints = [name for edge in edges for name in (edge["from"], edge["to"])]
        if member:
            endpoints.sort(key=lambda name: member not in name.lower())
        for name in endpoints:
            names.setdefault(name, None)
            if len(names) == GRAPH_NODES:
                break
        if len(names) < GRAPH_NODES:
            for (name,) in db.execute("""
                SELECT actor FROM events WHERE seq <= ? AND actor <> ''
                AND (? = '' OR instr(board_lower(actor), ?) > 0)
                GROUP BY actor ORDER BY max(seq) DESC LIMIT ?
            """, (seq, member, member, GRAPH_NODES)):
                names.setdefault(name, None)
                if len(names) == GRAPH_NODES:
                    break
        active, known = set(), set()
        if live:
            for name, run in db.execute("SELECT name, active FROM workers ORDER BY name"):
                if (not member or member in name.lower()) and len(names) < GRAPH_NODES:
                    names.setdefault(name, None)
                if name in names:
                    known.add(name)
                    if run:
                        active.add(name)
        statuses = last_statuses(db, seq, list(names))
        nodes = []
        for name in names:
            status = statuses.get(name)
            if name in active:
                status = "running"
            elif name in known and status == "running":
                status = None
            nodes.append({"name": name, "status": status})
        return nodes, [edge for edge in edges if edge["from"] in names and edge["to"] in names]
