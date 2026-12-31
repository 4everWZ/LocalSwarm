"""Durable local coordination engine. Runner is an injected callable, never a CLI adapter."""
from __future__ import annotations

import concurrent.futures
from datetime import datetime, timezone
from contextlib import contextmanager
from fnmatch import fnmatchcase
import json
import os
from pathlib import Path, PurePosixPath
import re
import sqlite3
import struct
import subprocess
import threading
import time
import uuid
import zlib

from integration import Integration
from coordinator import ManagedCoordinator, TurnUsage

if os.name == "nt":
    import msvcrt
else:
    import fcntl

TERMINAL_WORKER_STATES = ("blocked", "paused", "failed", "limited", "cancelled", "interrupted")
SCREENSHOT_BYTES = 1024 * 1024
SCREENSHOT_LIMIT = 40
PNG_BLOCK_BYTES = 64 * 1024
PNG_CHANNELS = {
    0: (1, (1, 2, 4, 8, 16)),
    2: (3, (8, 16)),
    3: (1, (1, 2, 4, 8)),
    4: (2, (8, 16)),
    6: (4, (8, 16)),
}
PNG_ADAM7 = ((0, 0, 8, 8), (4, 0, 8, 8), (0, 4, 4, 8), (2, 0, 4, 4),
             (0, 2, 2, 4), (1, 0, 2, 2), (0, 1, 1, 2))


class Engine:
    def __init__(self, db_path, repo_path, runner, max_workers=4, max_turns=8, worker_timeout=300, *, managed_available=False):
        if min(max_workers, max_turns, worker_timeout) < 1:
            raise ValueError("worker limits and timeout must be positive")
        self.db_path = Path(db_path).resolve()
        self.repo_path = Path(repo_path).resolve()
        self.runner = runner
        self.managed_available = managed_available
        self.max_workers, self.max_turns = max_workers, max_turns
        self.worker_timeout = worker_timeout
        self._lock = threading.RLock()
        self._event_ready = threading.Condition(self._lock)
        self._closed = False
        self._active = {}
        self.changed = threading.Event()
        self._file = self.db_path.with_suffix(self.db_path.suffix + ".lock").open("a+b")
        try:
            if os.name == "nt":
                self._file.seek(0)
                msvcrt.locking(self._file.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                fcntl.flock(self._file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            self._file.close()
            raise RuntimeError("another engine owns this database") from exc
        try:
            self._db = sqlite3.connect(self.db_path, isolation_level=None, check_same_thread=False)
            self._db.row_factory = sqlite3.Row
            self._db.executescript("""
                PRAGMA journal_mode=WAL;
                PRAGMA synchronous=FULL;
                CREATE TABLE IF NOT EXISTS events(
                    seq INTEGER PRIMARY KEY AUTOINCREMENT, actor TEXT NOT NULL,
                    mentions TEXT NOT NULL, content TEXT NOT NULL, status TEXT, created_at TEXT, source TEXT
                );
                CREATE TABLE IF NOT EXISTS workers(
                    name TEXT PRIMARY KEY, role TEXT NOT NULL, brief TEXT NOT NULL,
                    allowed_paths TEXT NOT NULL, backend TEXT NOT NULL, model TEXT NOT NULL,
                    repo_path TEXT NOT NULL, base_revision TEXT NOT NULL,
                    session_id TEXT, cursor INTEGER NOT NULL, active TEXT, turns INTEGER NOT NULL DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS event_plans(
                    seq INTEGER NOT NULL, plan_id TEXT NOT NULL, PRIMARY KEY(seq,plan_id)
                );
                CREATE INDEX IF NOT EXISTS event_plans_lookup ON event_plans(plan_id,seq);
                CREATE INDEX IF NOT EXISTS event_actor ON events(actor,seq);
                CREATE TABLE IF NOT EXISTS plan_events(key TEXT PRIMARY KEY, seq INTEGER NOT NULL);
                CREATE TABLE IF NOT EXISTS board_migrations(name TEXT PRIMARY KEY);
                CREATE TABLE IF NOT EXISTS worker_stalls(name TEXT PRIMARY KEY, wait_seq INTEGER NOT NULL);
                CREATE TABLE IF NOT EXISTS worker_route_history(
                    seq INTEGER PRIMARY KEY, name TEXT NOT NULL, prior_model TEXT NOT NULL,
                    prior_effort TEXT, prior_coordinator TEXT, model TEXT NOT NULL, effort TEXT, coordinator TEXT
                );
                CREATE INDEX IF NOT EXISTS worker_route_lookup ON worker_route_history(name,seq);
                CREATE TABLE IF NOT EXISTS screenshots(
                    seq INTEGER PRIMARY KEY, plan_id TEXT NOT NULL, task_id TEXT NOT NULL,
                    width INTEGER NOT NULL, height INTEGER NOT NULL, png BLOB NOT NULL
                );
                CREATE INDEX IF NOT EXISTS screenshots_plan ON screenshots(plan_id,seq);
            """)
            if "created_at" not in {r["name"] for r in self._db.execute("PRAGMA table_info(events)")}:
                self._db.execute("ALTER TABLE events ADD COLUMN created_at TEXT")
            if "source" not in {r["name"] for r in self._db.execute("PRAGMA table_info(events)")}:
                self._db.execute("ALTER TABLE events ADD COLUMN source TEXT")
            if "turns" not in {r["name"] for r in self._db.execute("PRAGMA table_info(workers)")}:
                self._db.execute("ALTER TABLE workers ADD COLUMN turns INTEGER NOT NULL DEFAULT 0")
            worker_columns = {r["name"] for r in self._db.execute("PRAGMA table_info(workers)")}
            for column in ("reasoning_effort", "coordinator"):
                if column not in worker_columns:
                    self._db.execute(f"ALTER TABLE workers ADD COLUMN {column} TEXT")
            for column, schema in (("archive_since", "REAL"), ("archive_revision", "TEXT"),
                                   ("archive_state", "TEXT NOT NULL DEFAULT 'live'"), ("plan_id", "TEXT"),
                                   ("cancelled", "INTEGER NOT NULL DEFAULT 0"),
                                   ("paused", "INTEGER NOT NULL DEFAULT 0"), ("timeout", "INTEGER"),
                                   ("workspace", "TEXT NOT NULL DEFAULT 'isolated'"),
                                   ("task_id", "TEXT"), ("plan_attempt", "INTEGER")):
                if column not in worker_columns:
                    self._db.execute(f"ALTER TABLE workers ADD COLUMN {column} {schema}")
            self.usage = TurnUsage(self._db)
            self.coordinator = ManagedCoordinator(self)
            with self._txn():
                self.usage.reconcile()
                self.coordinator.reconcile()
                for row in self._db.execute("SELECT name,active FROM workers WHERE active IS NOT NULL AND NOT cancelled").fetchall():
                    self._insert(row["name"], [], f"Interrupted run {row['active']}; claimed events will not be replayed.", "interrupted")
                self._db.execute("UPDATE workers SET active=NULL WHERE active IS NOT NULL")
            self._pool = concurrent.futures.ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="swarm")
        except BaseException:
            if hasattr(self, "_db"):
                self._db.close()
            self._file.close()
            raise

    @contextmanager
    def _txn(self):
        self._db.execute("BEGIN IMMEDIATE")
        try:
            yield
            self._db.commit()
        except BaseException:
            self._db.rollback()
            raise

    @staticmethod
    def _git(path, *args):
        result = subprocess.run(["git", "-C", str(path), "-c", f"core.hooksPath={os.devnull}", *args],
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False)
        if result.returncode:
            error = result.stderr.decode("utf-8", errors="replace").strip()
            raise RuntimeError(error or f"git {args[0]} failed")
        return result.stdout.decode("utf-8")

    @staticmethod
    def _event(row):
        data = dict(row)
        data["mentions"] = json.loads(data["mentions"])
        return data

    @staticmethod
    def _worker(row):
        data = dict(row)
        data["allowed_paths"] = json.loads(data["allowed_paths"])
        if data["coordinator"] is not None:
            data["coordinator"] = json.loads(data["coordinator"])
        return data

    def _insert(self, actor, mentions, content, status, source="scheduler", *, plan_ids=()):
        recipients = json.dumps(mentions)
        seq = self._db.execute(
            "INSERT INTO events(actor,mentions,content,status,created_at,source) VALUES(?,?,?,?,?,?)",
            (actor, recipients, content, status, datetime.now(timezone.utc).isoformat(), source)
        ).lastrowid
        self._db.execute("""INSERT OR IGNORE INTO event_plans
            SELECT ?,plan_id FROM workers WHERE plan_id IS NOT NULL
            AND (name=? OR name IN (SELECT value FROM json_each(?)))""", (seq, actor, recipients))
        self._db.executemany("INSERT OR IGNORE INTO event_plans VALUES(?,?)", [(seq, p) for p in plan_ids])
        self.changed.set()
        with self._event_ready:
            self._event_ready.notify_all()
        return seq

    def spawn(self, name, role, brief, allowed_paths, backend, model,
              review_worker=None, review_revision=None, reasoning_effort=None, coordinator=None, *,
              plan_id=None, timeout=None, pinned_revision=None, workspace="isolated", task_id=None, plan_attempt=None):
        if (not isinstance(name, str) or name.lower() in {"operator", "coordinator"}
                or not re.fullmatch(r"[A-Za-z][A-Za-z0-9_.-]{0,63}", name)):
            raise ValueError("invalid worker name")
        if isinstance(allowed_paths, str):
            raise ValueError("allowed_paths must be a sequence of paths")
        allowed = list(allowed_paths)
        if workspace not in ("isolated", "inherit"):
            raise ValueError("invalid workspace mode")
        if workspace == "inherit" and (role != "worker" or allowed or plan_id is not None
                                       or backend not in ("codex", "mock")
                                       or any(v is not None for v in (review_worker, review_revision, pinned_revision))):
            raise ValueError("inherited workspaces require a manual Codex or mock worker with no allowed write paths")
        for path in allowed:
            if (not isinstance(path, str) or not path or path.startswith("/") or "\\" in path
                or any(p in ("", ".", "..", ".git") for p in path.rstrip("/").split("/"))):
                raise ValueError("allowed paths must be safe repo-relative paths or globs")
        if timeout is not None and (type(timeout) is not int or timeout < 1):
            raise ValueError("worker timeout must be a positive integer")
        with self._lock:
            if self._db.execute("SELECT 1 FROM workers WHERE name=?", (name,)).fetchone():
                raise ValueError("worker already exists")
            base = self._git(self.repo_path, "rev-parse", "HEAD").strip()
            if review_worker or review_revision:
                if role != "verifier" or not review_worker or not review_revision:
                    raise ValueError("review_worker and review_revision are verifier-only and must be paired")
                review = self.preview_merge(review_worker)
                if review["revision"] != review_revision:
                    raise ValueError("reviewed worker revision changed")
                base = review_revision
                brief = f"Review the pinned worker revision {base} relative to {review['base_revision']}.\n" + brief
            if pinned_revision is not None:
                if (role != "verifier" or review_worker or review_revision
                    or not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", pinned_revision)):
                    raise ValueError("a pinned revision is verifier-only and excludes a review worker")
                self._git(self.repo_path, "cat-file", "-e", pinned_revision + "^{commit}")
                base = pinned_revision
            if workspace == "inherit":
                location = self._inherited_path()
            else:
                location = self.db_path.parent / (self.db_path.name + ".worktrees") / (name + "-" + uuid.uuid4().hex)
                location.parent.mkdir(exist_ok=True)
                self._git(self.repo_path, "worktree", "add", "--detach", str(location), base)
            with self._txn():
                cursor = self._db.execute("SELECT coalesce(max(seq),0) FROM events").fetchone()[0]
                self._db.execute("""INSERT INTO workers
                    (name, role, brief, allowed_paths, backend, model, repo_path, base_revision, cursor,
                     reasoning_effort, coordinator, plan_id, timeout, workspace, task_id, plan_attempt) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (name, role, brief, json.dumps(allowed), backend, model, str(location), base, cursor,
                     reasoning_effort, json.dumps(coordinator) if coordinator is not None else None,
                     plan_id, timeout if timeout is not None else self.worker_timeout, workspace, task_id, plan_attempt))
                self._insert("operator", [name], brief, "spawned")
            return self._get(name)

    def _get(self, name):
        row = self._db.execute("SELECT * FROM workers WHERE name=?", (name,)).fetchone()
        if row is None:
            raise ValueError("unknown worker")
        return self._worker(row)

    def post(self, actor, mentions, content, status=None, *, plan_ids=()):
        if isinstance(mentions, str):
            mentions = [mentions]
        if not isinstance(actor, str) or not isinstance(content, str) or (status is not None and not isinstance(status, str)):
            raise ValueError("actor, content and status must be strings")
        targets = list(dict.fromkeys(mentions or []))
        if any(not isinstance(t, str) for t in targets):
            raise ValueError("mentions must be strings")
        with self._lock, self._txn():
            if self.is_cancelled(actor):
                raise ValueError("cancelled worker cannot post")
            if status == "waiting":
                if not targets or actor in targets or any(
                    target not in ("coordinator", "operator") and not self._db.execute(
                        "SELECT 1 FROM workers WHERE name=?", (target,)).fetchone() for target in targets
                ):
                    raise ValueError("waiting requires valid recipients other than the sender")
            seq = self._insert(actor, targets, content, status, "board", plan_ids=plan_ids)
        return seq

    @staticmethod
    def _screenshot_data(png, color, depth):
        offset = 8
        has_palette, has_data, past_data = False, False, False
        while offset + 12 <= len(png):
            length, kind = struct.unpack_from(">I4s", png, offset)
            start = offset + 8
            end = start + length
            if (end + 4 > len(png) or not kind.isalpha() or kind in (b"acTL", b"fcTL", b"fdAT")
                    or zlib.crc32(png[offset + 4:end]) != struct.unpack_from(">I", png, end)[0]):
                break
            if kind == b"IHDR":
                if offset != 8:
                    break
            elif kind == b"PLTE":
                if (has_palette or has_data or color in (0, 4) or not 3 <= length <= 768 or length % 3
                        or (color == 3 and length // 3 > 1 << depth)):
                    break
                has_palette = True
            elif kind == b"IDAT":
                if past_data or (color == 3 and not has_palette):
                    break
                has_data = True
                yield png[start:end]
            elif kind == b"IEND":
                if length == 0 and end + 4 == len(png):
                    return
                break
            elif not kind[:1].islower():
                break
            else:
                past_data = has_data
            offset = end + 4
        raise ValueError("screenshot must be a complete still PNG")

    @staticmethod
    def _screenshot_rows(width, height, bits_per_pixel, interlace):
        passes = PNG_ADAM7 if interlace else ((0, 0, 1, 1),)
        for x, y, dx, dy in passes:
            columns = (width - x + dx - 1) // dx
            rows = (height - y + dy - 1) // dy
            if columns > 0:
                row_bytes = 1 + (columns * bits_per_pixel + 7) // 8
                for _ in range(rows):
                    yield row_bytes

    @staticmethod
    def _screenshot_dimensions(png):
        if (not 57 <= len(png) <= SCREENSHOT_BYTES or png[:16] != b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR"):
            raise ValueError("screenshot must be a PNG at most 1 MiB")
        width, height, depth, color, compression, filter_method, interlace = struct.unpack_from(">IIBBBBB", png, 16)
        if not (1 <= width <= 4096 and 1 <= height <= 4096 and width * height <= 8 * 1024 * 1024):
            raise ValueError("screenshot dimensions exceed the 4096-pixel side or 8-Mi-pixel limit")
        channels, depths = PNG_CHANNELS.get(color, (0, ()))
        if depth not in depths or compression or filter_method or interlace not in (0, 1):
            raise ValueError("screenshot must be a complete still PNG")

        stream = zlib.decompressobj()
        rows = Engine._screenshot_rows(width, height, channels * depth, interlace)
        # Offset of the next filter byte relative to the current decode block.
        next_row = 0
        try:
            for chunk in Engine._screenshot_data(memoryview(png), color, depth):
                for offset in range(0, len(chunk), PNG_BLOCK_BYTES):
                    compressed = chunk[offset:offset + PNG_BLOCK_BYTES]
                    while not stream.eof:
                        output = stream.decompress(compressed, PNG_BLOCK_BYTES)
                        while next_row < len(output):
                            row_bytes = next(rows, 0)
                            if not row_bytes or output[next_row] > 4:
                                raise ValueError("screenshot must be a complete still PNG")
                            next_row += row_bytes
                        next_row -= len(output)
                        compressed = stream.unconsumed_tail
                        if not compressed and len(output) < PNG_BLOCK_BYTES:
                            break
                    # PNG decoders ignore unused bytes after the zlib stream in the final IDAT.
                    if stream.eof:
                        break
        except zlib.error as exc:
            raise ValueError("screenshot must be a complete still PNG") from exc
        if not stream.eof or next_row or next(rows, None) is not None:
            raise ValueError("screenshot must be a complete still PNG")
        return width, height

    def record_screenshot(self, actor, plan_id, task_id, caption, png):
        caption = caption.strip()
        if not caption:
            raise ValueError("screenshot requires a caption")
        width, height = self._screenshot_dimensions(png)
        with self._lock, self._txn():
            if self.is_cancelled(actor):
                raise PermissionError("cancelled worker cannot publish screenshots")
            count = self._db.execute("SELECT count(*) FROM screenshots WHERE plan_id=?", (plan_id,)).fetchone()[0]
            if count >= SCREENSHOT_LIMIT:
                raise ValueError(f"plan screenshot limit reached ({SCREENSHOT_LIMIT})")
            seq = self._insert(actor, [], caption, "screenshot", "board", plan_ids=(plan_id,))
            self._db.execute("INSERT INTO screenshots VALUES(?,?,?,?,?,?)", (seq, plan_id, task_id, width, height, png))
        return {"seq": seq, "plan_id": plan_id, "task_id": task_id}

    @staticmethod
    def event_plan_sql(event_alias="events"):
        return f"EXISTS (SELECT 1 FROM event_plans ep WHERE ep.seq={event_alias}.seq AND ep.plan_id=:plan_id)"

    def associate_members(self, mapping):
        """Backfill unambiguous legacy actor and direct recipient associations."""
        with self._lock, self._txn():
            updated = []
            for name, plan_id in mapping.items():
                if self._db.execute("UPDATE workers SET plan_id=? WHERE name=? AND plan_id IS NULL",
                                    (plan_id, name)).rowcount:
                    updated.append(name)
            if updated:
                self._db.execute("""WITH assigned AS (
                    SELECT name,plan_id FROM workers WHERE name IN (SELECT value FROM json_each(?))
                ) INSERT OR IGNORE INTO event_plans
                SELECT e.seq,a.plan_id FROM events e JOIN assigned a ON e.actor=a.name
                UNION ALL
                SELECT e.seq,a.plan_id FROM events e,json_each(e.mentions) m JOIN assigned a ON m.value=a.name""",
                (json.dumps(updated),))

    def publish_plan_event(self, key, plan_id, content, status):
        with self._lock, self._txn():
            prior = self._db.execute("SELECT seq FROM plan_events WHERE key=?", (key,)).fetchone()
            if prior:
                return prior[0]
            seq = self._insert("operator", [], content, status, "plan", plan_ids=(plan_id,))
            self._db.execute("INSERT INTO plan_events VALUES(?,?)", (key, seq))
            return seq

    def associate_legacy_plans(self, plans, tasks):
        with self._lock, self._txn():
            inserted = self._db.execute("INSERT OR IGNORE INTO board_migrations VALUES('legacy_plan_events')")
            if not inserted.rowcount:
                return
            matches = []
            for row in self._db.execute("""SELECT seq,actor,content FROM events
                WHERE source='board' AND status='plan' AND actor IN ('coordinator','operator')"""):
                if row["actor"] == "coordinator":
                    match = re.fullmatch(r"Plan ([A-Za-z0-9_.-]+) submitted", row["content"])
                    if match and match[1] in plans:
                        matches.append((row["seq"], match[1]))
                else:
                    match = re.fullmatch(r"([A-Za-z0-9_.-]+)/([A-Za-z0-9_.-]+): [a-z_]+", row["content"])
                    if match and (match[1], match[2]) in tasks:
                        matches.append((row["seq"], match[1]))
            self._db.executemany("INSERT OR IGNORE INTO event_plans VALUES(?,?)", matches)

    def read(self, since_seq=0, *, actor=None, limit=None, plan_id=None):
        query = "SELECT * FROM events WHERE seq>:since"
        args = {"since": since_seq}
        if actor is not None:
            query += " AND actor=:actor"
            args["actor"] = actor
        if plan_id is not None:
            query += " AND " + self.event_plan_sql()
            args["plan_id"] = plan_id
        query += " ORDER BY seq"
        if limit is not None:
            query += " LIMIT :limit"
            args["limit"] = limit
        with self._lock:
            return [self._event(row) for row in self._db.execute(query, args)]

    def wait_for_events(self, since_seq, plan_id=None, timeout=25, stopped=lambda: False):
        deadline = time.monotonic() + timeout
        args = {"since": since_seq, "plan_id": plan_id}
        query = """SELECT * FROM events WHERE seq>:since AND
            ((source='plan' AND status IN ('blocked','passed','needs_reverify','integrated',
                'verification_reported','canceled','plan_submitted','plan_amended','resumed'))
              OR (source='board' AND actor<>'coordinator'
                AND (EXISTS (SELECT 1 FROM json_each(mentions) WHERE value='coordinator')
                  OR (:plan_id IS NULL AND status='done' AND EXISTS (
                        SELECT 1 FROM workers w WHERE w.name=events.actor AND w.plan_id IS NULL)))))"""
        if plan_id is not None:
            query += " AND " + self.event_plan_sql()
        query += " ORDER BY seq LIMIT 51"
        with self._event_ready:
            while not self._closed and not stopped():
                rows = self._db.execute(query, args).fetchall()
                has_more = len(rows) > 50
                if rows:
                    events = [self._event(row) for row in rows[:50]]
                    for event in events:
                        event["content"] = event["content"][:1500]
                    return {"events": events, "next_seq": events[-1]["seq"] if has_more else
                            max(since_seq, self.latest_seq()), "has_more": has_more, "timed_out": False}
                since_seq = max(since_seq, self.latest_seq())
                args["since"] = since_seq
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self._event_ready.wait(min(remaining, .25))
        return {"events": [], "next_seq": since_seq, "has_more": False, "timed_out": True}

    def inbox(self, name, since_seq=0, limit=20, *, through_seq=None):
        with self._lock:
            latest = self.latest_seq()
            through = latest if through_seq is None else min(through_seq, latest)
            rows = self._db.execute("""SELECT e.* FROM events e
                WHERE e.seq>? AND e.seq<=? AND e.actor<>?
                AND (e.source='board' OR (e.source IS NULL AND e.status IS NOT 'spawned'))
                AND EXISTS (SELECT 1 FROM json_each(e.mentions) WHERE value=?)
                ORDER BY e.seq LIMIT ?""", (since_seq, through, name, name, limit + 1)).fetchall()
            events = [self._event(row) for row in rows[:limit]]
            for event in events:
                if len(event["content"]) > 1500:
                    event["content"] = event["content"][:1500]
                    event["truncated"] = True
            has_more = len(rows) > limit
            return {"events": events, "next_seq": events[-1]["seq"] if has_more else max(since_seq, through),
                    "has_more": has_more}

    def members(self):
        with self._lock:
            return [self._worker(row) for row in self._db.execute("SELECT * FROM workers ORDER BY name")]

    def _member_states(self, names=None):
        sql = """SELECT w.name,w.role,w.backend,w.model,w.reasoning_effort,w.active,w.archive_state,w.workspace,
                  w.cursor,w.turns,w.plan_id,w.cancelled,w.paused,
                  signal.status AS latest_status,signal.content AS latest_detail,
                  question.seq AS question_seq,question.mentions AS question_targets,
                  question.status AS question_status,
                  (SELECT max(seq) FROM events WHERE actor=w.name AND source='board') AS last_message
            FROM workers w
            LEFT JOIN events signal ON signal.seq=(SELECT max(seq) FROM events
                WHERE actor=w.name AND status IN ('running','blocked','paused','failed','limited','cancelled','interrupted'))
            LEFT JOIN events question ON question.seq=(SELECT max(seq) FROM events
                WHERE actor=w.name AND source='board' AND status IN ('waiting','done')
                AND seq>coalesce(signal.seq,0))"""
        if names is None:
            return self._db.execute(sql + " ORDER BY w.name").fetchall()
        return self._db.execute(sql + " WHERE w.name IN (SELECT value FROM json_each(?)) ORDER BY w.name",
                                (json.dumps(list(names)),)).fetchall()

    def _view_member(self, row, through):
        member = dict(row)
        status = member.pop("latest_status")
        question = member.pop("question_status")
        marker = member.pop("question_targets")
        member["active"] = bool(member["active"])
        cancelled = member.pop("cancelled")
        paused = member.pop("paused")
        if cancelled:
            status = "cancelled"
        elif member["active"]:
            status = "running"
        elif paused or status == "limited":
            status = "paused" if paused else "limited"
        elif self._addressed(member["name"], member["cursor"], through, 1).fetchone():
            status = "queued"
        elif status not in TERMINAL_WORKER_STATES:
            status = question or "idle"
        member["status"] = status
        member["waiting_on"] = json.loads(marker) if status == "waiting" and marker else []
        member["max_turns"] = self.max_turns
        return member

    def member_summary(self, names=None):
        with self._lock:
            through = self.latest_seq()
            stalls = dict(self._db.execute("SELECT name,wait_seq FROM worker_stalls"))
            result = []
            for row in self._member_states(names):
                member = self._view_member(row, through)
                question_seq = member.pop("question_seq")
                member["wait_seq"] = question_seq if member["status"] == "waiting" else None
                member["stalled"] = member["wait_seq"] is not None and member["wait_seq"] == stalls.get(member["name"])
                member.pop("latest_detail")
                result.append(member)
            return result

    def has_pending(self, name):
        with self._lock:
            worker = self._get(name)
            return bool(not worker["cancelled"] and not worker["paused"]
                        and self._addressed(name, worker["cursor"], self.latest_seq(), 1).fetchone())

    def is_cancelled(self, name):
        with self._lock:
            row = self._db.execute("SELECT cancelled FROM workers WHERE name=?", (name,)).fetchone()
            return bool(row and row[0])

    def cancel(self, name):
        with self._lock:
            worker = self._get(name)
            if not worker["cancelled"]:
                with self._txn():
                    self._db.execute("UPDATE workers SET cancelled=1,paused=0 WHERE name=?", (name,))
                    self._insert(name, [], "Worker cancelled; its workspace and evidence are retained.", "cancelled")
            run = self._active.get(name)
            if run:
                run[2].set()
                run[1].cancel()
            return {"name": name, "status": "cancelled"}

    def resume(self, name, model, reasoning_effort, coordinator):
        with self._lock:
            worker = self._get(name)
            status = self.member_summary([name])[0]["status"]
            if worker["backend"] != "codex" or (not worker["session_id"] and status != "paused"):
                raise ValueError("resume requires a Codex session or a Codex worker paused before session creation")
            if worker["turns"] >= self.max_turns:
                raise ValueError("worker has exhausted its turn budget; request a new task attempt")
            if status not in ("paused", "blocked", "failed", "waiting", "interrupted"):
                raise ValueError("only an inactive eligible Codex worker can resume")
            self.ensure_worktree(worker)
            path = self.repo_path if worker["workspace"] == "inherit" else self._archive_path(worker)
            root = self._git(path, "rev-parse", "--show-toplevel").strip()
            common = self._git(path, "rev-parse", "--path-format=absolute", "--git-common-dir").strip()
            expected = self._git(self.repo_path, "rev-parse", "--path-format=absolute", "--git-common-dir").strip()
            if Path(root).resolve() != path or Path(common).resolve() != Path(expected).resolve():
                raise ValueError("saved worktree does not belong to the repository")
            if worker["role"] == "verifier" and (
                self._git(path, "rev-parse", "HEAD").strip() != worker["base_revision"]
                or self._git(path, "status", "--porcelain")
            ):
                raise ValueError("verifier worktree no longer matches the clean pinned revision")
            prior = json.dumps(worker["coordinator"]) if worker["coordinator"] is not None else None
            snapshot = json.dumps(coordinator) if coordinator is not None else None
            with self._txn():
                self._db.execute("UPDATE workers SET model=?,reasoning_effort=?,coordinator=?,paused=0 WHERE name=?",
                                 (model, reasoning_effort, snapshot, name))
                seq = self._insert("coordinator", [name], "Resume using the approved model assignment.", "resumed")
                self._db.execute("INSERT INTO worker_route_history VALUES(?,?,?,?,?,?,?,?)", (
                    seq, name, worker["model"], worker["reasoning_effort"], prior, model, reasoning_effort, snapshot))
            return self.member_summary([name])[0]

    def resumed_after(self, name, seq):
        with self._lock:
            return self._db.execute("SELECT 1 FROM worker_route_history WHERE name=? AND seq>? LIMIT 1",
                                    (name, seq)).fetchone() is not None

    def latest_seq(self):
        with self._lock:
            return self._db.execute("SELECT coalesce(max(seq),0) FROM events").fetchone()[0]

    def sequences(self, since, limit):
        with self._lock:
            return [row[0] for row in self._db.execute(
                "SELECT seq FROM events WHERE seq>? ORDER BY seq LIMIT ?", (since, limit))]

    def _addressed(self, name, cursor, through, limit=None):
        query = """SELECT e.* FROM events e
            WHERE e.seq>? AND e.seq<=? AND e.actor<>?
              AND EXISTS (SELECT 1 FROM json_each(e.mentions) WHERE value=?)
            ORDER BY e.seq"""
        args = [cursor, through, name, name]
        if limit is not None:
            query += " LIMIT ?"
            args.append(limit)
        return self._db.execute(query, args)

    def has_work(self):
        """Use after tick. Unexamined rows can conservatively keep the service awake."""
        with self._lock:
            return bool((self.managed_available and self.coordinator.has_work()) or self._active or self._db.execute(
                "SELECT 1 FROM workers WHERE NOT cancelled AND NOT paused "
                "AND cursor < (SELECT max(seq) FROM events) LIMIT 1"
            ).fetchone())

    def _archive_path(self, worker):
        root = self.db_path.parent / (self.db_path.name + ".worktrees")
        path = Path(worker["repo_path"])
        if (not re.fullmatch(re.escape(worker["name"]) + r"-[a-f0-9]{32}", path.name) or path.parent != root
                or root.resolve() != root or path.resolve() != path):
            raise ValueError("worktree path is outside managed storage")
        return path

    def _inherited_path(self):
        root = Path(self._git(self.repo_path, "rev-parse", "--show-toplevel").strip()).resolve()
        if root != self.repo_path or self.repo_path.resolve() != self.repo_path:
            raise ValueError("inherited workspace is not the registered repository root")
        return root

    @staticmethod
    def _archive_ref(worker):
        return "refs/localswarm/archived/" + worker["name"]

    def _check_archive(self, worker, revision, through):
        if worker["active"]:
            return "Worker is active"
        if self._addressed(worker["name"], worker["cursor"], through, 1).fetchone():
            return "Messages are pending"
        try:
            path = self._archive_path(worker)
            if not path.is_dir():
                return "Worktree is missing"
            root = self._git(path, "rev-parse", "--show-toplevel").strip()
            common = self._git(path, "rev-parse", "--path-format=absolute", "--git-common-dir").strip()
            expected = self._git(self.repo_path, "rev-parse", "--path-format=absolute", "--git-common-dir").strip()
            if Path(root).resolve() != path or Path(common).resolve() != Path(expected).resolve():
                return "Worktree ownership could not be verified"
            if self._git(path, "rev-parse", "HEAD").strip() != revision:
                return "Worktree HEAD differs from the integrated revision"
            if self._git(path, "status", "--porcelain=v1", "--untracked-files=all", "--ignored=matching"):
                return "Worktree contains changes, untracked files or ignored files"
            self._git(self.repo_path, "merge-base", "--is-ancestor", revision, "HEAD")
        except (RuntimeError, OSError, ValueError):
            return "Worktree or integration could not be verified"
        return None

    def maintain_worktrees(self, eligible, now, retention, *, dry_run=False):
        """Inspect only plan-owned worktrees with a verified integrated revision."""
        results = []
        with self._lock:
            through = self.latest_seq()
            for worker in self.members():
                name = worker["name"]
                if worker["workspace"] == "inherit":
                    results.append({"worker": name, "status": "skipped", "reason": "Inherited read-only checkout"})
                    continue
                revision = eligible.get(name)
                state = worker["archive_state"]
                if state == "archived":
                    results.append({"worker": name, "status": "archived"})
                    continue
                if state == "archiving" and not dry_run:
                    try:
                        path = self._archive_path(worker)
                        state = "live" if path.exists() else "archived"
                        self._db.execute("UPDATE workers SET archive_state=? WHERE name=?", (state, name))
                    except (OSError, ValueError):
                        results.append({"worker": name, "status": "skipped", "reason": "Archive recovery requires inspection"})
                        continue
                    if state == "archived":
                        results.append({"worker": name, "status": state})
                        continue
                reason = self._check_archive(worker, revision, through) if revision else "No verified integrated plan revision"
                if reason:
                    if not dry_run and worker["archive_since"] is not None:
                        self._db.execute("UPDATE workers SET archive_since=NULL WHERE name=?", (name,))
                    results.append({"worker": name, "status": "skipped", "reason": reason})
                    continue
                since = worker["archive_since"]
                if since is None and not dry_run:
                    self._db.execute("UPDATE workers SET archive_since=? WHERE name=?", (now, name))
                ready = since is not None and now - since >= retention
                report = {"worker": name, "status": "eligible" if ready else "retaining",
                          "eligible_after": (now if since is None else since) + retention}
                if ready and not dry_run:
                    path = self._archive_path(worker)
                    try:
                        self._git(self.repo_path, "update-ref", self._archive_ref(worker), revision)
                        self._db.execute(
                            "UPDATE workers SET archive_state='archiving', archive_revision=? WHERE name=?",
                            (revision, name),
                        )
                        self._git(self.repo_path, "worktree", "remove", str(path))
                        self._db.execute("UPDATE workers SET archive_state='archived' WHERE name=?", (name,))
                        report["status"] = "archived"
                    except (OSError, RuntimeError):
                        report.update(status="skipped", reason="Git could not safely remove the worktree")
                results.append(report)
        return results

    def ensure_worktree(self, worker):
        with self._lock:
            if worker["workspace"] == "inherit":
                if Path(worker["repo_path"]) != self._inherited_path():
                    raise ValueError("inherited workspace does not match the registered checkout")
                return
            if worker["archive_state"] == "live":
                return
            path = self._archive_path(worker)
            revision = worker["archive_revision"]
            pinned = self._git(self.repo_path, "rev-parse", "--verify", self._archive_ref(worker)).strip()
            if not revision or pinned != revision:
                raise ValueError("worktree archive revision is unavailable")
            if not path.exists():
                self._git(self.repo_path, "worktree", "add", "--detach", str(path), revision)
            else:
                root = self._git(path, "rev-parse", "--show-toplevel").strip()
                common = self._git(path, "rev-parse", "--path-format=absolute", "--git-common-dir").strip()
                expected = self._git(self.repo_path, "rev-parse", "--path-format=absolute", "--git-common-dir").strip()
                if (Path(root).resolve() != path or Path(common).resolve() != Path(expected).resolve()
                        or self._git(path, "rev-parse", "HEAD").strip() != revision):
                    raise ValueError("worktree archive location is already occupied")
            self._db.execute("UPDATE workers SET archive_state='live',archive_since=NULL WHERE name=?", (worker["name"],))

    def awaiting_reply(self, name):
        return any(member["status"] == "waiting" for member in self.member_summary([name]))

    def blocked_reason(self, name):
        with self._lock:
            row = next(iter(self._member_states([name])), None)
            if row is not None:
                member = self._view_member(row, self.latest_seq())
                if member["status"] in TERMINAL_WORKER_STATES:
                    return row["latest_detail"] or member["status"]
            return None

    def _detect_stalls(self):
        through = self.latest_seq()
        members = {row["name"]: self._view_member(row, through) for row in self._member_states()}
        stalled = {name for name, row in members.items() if row["status"] == "waiting"}
        unable = {name for name, row in members.items() if row["status"] in (*TERMINAL_WORKER_STATES, "done", "idle")}
        while stalled:
            # Remove open chains until only closed waits and chains leading to them remain.
            waiting_or_unable = stalled | unable
            closed = {name for name in stalled if all(
                target not in ("coordinator", "operator") and (target in waiting_or_unable or target not in members)
                for target in members[name]["waiting_on"])}
            if closed == stalled:
                break
            stalled = closed
        prior = dict(self._db.execute("SELECT name,wait_seq FROM worker_stalls"))
        if not stalled and not prior:
            return
        related = {name: set() for name in stalled}
        for name in stalled:
            for target in set(members[name]["waiting_on"]) & stalled:
                related[name].add(target)
                related[target].add(name)
        with self._txn():
            for name in prior.keys() - stalled:
                self._db.execute("DELETE FROM worker_stalls WHERE name=?", (name,))
            unchecked = stalled.copy()
            while unchecked:
                component = {min(unchecked)}
                frontier = component.copy()
                while frontier:
                    adjacent = related[frontier.pop()] - component
                    component.update(adjacent)
                    frontier.update(adjacent)
                unchecked.difference_update(component)
                waiting = [(name, members[name]["question_seq"]) for name in sorted(component)]
                if any(prior.get(name) != seq for name, seq in waiting):
                    self._db.executemany("INSERT OR REPLACE INTO worker_stalls VALUES(?,?)", waiting)
                    posts = ", ".join(f"{name} #{seq}" for name, seq in waiting)
                    plans = sorted({members[name]["plan_id"] for name in component if members[name]["plan_id"]})
                    self._insert("operator", ["coordinator"], f"No listed recipient can advance these waits: {posts}.",
                                 "stalled", "board", plan_ids=plans)

    def capture_provider_event(self, run_id, event, *, managed=False):
        with self._lock, self._txn():
            self.usage.capture(run_id, event)
            if managed:
                self.coordinator.provider_event(run_id, event)
            elif isinstance(event,dict) and isinstance(event.get("session_id"),str):
                self._db.execute("""UPDATE workers SET session_id=coalesce(session_id,?)
                    WHERE active=? AND (session_id IS NULL OR session_id=?)""",
                    (event["session_id"],run_id,event["session_id"]))
        self.changed.set()

    def coordinator_status(self):
        with self._lock:
            return {**self.coordinator.status(), "available": self.managed_available}

    def coordinator_receipt(self, request_id):
        with self._lock:
            return self.coordinator.receipt(request_id)

    def usage_summary(self, plan_id=None):
        with self._lock:
            return self.usage.summary(plan_id)

    def replay_coordinator_start(self, model, effort, brief, request_id):
        with self._lock:
            return self.coordinator.replay(request_id,"start",[model,effort,brief])

    def start_coordinator(self, model, effort, brief, request_id):
        if not self.managed_available:
            raise ValueError("managed coordinator requires the explicit Codex app-server runtime")
        with self._lock, self._txn():
            return self.coordinator.start(model, effort, brief, request_id)

    def message_coordinator(self, content, request_id):
        if not self.managed_available:
            raise ValueError("managed coordinator requires the explicit Codex app-server runtime")
        with self._lock:
            with self._txn():
                status, steer = self.coordinator.message(content, request_id)
            if steer and self.coordinator.active:
                self.coordinator.active[3].put(steer)
            return status

    def stop_coordinator(self, request_id):
        with self._lock:
            with self._txn():
                status, stopped = self.coordinator.stop(request_id)
            if stopped and self.coordinator.active:
                self.coordinator.active[2].set()
            return status

    def _finish(self, worker, run_id, future):
        result = None
        try:
            result = future.result() or {}
            if not isinstance(result, dict):
                raise TypeError("runner result must be a dict")
            session = result.get("session_id")
            content = result.get("content")
            mentions = result.get("mentions") or []
            status = result.get("status") or "completed"
            if isinstance(mentions, str):
                mentions = [mentions]
            if ((session is not None and not isinstance(session, str)) or
                (content is not None and not isinstance(content, str)) or
                not isinstance(status, str) or not isinstance(mentions, (list, tuple)) or
                any(not isinstance(target, str) for target in mentions)):
                raise TypeError("invalid runner result fields")
        except Exception:
            result = None
            session, content, mentions, status = None, "Worker runner failed. Check the local launcher.", [], "failed"
        with self._txn():
            saved = self._get(worker)
            if saved["cancelled"]:
                self.usage.finish(run_id, "cancelled", result)
                self._db.execute("UPDATE workers SET active=NULL,session_id=coalesce(session_id,?) WHERE name=? AND active=?",
                                 (session, worker, run_id))
                return
            waiting_seq = None
            if status in ("completed", "waiting"):
                explicit = self._db.execute("""SELECT seq,status FROM events WHERE actor=? AND source='board'
                    AND status IN ('waiting','done') AND seq >
                    (SELECT coalesce(max(seq),0) FROM events WHERE actor=? AND status='running')
                    ORDER BY seq DESC LIMIT 1""", (worker, worker)).fetchone()
                if explicit:
                    status = explicit["status"]
                    if status == "waiting":
                        waiting_seq = explicit["seq"]
            update = self._db.execute("""UPDATE workers SET active=NULL,session_id=coalesce(?,session_id),paused=?
                                        WHERE name=? AND active=?""", (session, status == "paused", worker, run_id))
            if update.rowcount:
                self.usage.finish(run_id, status, result)
                if waiting_seq and saved["turns"] >= self.max_turns:
                    self._insert(worker, ["coordinator"], f"Turn limit reached while waiting at post #{waiting_seq}.",
                                 "limited", "board")
                elif status in TERMINAL_WORKER_STATES:
                    self._insert(worker, ["coordinator"], content or "Worker dispatch blocked.", status, "board")
                else:
                    summary = (content or "") if saved["backend"] == "mock" else ""
                    self._insert(worker, list(mentions), summary, status)

    def tick(self):
        """Reap finished futures and launch pending actors without waiting for their results."""
        with self._lock:
            if self._closed:
                return {"launched": [], "reaped": []}
            reaped, launched = [], []
            for name, (run_id, future, _cancel) in list(self._active.items()):
                if future.done():
                    self._finish(name, run_id, future)
                    del self._active[name]
                    reaped.append(name)
            if self.managed_available or self.coordinator.active:
                self.coordinator.tick()
            through = self.latest_seq()
            candidates = self._db.execute(
                "SELECT * FROM workers WHERE active IS NULL AND NOT cancelled AND NOT paused AND cursor<? ORDER BY name",
                (through,)
            ).fetchall()
            for row in candidates:
                worker = self._worker(row)
                name = worker["name"]
                events = [self._event(e) for e in self._addressed(name, worker["cursor"], through)]
                if not events:
                    self._db.execute("UPDATE workers SET cursor=? WHERE name=?", (through, name))
                    continue
                if worker["turns"] >= self.max_turns:
                    with self._txn():
                        self._db.execute("UPDATE workers SET cursor=? WHERE name=?", (through, name))
                        if self._member_states([name])[0]["latest_status"] != "limited":
                            self._insert(name, ["coordinator"], "Turn limit reached; no provider call was made.",
                                         "limited", "board")
                    continue
                if len(self._active) + int(self.coordinator.active is not None) >= self.max_workers:
                    continue
                try:
                    self.ensure_worktree(worker)
                except (OSError, RuntimeError, ValueError) as exc:
                    with self._txn():
                        self._db.execute("UPDATE workers SET cursor=? WHERE name=?", (through, name))
                        self._insert(name, ["coordinator"], "Worktree recovery blocked. Check its saved revision and path.",
                                     "blocked", "board")
                    continue
                run_id = uuid.uuid4().hex
                cancel = threading.Event()
                request = {**worker, "actor": name, "active": run_id, "run_id": run_id, "events": events,
                           "attempt": worker["turns"] + 1, "cancel_event": cancel,
                           "timeout": worker["timeout"] or self.worker_timeout,
                           "provider_event": lambda event, run_id=run_id: self.capture_provider_event(run_id, event)}
                with self._txn():
                    self._db.execute("UPDATE workers SET cursor=?,active=?,turns=turns+1,archive_since=NULL WHERE name=?",
                                     (through, run_id, name))
                    self.usage.begin(request)
                    self._insert(name, [], "", "running")
                try:
                    future = self._pool.submit(self.runner, request)
                except Exception as exc:
                    future = concurrent.futures.Future()
                    future.set_exception(exc)
                self._active[name] = (run_id, future, cancel)
                future.add_done_callback(lambda _: self.changed.set())
                launched.append(name)
            self._detect_stalls()
            return {"launched": launched, "reaped": reaped}

    @staticmethod
    def _allowed(path, patterns):
        parts = PurePosixPath(path).parts
        if not parts or any(part.lower() == ".git" for part in parts):
            return False
        return any(fnmatchcase(path, pat) if any(c in pat for c in "*?[")
                   else path == pat.rstrip("/") or path.startswith(pat.rstrip("/") + "/")
                   for pat in patterns)

    def preview_merge(self, worker_name):
        with self._lock:
            worker = self._get(worker_name)
            if worker["role"] == "verifier":
                raise ValueError("verifiers cannot be merged")
            if worker["workspace"] == "inherit":
                raise ValueError("an inherited read-only workspace cannot be merged")
            if worker["cancelled"]:
                raise ValueError("cancelled workers cannot be merged")
            if worker["active"]:
                raise RuntimeError("worker run must finish before merge review")
            self.ensure_worktree(worker)
            location = worker["repo_path"]
            revision = self._git(location, "rev-parse", "HEAD").strip()
            base = self._git(self.repo_path, "rev-parse", "HEAD").strip()
            return Integration(self).preview(worker_name, base, revision, worker["allowed_paths"])

    def merge(self, worker_name, expected_revision=None, expected_base_revision=None):
        """Explicit operator action only; approve the exact previewed revision."""
        with self._lock:
            return self.merge_candidate(self.preview_merge(worker_name), expected_revision, expected_base_revision)

    def integration_blocker(self, base_revision):
        with self._lock:
            if self._git(self.repo_path, "status", "--porcelain"):
                return "target worktree is not clean"
            if self._git(self.repo_path, "rev-parse", "HEAD").strip() != base_revision:
                return "target base changed"
            return None

    def merge_candidate(self, review, expected_revision=None, expected_base_revision=None):
        if not expected_revision:
            raise ValueError("explicit expected_revision required")
        with self._lock:
            if expected_revision != review["revision"]:
                raise ValueError("worker revision changed")
            if expected_base_revision is not None and expected_base_revision != review["base_revision"]:
                raise ValueError("target base changed")
            blocker = self.integration_blocker(review["base_revision"])
            if blocker:
                raise ValueError(blocker)
            Integration(self).fast_forward(review["base_revision"], review["revision"])
            plan_ids = (review["plan_id"],) if review.get("plan_id") else ()
            self.post("operator", [], f"Merged {review['worker']} at {review['revision']}", "merged", plan_ids=plan_ids)
            return review

    def close(self):
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._event_ready.notify_all()
            if self.coordinator.active:
                self.coordinator.active[2].set()
        self._pool.shutdown(wait=True)
        with self._lock:
            try:
                for name, (run_id, future, _cancel) in list(self._active.items()):
                    self._finish(name, run_id, future)
                self._active.clear()
                if self.coordinator.active:
                    run_id, future, _, _ = self.coordinator.active
                    self.coordinator.finish(run_id, future)
                    self.coordinator.active = None
            finally:
                self._db.close()
                self._file.close()
