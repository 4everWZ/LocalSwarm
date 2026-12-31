"""Durable coordinator state and provider-reported turn receipts on the existing board database."""
from __future__ import annotations

import concurrent.futures
import json
import queue
import threading
import time
import uuid

TOKEN_FIELDS = ("input_tokens", "cached_input_tokens", "output_tokens",
                "reasoning_output_tokens", "total_tokens")
# Match actionable decisions, not routine lifecycle events or model messages.
_ACTIONABLE = """(
    (e.source='plan' AND e.status IN ('blocked','passed','needs_reverify','integrated','canceled'))
 OR (e.source='board' AND e.actor<>'coordinator' AND e.status IS NOT 'done'
       AND EXISTS (SELECT 1 FROM json_each(e.mentions) WHERE value='coordinator'))
 OR (e.source='scheduler' AND e.status IN ('done','completed','interrupted','cancelled') AND EXISTS
       (SELECT 1 FROM workers w WHERE w.name=e.actor AND w.plan_id IS NULL))
 OR (e.source='coordinator_input' AND NOT EXISTS
       (SELECT 1 FROM coordinator_commands c WHERE c.seq=e.seq AND c.steer_status IS NOT NULL))
)"""


class TurnUsage:
    def __init__(self, db):
        self.db = db
        db.executescript("""
            CREATE TABLE IF NOT EXISTS turn_usage(
                run_id TEXT PRIMARY KEY, actor TEXT NOT NULL, plan_id TEXT,
                task_id TEXT, plan_attempt INTEGER, attempt INTEGER NOT NULL,
                model TEXT NOT NULL, reasoning_effort TEXT, backend TEXT NOT NULL,
                started REAL NOT NULL, finished REAL, status TEXT NOT NULL,
                session_id TEXT, turn_id TEXT, usage TEXT, provider_status TEXT, provider_model TEXT
            );
            CREATE INDEX IF NOT EXISTS turn_usage_plan ON turn_usage(plan_id,started);
        """)
        columns = {row["name"] for row in db.execute("PRAGMA table_info(turn_usage)")}
        for name in ("provider_status","provider_model"):
            if name not in columns:
                db.execute(f"ALTER TABLE turn_usage ADD COLUMN {name} TEXT")

    @staticmethod
    def counts(value):
        if not isinstance(value, dict):
            return None
        out = {key: value[key] for key in TOKEN_FIELDS
               if type(value.get(key)) is int and value[key] >= 0}
        return out or None

    def begin(self, req):
        self.db.execute("""INSERT INTO turn_usage
            (run_id,actor,plan_id,task_id,plan_attempt,attempt,model,reasoning_effort,backend,started,status,session_id)
            VALUES(?,?,?,?,?,?,?,?,?,?,'running',?)""",
            (req["run_id"], req["actor"], req.get("plan_id"), req.get("task_id"),
             req.get("plan_attempt"), req["attempt"], req["model"], req.get("reasoning_effort"),
             req["backend"], time.time(), req.get("session_id")))

    def capture(self, run_id, event):
        if not isinstance(event, dict):
            return
        usage = self.counts(event.get("usage"))
        session = event.get("session_id")
        turn = event.get("turn_id")
        status, model = event.get("status"), event.get("model")
        self.db.execute("""UPDATE turn_usage SET session_id=coalesce(?,session_id),
            turn_id=coalesce(?,turn_id),usage=coalesce(?,usage),
            provider_status=coalesce(?,provider_status),provider_model=coalesce(?,provider_model)
            WHERE run_id=? AND status='running'""",
            (session if isinstance(session, str) else None, turn if isinstance(turn, str) else None,
             json.dumps(usage) if usage else None,
             status if isinstance(status,str) else None,model if isinstance(model,str) else None,run_id))

    def finish(self, run_id, status, result=None):
        # A runner's scheduling state ("waiting", "done", etc.) is not the
        # provider's terminal status. Preserve the actual provider notification.
        if isinstance(result,dict):
            receipt={**result, "status":result.get("provider_status")}
            self.capture(run_id, receipt)
        self.db.execute("UPDATE turn_usage SET status=?,finished=? WHERE run_id=? AND status='running'",
                        (status, time.time(), run_id))

    def reconcile(self):
        self.db.execute("UPDATE turn_usage SET status='interrupted',finished=? WHERE status='running'", (time.time(),))

    def summary(self, plan_id=None):
        where, args = (" WHERE plan_id=?", (plan_id,)) if plan_id is not None else ("", ())
        rows = self.db.execute("SELECT * FROM turn_usage" + where + " ORDER BY started DESC,run_id", args).fetchall()
        totals = {key: None for key in TOKEN_FIELDS}
        samples = {key: 0 for key in TOKEN_FIELDS}
        known = 0
        recent = []
        for i, row in enumerate(rows):
            data = dict(row)
            usage = json.loads(data["usage"]) if data["usage"] else None
            known += usage is not None
            for key, count in (usage or {}).items():
                totals[key] = (totals[key] or 0) + count
                samples[key] += 1
            if i < 100:
                data["usage"] = usage
                data["duration_seconds"] = (max(0, data["finished"] - data["started"])
                                            if data["finished"] is not None and data["status"]!="interrupted" else None)
                recent.append(data)
        return {"attempt_count": len(rows), "known_attempts": known, "unknown_attempts": len(rows)-known,
                "totals": totals, "measured_attempts": samples, "attempts": recent,
                "has_more": len(rows)>100}


class ManagedCoordinator:
    """One operator-bound read-only Codex thread; the Engine owns dispatch and locking."""

    def __init__(self, engine):
        self.engine, self.db = engine, engine._db
        self.active = None
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS coordinator_state(
                id INTEGER PRIMARY KEY CHECK(id=1), enabled INTEGER NOT NULL,
                model TEXT NOT NULL, reasoning_effort TEXT NOT NULL, brief TEXT NOT NULL,
                cursor INTEGER NOT NULL, phase TEXT NOT NULL, session_id TEXT, turn_id TEXT,
                run_id TEXT, reason TEXT, attempts INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS coordinator_commands(
                request_id TEXT PRIMARY KEY, kind TEXT NOT NULL, payload TEXT NOT NULL,
                seq INTEGER, steer_status TEXT, queued_run TEXT
            );
        """)
        if "queued_run" not in {r["name"] for r in self.db.execute("PRAGMA table_info(coordinator_commands)")}:
            self.db.execute("ALTER TABLE coordinator_commands ADD COLUMN queued_run TEXT")

    def row(self):
        return self.db.execute("SELECT * FROM coordinator_state WHERE id=1").fetchone()

    def reconcile(self):
        row = self.row()
        if row and row["run_id"]:
            self.db.execute("""UPDATE coordinator_commands SET steer_status='unknown'
                WHERE queued_run=? AND steer_status IS NULL""",(row["run_id"],))
            self.db.execute("""UPDATE coordinator_state SET phase='blocked',run_id=NULL,
                reason='Interrupted provider turn; claimed input will not be replayed. Resume explicitly.'
                WHERE id=1""")
            self.engine._insert("coordinator", [], "Managed coordinator interrupted; resume explicitly.",
                                "coordinator_blocked", "coordinator_runtime")

    def pending(self, row, limit=None, through=None):
        if row is None:
            return []
        sql = "SELECT e.* FROM events e WHERE e.seq>? AND " + _ACTIONABLE
        args = [row["cursor"]]
        if through is not None:
            sql += " AND e.seq<=?"
            args.append(through)
        sql += " ORDER BY e.seq"
        if limit is not None:
            sql += " LIMIT ?"
            args.append(limit)
        events = [self.engine._event(e) for e in self.db.execute(sql, args)]
        # A worker's done post is not a provider receipt. Deliver its actual
        # public summary only with the corresponding reaped scheduler event.
        for event in events:
            if event["source"]=="scheduler" and event["status"]=="done":
                post = self.db.execute("""SELECT seq,content FROM events WHERE actor=? AND source='board'
                    AND status='done' AND seq<? AND seq>(SELECT coalesce(max(seq),0)
                    FROM events WHERE actor=? AND status='running' AND seq<?)
                    ORDER BY seq DESC LIMIT 1""",(event["actor"],event["seq"],event["actor"],event["seq"])).fetchone()
                if post:
                    event["content"] = f"Worker completed (board post #{post['seq']}): " + post["content"]
        return events

    def status(self):
        r = self.row()
        if r is None:
            return {"enabled": False, "phase": "disabled", "cursor": 0, "pending_events": 0,
                    "model": None, "reasoning_effort": None, "session_id": None,
                    "turn_id": None, "run_id": None, "reason": None, "attempts": 0}
        data = {k: r[k] for k in ("enabled","phase","cursor","model","reasoning_effort","session_id",
                                "turn_id","run_id","reason","attempts")}
        data["enabled"] = bool(data["enabled"])
        data["pending_events"] = self.db.execute(
            "SELECT count(*) FROM events e WHERE e.seq>? AND " + _ACTIONABLE,(r["cursor"],)).fetchone()[0]
        if data["enabled"] and data["phase"] == "idle" and data["pending_events"]:
            data["phase"] = "queued"
        return data

    def replay(self, request_id, kind, payload):
        if not isinstance(request_id,str) or not request_id.strip() or len(request_id)>120:
            raise ValueError("request_id is required and must be at most 120 characters")
        encoded = json.dumps(payload, sort_keys=True, ensure_ascii=False)
        old = self.db.execute("SELECT * FROM coordinator_commands WHERE request_id=?", (request_id,)).fetchone()
        if old:
            if old["kind"] != kind or old["payload"] != encoded:
                raise ValueError("request_id already used for a different coordinator command")
            return True
        return False

    def receipt(self, request_id):
        row=self.db.execute("SELECT request_id,kind,seq,steer_status FROM coordinator_commands WHERE request_id=?",
                            (request_id,)).fetchone()
        return dict(row) if row else None

    def _once(self, request_id, kind, payload):
        if self.replay(request_id,kind,payload):
            return False
        self.db.execute("INSERT INTO coordinator_commands(request_id,kind,payload) VALUES(?,?,?)",
                        (request_id,kind,json.dumps(payload,sort_keys=True,ensure_ascii=False)))
        return True

    def start(self, model, effort, brief, request_id):
        if not brief.strip():
            raise ValueError("coordinator brief is required")
        if not self._once(request_id, "start", [model,effort,brief]):
            return self.status()
        row = self.row()
        if row and (row["model"],row["reasoning_effort"],row["brief"]) != (model,effort,brief):
            raise ValueError("existing managed thread has a different assignment; do not replace it implicitly")
        if row and row["run_id"]:
            raise ValueError("coordinator turn already running")
        if not row:
            self.db.execute("""INSERT INTO coordinator_state
                (id,enabled,model,reasoning_effort,brief,cursor,phase)
                VALUES(1,1,?,?,?,?,'idle')""", (model,effort,brief,self.engine.latest_seq()))
        else:
            self.db.execute("UPDATE coordinator_state SET enabled=1,phase='idle',reason=NULL WHERE id=1")
        seq = self.engine._insert("operator", ["coordinator"],
                                  brief if row is None else "Resume the owned coordinator. Reconcile actual task states before acting.",
                                  "coordinator_start", "coordinator_input")
        self.db.execute("UPDATE coordinator_commands SET seq=? WHERE request_id=?", (seq,request_id))
        return self.status()

    def message(self, content, request_id):
        if self.replay(request_id,"message",content):
            return self.status(), None
        row = self.row()
        if row is None or not row["enabled"]:
            raise ValueError("start the managed coordinator explicitly first")
        if not content.strip():
            raise ValueError("coordinator input is empty")
        if not self._once(request_id,"message",content):
            return self.status(), None
        seq = self.engine._insert("operator", ["coordinator"], content, "coordinator_message", "coordinator_input")
        self.db.execute("UPDATE coordinator_commands SET seq=?,queued_run=? WHERE request_id=?",
                        (seq,row["run_id"] if self.active else None,request_id))
        return self.status(), {"seq":seq,"content":content} if self.active else None

    def stop(self, request_id):
        if not self._once(request_id,"stop",None):
            return self.status(), False
        row = self.row()
        if row:
            self.db.execute("UPDATE coordinator_state SET enabled=0,phase='disabled',reason='Stopped by operator' WHERE id=1")
            seq=self.engine._insert("operator", [], "Managed coordinator stopped.", "coordinator_stopped", "coordinator_runtime")
            self.db.execute("UPDATE coordinator_commands SET seq=? WHERE request_id=?",(seq,request_id))
        return self.status(), True

    def provider_event(self, run_id, event):
        row = self.row()
        if not isinstance(event,dict) or not row or row["run_id"] != run_id:
            return
        sid,tid = event.get("session_id"),event.get("turn_id")
        if isinstance(sid,str) and row["session_id"] and sid!=row["session_id"]:
            self.db.execute("UPDATE coordinator_state SET reason='Provider changed the bound session; reconcile explicitly.' WHERE id=1")
            return
        self.db.execute("""UPDATE coordinator_state SET session_id=coalesce(?,session_id),
            turn_id=coalesce(?,turn_id) WHERE id=1""",
                        (sid if isinstance(sid,str) else None,tid if isinstance(tid,str) else None))
        seq,status=event.get("steer_seq"),event.get("steer_status")
        if type(seq) is int and status in ("accepted","unknown"):
            update = self.db.execute("""UPDATE coordinator_commands SET steer_status=?
                WHERE seq=? AND queued_run=? AND kind='message' AND steer_status IS NULL""",(status,seq,run_id))
            if update.rowcount:
                self.engine._insert("coordinator", [], f"Owner input #{seq}: provider steer {status}.",
                                    "coordinator_steer_"+status, "coordinator_runtime")
                if status=="unknown":
                    self.db.execute("UPDATE coordinator_state SET reason='Steer delivery uncertain; reconcile before resuming.' WHERE id=1")

    def has_work(self):
        row = self.row()
        return bool(self.active or (row and row["enabled"] and row["phase"]=="idle" and self.pending(row,1)))

    def finish(self, run_id, future):
        try:
            result = future.result() or {}
            if not isinstance(result,dict):
                raise ValueError("invalid coordinator receipt")
            status=result.get("status") or "completed"
            if not isinstance(status,str):
                raise ValueError("invalid status")
        except Exception:
            result,status={},"failed"
        row=self.row()
        with self.engine._txn():
            self.engine.usage.finish(run_id,status,result)
            if not row or row["run_id"]!=run_id:
                return
            self.provider_event(run_id,result)
            row=self.row()
            uncertain = row["reason"] in ("Steer delivery uncertain; reconcile before resuming.",
                                          "Provider changed the bound session; reconcile explicitly.")
            blocked=uncertain or status not in ("completed","waiting","done")
            if blocked:
                self.db.execute("""UPDATE coordinator_commands SET steer_status='unknown'
                    WHERE queued_run=? AND steer_status IS NULL""",(run_id,))
            phase="disabled" if not row["enabled"] else ("blocked" if blocked else "idle")
            reason=(row["reason"] if uncertain or not row["enabled"] else
                    (str(result.get("content") or status)[:500] if blocked else None))
            self.db.execute("UPDATE coordinator_state SET phase=?,run_id=NULL,reason=? WHERE id=1",(phase,reason))
            self.engine._insert("coordinator", [], reason or "Managed coordinator turn completed.",
                                "coordinator_"+phase, "coordinator_runtime")

    def tick(self):
        if self.active:
            run_id,future,cancel,steer=self.active
            if not future.done():
                return
            self.finish(run_id,future)
            self.active=None
        row=self.row()
        if not row or not row["enabled"] or row["phase"]!="idle":
            return
        if len(self.engine._active)>=self.engine.max_workers:
            return
        through=self.engine.latest_seq()
        events=self.pending(row,limit=26,through=through)
        if not events:
            # All rows in the inspected range are immutable/non-actionable.
            # Advance without making a provider turn, as worker claims do.
            if through>row["cursor"]:
                with self.engine._txn():
                    self.db.execute("UPDATE coordinator_state SET cursor=? WHERE id=1",(through,))
            return
        if len(events)>25:
            events=events[:25]
            through=events[-1]["seq"]
        run_id=uuid.uuid4().hex
        cancel=threading.Event()
        steer=queue.Queue()
        req={"actor":"coordinator","role":"coordinator","workspace":"inherit","backend":"codex",
             "model":row["model"],"reasoning_effort":row["reasoning_effort"],"brief":row["brief"],
             "coordinator":{"model":row["model"],"reasoning_effort":row["reasoning_effort"]},
             "repo_path":str(self.engine.repo_path),"allowed_paths":[],"plan_id":None,
             "session_id":row["session_id"],"run_id":run_id,"active":run_id,"attempt":row["attempts"]+1,
             "timeout":self.engine.worker_timeout,"events":events,"cancel_event":cancel,"steer_queue":steer,
             "provider_event":lambda event: self.engine.capture_provider_event(run_id,event,managed=True)}
        with self.engine._txn():
            self.db.execute("""UPDATE coordinator_state SET cursor=?,phase='running',run_id=?,turn_id=NULL,
                attempts=attempts+1,reason=NULL WHERE id=1""",(through,run_id))
            self.engine.usage.begin(req)
            self.engine._insert("coordinator", [], "", "coordinator_running", "coordinator_runtime")
        try:
            future=self.engine._pool.submit(self.engine.runner,req)
        except Exception as exc:
            future=concurrent.futures.Future(); future.set_exception(exc)
        self.active=(run_id,future,cancel,steer)
        future.add_done_callback(lambda _: self.engine.changed.set())
