import os
import sqlite3
from contextlib import closing
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

from engine import Engine
from runner import run_process


def git(path, *args):
    return subprocess.check_output(["git", "-C", str(path), *args], text=True, stderr=subprocess.STDOUT).strip()


class EngineTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.repo = self.root / "repo"
        self.repo.mkdir()
        self.db = self.root / "board.sqlite"
        git(self.repo, "init")
        git(self.repo, "config", "user.name", "Swarm Test")
        git(self.repo, "config", "user.email", "swarm@example.invalid")
        (self.repo / "allowed.txt").write_text("base")
        (self.repo / "other.txt").write_text("base")
        git(self.repo, "add", ".")
        git(self.repo, "commit", "-m", "initial")
        self.engine = None
        self.release = threading.Event()

    def tearDown(self):
        self.release.set()
        if self.engine:
            self.engine.close()
        self.tmp.cleanup()

    def engine_with(self, runner, max_workers=4):
        self.engine = Engine(self.db, self.repo, runner, max_workers)
        return self.engine

    @staticmethod
    def spawn(engine, name="builder"):
        return engine.spawn(name, "implementation", "make a local test change", ["allowed.txt"], "mock", "fake")

    def pump(self, until):
        for _ in range(500):
            self.engine.tick()
            if until():
                return
            time.sleep(.002)
        self.fail("condition did not arrive within one second")

    def test_persistence_and_no_coordinator_or_unaddressed_wake(self):
        calls = []
        def run(request):
            calls.append(request)
            return {"session_id": "abc", "content": "first", "mentions": ["coordinator"], "status": "waiting"}
        engine = self.engine_with(run)
        self.spawn(engine)
        with self.assertRaises(ValueError):
            self.spawn(engine, "coordinator")
        engine.post("coordinator", [], "unaddressed")
        engine.post("coordinator", ["coordinator"], "self note")
        self.pump(lambda: any(e["status"] == "waiting" for e in engine.read()))
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0]["actor"], "builder")
        self.assertEqual(engine.members()[0]["session_id"], "abc")
        rows = engine.read()
        self.assertEqual([r["seq"] for r in rows], sorted({r["seq"] for r in rows}))
        engine.close()
        engine = self.engine_with(run)
        self.assertEqual(engine.read(), rows)
        self.assertEqual(engine.tick()["launched"], [])
        self.assertGreater(engine.post("other", [], "persistent"), rows[-1]["seq"])

    def test_coalesces_mentions_during_active_run_and_passes_session(self):
        started = threading.Event()
        entered = []
        def run(request):
            entered.append(request)
            if len(entered) == 1:
                started.set()
                self.release.wait(3)
            return {"session_id": "saved"}
        engine = self.engine_with(run, max_workers=1)
        self.spawn(engine)
        self.assertEqual(engine.tick()["launched"], ["builder"])
        self.assertTrue(started.wait(2))
        seq1 = engine.post("coordinator", ["builder"], "second")
        seq2 = engine.post("coordinator", ["builder"], "third")
        self.assertEqual(engine.tick()["launched"], [])
        self.release.set()
        self.pump(lambda: len(entered) == 2)
        self.assertEqual([e["seq"] for e in entered[1]["events"]], [seq1, seq2])
        self.assertEqual(entered[1]["session_id"], "saved")
        self.pump(lambda: self.engine.members()[0]["active"] is None)
        self.assertEqual(engine.tick()["launched"], [])

    def test_exclusive_engine_restart_retires_old_claim_but_retains_later_wake(self):
        calls = []
        def run(request):
            calls.append(request)
        engine = self.engine_with(run)
        self.spawn(engine)
        engine.close()
        with closing(sqlite3.connect(self.db)) as db, db:
            claimed = db.execute("SELECT max(seq) FROM events").fetchone()[0]
            db.execute("UPDATE workers SET active='prior-crashed-run',cursor=?", (claimed,))
            db.execute("INSERT INTO events(actor,mentions,content) VALUES('coordinator','[\"builder\"]','later wake')")
        engine = self.engine_with(run)
        self.assertTrue(any(e["status"] == "interrupted" for e in engine.read()))
        with self.assertRaises(RuntimeError):
            Engine(self.db, self.repo, run)
        self.pump(lambda: bool(calls))
        self.assertEqual([e["content"] for e in calls[0]["events"]], ["later wake"])

    def test_failed_runner_is_reaped_without_replaying_claim(self):
        calls = []
        def run(request):
            calls.append(request)
            raise RuntimeError("synthetic failure")
        engine = self.engine_with(run)
        self.spawn(engine)
        self.pump(lambda: any(e["status"] == "failed" for e in engine.read()))
        self.assertIsNone(engine.members()[0]["active"])
        self.assertEqual(engine.tick()["launched"], [])
        self.assertEqual(len(calls), 1)

    def test_merge_requires_exact_explicit_revision_and_valid_scope(self):
        engine = self.engine_with(lambda req: {})
        worker = self.spawn(engine)
        location = Path(worker["repo_path"])
        base = git(self.repo, "rev-parse", "HEAD")
        (location / "allowed.txt").write_text("updated")
        git(location, "add", ".")
        git(location, "commit", "-m", "scoped")
        revision = git(location, "rev-parse", "HEAD")
        self.assertEqual(engine.preview_merge("builder")["paths"], ["allowed.txt"])
        with self.assertRaises(ValueError):
            engine.merge("builder")
        with self.assertRaises(ValueError):
            engine.merge("builder", base)
        self.assertEqual(git(self.repo, "rev-parse", "HEAD"), base)
        review = engine.merge("builder", revision, base)
        self.assertEqual(review["revision"], revision)
        self.assertEqual((self.repo / "allowed.txt").read_text(), "updated")

    def test_verifier_pins_exact_worker_revision(self):
        e = self.engine_with(lambda req: {})
        worktree = Path(self.spawn(e)["repo_path"])
        (worktree / "allowed.txt").write_text("candidate")
        git(worktree, "add", ".")
        git(worktree, "commit", "-m", "candidate")
        notes = e.preview_merge("builder")
        with self.assertRaisesRegex(ValueError, "changed"):
            e.spawn("review", "verifier", "Review", [], "mock", "", "builder", notes["base_revision"])
        reviewer = e.spawn("review", "verifier", "Review", [], "mock", "", "builder", notes["revision"])
        self.assertEqual(git(Path(reviewer["repo_path"]), "rev-parse", "HEAD"), notes["revision"])
        with self.assertRaisesRegex(ValueError, "verifiers"):
            e.preview_merge("review")

    def test_turn_budget_caps_wake_loop(self):
        calls = []
        self.engine = Engine(self.db, self.repo, lambda req: calls.append(req), max_turns=1)
        self.spawn(self.engine)
        self.pump(lambda: len(calls) == 1 and not self.engine.members()[0]["active"])
        self.engine.post("coordinator", ["builder"], "an excess wake")
        self.engine.tick()
        self.assertEqual(len(calls), 1)
        self.assertEqual(self.engine.read()[-1]["status"], "limited")

    def test_last_turn_exhausts_wait_and_cancel_preserves_workspace(self):
        started = threading.Event()
        calls = []

        def run(request):
            calls.append(request["actor"])
            if request["actor"] == "waiter":
                self.engine.post("waiter", ["coordinator"], "Should I continue?", "waiting")
            else:
                started.set()
                request["cancel_event"].wait(5)
            return {"session_id": "saved"}

        self.engine = Engine(self.db, self.repo, run, max_workers=1, max_turns=1)
        engine = self.engine
        self.spawn(engine, "waiter")
        self.pump(lambda: engine.member_summary(["waiter"])[0]["status"] == "limited")
        self.assertFalse(engine.awaiting_reply("waiter"))
        self.assertIn("Turn limit reached", engine.blocked_reason("waiter"))
        with self.assertRaisesRegex(ValueError, "valid recipients"):
            engine.post("waiter", ["unknown"], "Waiting?", "waiting")
        worker = self.spawn(engine, "builder")
        engine.tick()
        self.assertTrue(started.wait(2))
        engine.cancel("builder")
        self.pump(lambda: not engine.member_summary(["builder"])[0]["active"])
        self.assertEqual(engine.member_summary(["builder"])[0]["status"], "cancelled")
        self.assertTrue(Path(worker["repo_path"]).is_dir())
        engine.post("coordinator", ["builder"], "follow-up")
        engine.tick()
        self.assertEqual(calls, ["waiter", "builder"])
        engine.close()
        engine = self.engine_with(run)
        self.assertTrue(engine.is_cancelled("builder"))
        self.assertEqual(engine.tick()["launched"], [])

    def test_closed_waits_alert_once_and_clear_after_a_new_delivery(self):
        engine = self.engine_with(lambda req: {})
        self.spawn(engine, "alpha")
        self.spawn(engine, "beta")
        alpha_seq = engine.post("alpha", ["beta"], "Waiting for beta", "waiting")
        beta_seq = engine.post("beta", ["alpha"], "Waiting for alpha", "waiting")
        # Model a persisted closed component after both requests have been seen.
        with engine._txn():
            engine._db.execute("UPDATE workers SET cursor=?", (beta_seq,))
        engine.tick()
        engine.tick()
        notes = [e["content"] for e in engine.inbox("coordinator")["events"]]
        self.assertEqual(len(notes), 1)
        self.assertIn(f"#{alpha_seq}", notes[0])
        self.assertIn(f"#{beta_seq}", notes[0])
        self.assertTrue(all(member["stalled"] for member in engine.member_summary()))
        engine.post("coordinator", ["alpha"], "Reply with the answer now")
        engine.tick()
        self.assertFalse(any(member["stalled"] for member in engine.member_summary()))

    def test_plan_event_delivery_and_legacy_association(self):
        engine = self.engine_with(lambda req: {})
        self.spawn(engine, "legacy")
        legacy = engine.post("coordinator", ["legacy"], "An old message")
        submission = engine.post("coordinator", [], "Plan review submitted", "plan")
        transition = engine.post("operator", [], "review/check: passed", "plan")
        unrelated = engine.post("coordinator", [], "Plan review submitted")
        engine.associate_members({"legacy": "review"})
        engine.associate_legacy_plans({"review"}, {("review", "check")})
        self.assertEqual({legacy, submission, transition},
                         {event["seq"] for event in engine.read(plan_id="review") if event["seq"] >= legacy})
        self.assertNotIn(unrelated, [event["seq"] for event in engine.read(plan_id="review")])
        cursor = engine.latest_seq()
        received = []
        waiter = threading.Thread(target=lambda: received.append(engine.wait_for_events(cursor, "review", timeout=2)))
        waiter.start()
        engine.publish_plan_event("other:pass", "other", "Different plan", "passed")
        engine.publish_plan_event("review:implementing", "review", "Routine status", "implementing")
        engine.post("operator", [], "debug detail")
        seq = engine.publish_plan_event("review:pass", "review", "Verified result", "passed")
        self.assertEqual(engine.publish_plan_event("review:pass", "review", "Verified result", "passed"), seq)
        waiter.join(3)
        self.assertFalse(waiter.is_alive())
        self.assertEqual([row["seq"] for row in received[0]["events"]], [seq])
        self.assertFalse(received[0]["timed_out"])
        self.assertTrue(engine.wait_for_events(received[0]["next_seq"], timeout=0)["timed_out"])

    def test_paused_session_does_not_wake_until_explicitly_resumed(self):
        calls = []

        def run(request):
            calls.append(request)
            if len(calls) == 1:
                return {"status": "paused", "session_id": "saved", "content": "[quota] paused"}
            return {"session_id": request["session_id"]}

        engine = self.engine_with(run)
        created = engine.spawn("builder", "implementation", "brief", ["allowed.txt"], "codex", "prior",
                               reasoning_effort="low", timeout=123)
        self.pump(lambda: engine.member_summary(["builder"])[0]["status"] == "paused")
        engine.post("coordinator", ["builder"], "pending until resumed")
        self.assertEqual(engine.tick()["launched"], [])
        engine.resume("builder", "next", "medium", {"model": "coordinator", "reasoning_effort": "high"})
        self.pump(lambda: len(calls) == 2)
        self.assertEqual(calls[1]["session_id"], "saved")
        self.assertEqual(calls[1]["repo_path"], created["repo_path"])
        self.assertEqual((calls[1]["model"], calls[1]["reasoning_effort"], calls[1]["timeout"]), ("next", "medium", 123))
        self.assertIn("pending until resumed", [item["content"] for item in calls[1]["events"]])
        history = engine._db.execute("SELECT prior_model,model FROM worker_route_history").fetchone()
        self.assertEqual(tuple(history), ("prior", "next"))

    def test_cancellation_reaps_a_live_descendant_and_releases_the_slot(self):
        stamp = self.root / "tick.txt"
        descendant = (
            "from pathlib import Path\nimport sys,time\n"
            "for i in range(200):\n Path(sys.argv[1]).write_text(str(i))\n time.sleep(.05)\n"
        )
        wrapper = "import subprocess,sys; subprocess.call(sys.argv[1:])"
        argv = [sys.executable, "-c", wrapper, sys.executable, "-c", descendant, str(stamp)]
        successor = threading.Event()

        def run(request):
            if request["actor"] == "builder":
                return run_process({**request, "backend": "codex"}, argv, os.environ, "", 9)
            successor.set()
            return {}

        engine = self.engine_with(run, max_workers=1)
        worker = self.spawn(engine)
        self.spawn(engine, "successor")
        engine.tick()
        try:
            for _ in range(120):
                if stamp.exists():
                    break
                time.sleep(.025)
            self.assertTrue(stamp.exists())
            self.assertEqual(engine.member_summary(["successor"])[0]["status"], "queued")
            self.assertFalse(successor.is_set())
        finally:
            engine.cancel("builder")
        self.pump(successor.is_set)
        self.assertTrue(Path(worker["repo_path"]).is_dir())
        self.assertFalse(engine.member_summary(["builder"])[0]["active"])
        last = stamp.read_text()
        time.sleep(.15)
        self.assertEqual(stamp.read_text(), last)

    def test_denies_hidden_out_of_scope_edit_even_if_reverted(self):
        engine = self.engine_with(lambda req: {})
        location = Path(self.spawn(engine)["repo_path"])
        (location / "other.txt").write_text("out of scope")
        git(location, "add", ".")
        git(location, "commit", "-m", "outside")
        (location / "other.txt").write_text("base")
        (location / "allowed.txt").write_text("updated")
        git(location, "add", ".")
        git(location, "commit", "-m", "net scoped")
        revision = git(location, "rev-parse", "HEAD")
        with self.assertRaisesRegex(ValueError, "outside worker scope"):
            engine.merge("builder", revision)
        self.assertEqual((self.repo / "allowed.txt").read_text(), "base")


class LauncherTest(unittest.TestCase):
    def test_stderr_is_drained_and_only_diagnostic_category_retained(self):
        payload = (
            "import json,sys; print(json.dumps({'type':'thread.started','thread_id':'saved'}),flush=True); "
            "sys.stderr.write('x'*262144+'\\nHTTP 429 Bearer secret-value https://example.invalid/open/private'); "
            "raise SystemExit(1)"
        )
        req = {"backend": "codex", "repo_path": os.getcwd()}
        result = run_process(req, [sys.executable, "-c", payload], os.environ, "", 5)
        self.assertEqual((result["status"], result["session_id"]), ("paused", "saved"))
        self.assertIn("[quota]", result["content"])
        self.assertNotIn("secret-value", result["content"])
        self.assertNotIn("example.invalid", result["content"])

if __name__ == "__main__":
    unittest.main()
