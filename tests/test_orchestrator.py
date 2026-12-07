import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from engine import Engine
from orchestrator import Orchestrator
from swarm import Service


def git(path, *args):
    return subprocess.check_output(["git", "-C", str(path), *args], stderr=subprocess.STDOUT, text=True).strip()


def item(task_id, path=None, dependencies=(), attempts=2):
    return dict(id=task_id, dependencies=list(dependencies), role="implementation", backend="mock", model="mock-test",
                allowed_paths=[path or task_id + ".txt"], criterion=f"Check {task_id} file", max_attempts=attempts)


class OrchestratorTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.repo = self.root / "repo"
        self.repo.mkdir()
        git(self.repo, "init")
        git(self.repo, "config", "user.name", "Swarm Test")
        git(self.repo, "config", "user.email", "swarm@example.invalid")
        (self.repo / "base.txt").write_text("base")
        git(self.repo, "add", ".")
        git(self.repo, "commit", "-m", "initial")
        self.tasks = {}
        self.seen = []
        self.cancel_report = False
        self.eng = Engine(self.root / "eng.sqlite", self.repo, self.runner)
        self.orch = Orchestrator(self.root / "plan.sqlite", self.eng)

    def tearDown(self):
        self.eng.close()
        self.orch.close()
        self.tmp.cleanup()

    def runner(self, req):
        path = Path(req["repo_path"])
        plan_id, task_id, attempt = req["brief"].split("plan_id=")[1].split(".")[0].split("; ")
        task_id = task_id.split("=")[1]
        attempt = int(attempt.split("=")[1])
        self.seen.append((task_id, req["role"], attempt))
        if self.cancel_report:
            return {"content": "ready pass SHA claims in free text do not count"}
        if req["role"] == "verifier":
            self.assertEqual(git(path, "rev-parse", "HEAD"), req["base_revision"])
            self.assertEqual((path / (task_id + ".txt")).read_text(), task_id)
            verdict = "rework" if task_id == "redo" and attempt == 1 else "pass"
            out = self.orch.report(plan_id, task_id, req["actor"], req["base_revision"], verdict, "read file")
            self.assertTrue(out["accepted"])
        else:
            (path / (task_id + ".txt")).write_text(task_id)
            git(path, "add", ".")
            git(path, "commit", "-m", f"implement {task_id}")
            self.orch.report(plan_id, task_id, req["actor"], git(path, "rev-parse", "HEAD"), "ready", "wrote file")
        return {"session_id": f"id-{attempt}"}

    def pump(self, predicate):
        for _ in range(750):
            self.orch.tick()
            self.eng.tick()
            if predicate():
                return
            time.sleep(.002)
        self.fail(f"condition not reached: {self.orch.plans()}")

    def task(self, task_id):
        return next(t for t in self.orch.summary("p")["tasks"] if t["id"] == task_id)

    def integrate(self, task_id):
        t = self.task(task_id)
        review = self.eng.preview_merge(t["worker"])
        self.assertTrue(self.orch.require_merge_ready(t["worker"], review["revision"]))
        self.eng.merge(t["worker"], review["revision"], review["base_revision"])

    def test_dependency_waits_for_explicit_integration_and_no_free_text_reports(self):
        self.orch.create("p", [item("second", dependencies=["first"]), item("first")], "seed")
        self.pump(lambda: self.task("first")["status"] == "passed")
        self.assertFalse((self.repo / "first.txt").exists())
        self.assertEqual(self.task("second")["waiting_on"], ["first"])
        self.assertEqual(self.orch.summary("p")["status"], "waiting_for_integration")
        self.integrate("first")
        self.pump(lambda: self.task("second")["status"] == "passed")
        self.assertFalse((self.repo / "second.txt").exists())
        self.assertEqual(self.orch.plans()[0]["status"], "passed")

    def test_archive_retains_dirty_tree_and_restores_interrupted_archive(self):
        self.orch.create("p", [item("first")])
        self.pump(lambda: self.task("first")["status"] == "passed")
        self.assertEqual(self.orch.archive_candidates(), {})
        task = self.task("first")
        self.integrate("first")
        builder, verifier = task["worker"], task["verifier"]
        member = self.eng._get(builder)
        build_path = Path(member["repo_path"])
        verify_path = Path(self.eng._get(verifier)["repo_path"])
        (self.repo / ".git" / "info" / "exclude").write_text("ignored.tmp\n")
        (verify_path / "ignored.tmp").write_text("preserve this")

        candidates = self.orch.archive_candidates()
        self.assertEqual(candidates, {builder: task["revision"], verifier: task["revision"]})
        self.eng.maintain_worktrees(candidates, 100, 7)
        self.eng.maintain_worktrees(candidates, 106, 7)
        self.assertTrue(build_path.is_dir())
        self.eng.maintain_worktrees(candidates, 107, 7, dry_run=True)
        self.assertTrue(build_path.is_dir())
        self.eng.maintain_worktrees(candidates, 107, 7)
        self.assertFalse(build_path.exists())
        self.assertTrue((verify_path / "ignored.tmp").is_file())
        self.assertEqual(git(self.repo, "rev-parse", self.eng._archive_ref(member)), task["revision"])
        self.assertTrue(self.task("first")["integrated"])

        # Crash after git removed the worktree but before its last DB update.
        self.eng._db.execute("UPDATE workers SET archive_state='archiving' WHERE name=?", (builder,))
        self.eng.close()
        self.orch.close()
        resumed = []

        def resume(req):
            resumed.append((req["session_id"], req["repo_path"], git(req["repo_path"], "rev-parse", "HEAD")))
            return {"session_id": req["session_id"], "status": "waiting"}

        self.eng = Engine(self.root / "eng.sqlite", self.repo, resume)
        self.orch = Orchestrator(self.root / "plan.sqlite", self.eng)
        self.eng.post("coordinator", [builder], "Check one follow-up")
        self.pump(lambda: bool(resumed) and not self.eng._get(builder)["active"])
        self.assertEqual(resumed, [(member["session_id"], str(build_path), task["revision"])])
        self.assertEqual(self.eng._get(builder)["archive_state"], "live")

    def test_external_git_integration_wakes_dependency(self):
        self.orch.create("p", [item("second", dependencies=["first"]), item("first")])
        self.pump(lambda: self.task("first")["status"] == "passed")
        self.assertEqual(self.task("second")["status"], "pending")
        dispatched = threading.Event()

        def observe_dispatch(req):
            if "task_id=second;" in req["brief"]:
                dispatched.set()
            return self.runner(req)

        self.eng.runner = observe_dispatch
        app = Service(self.eng, "owner", "view", orchestrator=self.orch, archive_days=0)
        thread = threading.Thread(target=app.schedule)
        thread.start()
        try:
            git(self.repo, "merge", "--ff-only", self.task("first")["revision"])
            self.assertTrue(dispatched.wait(4), "external HEAD must dispatch the dependent worker")
            self.assertFalse(app.scheduler_failed)
        finally:
            app.stop.set()
            self.eng.changed.set()
            thread.join()
        self.pump(lambda: self.task("second")["status"] == "passed")

    def test_rework_restart_and_duplicate_reports(self):
        self.orch.create("p", [item("redo")])
        self.pump(lambda: self.task("redo")["status"] == "passed")
        t = self.task("redo")
        self.assertEqual(t["attempt"], 2)
        self.assertEqual(self.seen, [("redo","implementation",1),("redo","verifier",1),
                                     ("redo","implementation",2),("redo","verifier",2)])
        self.assertTrue(self.orch.report("p", "redo", t["verifier"], t["revision"], "pass", "read file")["duplicate"])
        self.orch.close()
        self.orch = Orchestrator(self.root / "plan.sqlite", self.eng)
        self.assertEqual(self.orch.tick(), [])
        self.assertEqual(self.task("redo"), t)
        self.assertEqual(len(self.eng.members()), 4)
        old_worker = self.orch._names("p", "redo", 1)[0]
        with self.assertRaises(ValueError):
            self.orch.require_merge_ready(old_worker, t["revision"])
        with self.assertRaises(ValueError):
            self.orch.require_merge_ready(t["worker"], "a" * 40)
        self.assertTrue(self.orch.require_merge_ready(t["worker"], t["revision"]))
        self.assertFalse(self.orch.require_merge_ready("manual", t["revision"]))

    def test_cycle_unknown_dependency_and_wrong_actor_fail(self):
        with self.assertRaises(ValueError):
            self.orch.create("p", [item("self", dependencies=["self"])])
        with self.assertRaises(ValueError):
            self.orch.create("p", [item("self", dependencies=["unknown"])])
        self.orch.create("p", [item("first")])
        self.orch.tick()
        with self.assertRaisesRegex(ValueError, "actor"):
            self.orch.report("p", "first", "spoof", "a"*40, "ready", "free text")

    def test_no_report_blocks_and_propagates_even_if_output_says_pass(self):
        self.cancel_report = True
        self.orch.create("p", [item("first", attempts=1), item("second", dependencies=["first"])])
        self.pump(lambda: self.orch.summary("p")["status"] == "blocked")
        self.assertIn("without a structured report", self.task("first")["evidence"])
        self.assertEqual(self.task("second")["attempt"], 1)
        self.assertEqual(len(self.eng.members()), 1)

    def test_failed_dispatch_stops_at_attempt_limit_and_legacy_block_can_retry(self):
        self.orch.create("p", [item("first", attempts=2)])
        with patch.object(self.eng, "spawn", side_effect=OSError("Worktree unavailable")) as spawn:
            for _ in range(12):
                self.orch.tick()
        task = self.task("first")
        self.assertEqual(spawn.call_count, 2)
        self.assertEqual((task["status"], task["attempt"], task["evidence"]), ("blocked", 2, "Worktree unavailable"))
        with self.orch._transaction():
            self.orch._db.execute("UPDATE tasks SET blocked_from='pending' WHERE plan_id='p' AND id='first'")
        self.assertEqual(self.orch.tick(), [])
        self.assertEqual(self.task("first")["status"], "blocked")
        with self.assertRaisesRegex(ValueError, "attempt changed"):
            self.orch.retry_task("p", "first", {}, None, expected_attempt=1)
        self.orch.retry_task("p", "first", {}, None, expected_attempt=2)
        self.pump(lambda: self.task("first")["status"] == "passed")
        self.assertEqual(self.task("first")["attempt"], 3)

    def test_independent_tasks_schedule_in_deterministic_order(self):
        self.orch.create("p", [item("z"), item("a")])
        changes = self.orch.tick()
        self.assertEqual([x["task_id"] for x in changes], ["a", "z"])
        self.assertEqual(len(self.eng.members()), 2)
        self.orch.close()
        self.orch = Orchestrator(self.root / "plan.sqlite", self.eng)
        self.assertEqual(self.orch.tick(), [])
        self.assertEqual(len(self.eng.members()), 2)

    def test_parallel_integration_reverifies_each_new_base_without_reimplementing(self):
        self.orch.create("p", [item("first"), item("second"), item("third")])
        self.pump(lambda: all(t["status"] == "passed" for t in self.orch.summary("p")["tasks"]))
        original = {t["id"]: t for t in self.orch.summary("p")["tasks"]}
        self.orch.merge(worker_name=original["first"]["worker"], revision=original["first"]["revision"],
                        base_revision=git(self.repo, "rev-parse", "HEAD"))
        for task_id in ("second", "third"):
            source = original[task_id]["revision"]
            self.pump(lambda: self.task(task_id)["status"] == "passed" and self.task(task_id)["revision"] != source
                      and self.task(task_id)["candidate_base"] == git(self.repo, "rev-parse", "HEAD"))
            task = self.task(task_id)
            self.assertEqual(task["source_revision"], source)
            self.assertEqual(task["attempt"], 1)
            with self.assertRaises(ValueError):
                self.orch.merge(task["worker"], source, task["candidate_base"])
            review = self.orch.integration_preview(task["worker"])
            self.assertEqual(review["paths"], [task_id + ".txt"])
            self.assertIn(task_id + ".txt", review["stat"])
            self.orch.merge(task["worker"], review["revision"], review["base_revision"])
        self.assertTrue(all(t["integrated"] for t in self.orch.summary("p")["tasks"]))
        self.assertEqual(sorted((task, attempt) for task, role, attempt in self.seen if role == "implementation"),
                         [("first", 1), ("second", 1), ("third", 1)])
        original_verdicts = {r["verdict"] for r in self.orch.review_history("p", "third")["reports"]
                             if r["revision"] == original["third"]["revision"]}
        self.assertEqual(original_verdicts, {"ready", "pass"})

    def test_reverify_blocks_path_conflict_preserving_original(self):
        self.orch.create("p", [item("first")])
        self.pump(lambda: self.task("first")["status"] == "passed")
        original = self.task("first")
        (self.repo / "first.txt").write_text("external change")
        git(self.repo, "add", "--", "first.txt")
        git(self.repo, "commit", "-m", "external")
        self.pump(lambda: self.task("first")["status"] == "blocked")
        self.assertIn("first.txt", self.task("first")["evidence"])
        self.assertEqual(self.task("first")["source_revision"], original["revision"])
        self.assertEqual(self.task("first")["attempt"], 1)
        self.assertEqual(self.seen, [("first", "implementation", 1), ("first", "verifier", 1)])

    def test_target_advances_cancels_queued_and_running_candidate_verifiers(self):
        def advance():
            git(self.repo, "commit", "--allow-empty", "-m", "External target update")
            self.orch.tick()
            self.assertEqual(self.task("first")["status"], "needs_reverify")
            self.orch.tick()
            self.assertEqual(self.task("first")["status"], "verifying")
            return self.task("first")

        dispatched = []
        started = threading.Event()
        hold = True
        report = False

        def run(req):
            dispatched.append(req["actor"])
            if hold:
                if report:
                    self.runner(req)
                started.set()
                req["cancel_event"].wait(12)
                return {}
            return self.runner(req)

        self.orch.create("p", [item("first")])
        self.pump(lambda: self.task("first")["status"] == "passed")
        original = self.task("first")
        self.eng.runner = run

        queued = advance()
        self.assertEqual(self.eng.member_summary([queued["verifier"]])[0]["status"], "queued")
        running = advance()
        self.assertTrue(self.eng.is_cancelled(queued["verifier"]))
        self.eng.tick()
        self.assertTrue(started.wait(4))
        self.assertNotIn(queued["verifier"], dispatched)
        self.assertEqual(self.task("first")["status"], "verifying")
        cancel = self.eng._active[running["verifier"]][2]
        reported = advance()
        self.assertTrue(cancel.is_set())
        with self.assertRaisesRegex(ValueError, "do not match the scheduled action"):
            self.orch.report("p", "first", running["verifier"], running["revision"], "pass", "Late report")

        started.clear()
        report = True
        self.eng.tick()
        self.assertTrue(started.wait(4))
        self.assertEqual(self.task("first")["status"], "verification_reported")
        cancel = self.eng._active[reported["verifier"]][2]
        latest = advance()
        self.assertTrue(cancel.is_set())
        hold = False
        self.pump(lambda: self.task("first")["status"] == "passed")

        final = self.task("first")
        self.assertEqual((final["attempt"], final["source_revision"], final["revision"]),
                         (1, original["revision"], latest["revision"]))
        history = self.orch.review_history("p", "first")["reports"]
        self.assertIn((reported["verifier"], "pass"), [(r["actor"], r["verdict"]) for r in history])
        self.assertEqual([role for _, role, _ in self.seen].count("implementation"), 1)

    def test_serve_timeout_applies_to_legacy_verifier_and_retry(self):
        state = self.eng.db_path
        self.orch.close()
        self.orch = Orchestrator(state.with_suffix(state.suffix + ".plans"), self.eng)
        self.orch.create("p", [item("first")])
        self.orch.tick()
        self.eng.tick()
        self.eng.close()
        initial = self.task("first")
        self.assertEqual(initial["status"], "ready_for_verification")
        self.orch.close()

        entry = Path(__file__).resolve().parents[1] / "swarm.py"
        subprocess.run([sys.executable, str(entry), "--port", "0", "serve", "--repo", str(self.repo),
                        "--db", str(state), "--owner-file", str(self.root / "owner"),
                        "--worker-timeout", "47", "--idle-seconds", ".1", "--archive-days", "0"],
                       check=True, timeout=30, stdout=subprocess.DEVNULL)
        self.eng = Engine(state, self.repo, self.runner)
        self.orch = Orchestrator(state.with_suffix(state.suffix + ".plans"), self.eng)
        task = self.task("first")
        self.assertEqual((task["status"], task["attempt"]), ("blocked", 2))
        self.assertEqual(self.eng._get(initial["verifier"])["timeout"], 47)
        self.assertEqual(self.eng._get(task["worker"])["timeout"], 47)
        self.assertEqual(self.eng._get(initial["worker"])["timeout"], 300)

    def test_restart_resumes_prepared_candidate_journal(self):
        self.orch.create("p", [item("first")])
        self.pump(lambda: self.task("first")["status"] == "passed")
        (self.repo / "external.txt").write_text("external")
        git(self.repo, "add", "--", "external.txt")
        git(self.repo, "commit", "-m", "external")
        self.orch.tick()
        self.assertEqual(self.task("first")["status"], "needs_reverify")
        original_prepare = self.orch.integration.prepare

        def prepare_then_crash(job, member):
            original_prepare(job, member)
            raise KeyboardInterrupt

        with patch.object(self.orch.integration, "prepare", prepare_then_crash):
            with self.assertRaises(KeyboardInterrupt):
                self.orch.tick()
        job = self.orch._db.execute("SELECT * FROM candidates").fetchone()
        candidate = git(self.repo, "rev-parse", job["ref"])
        self.assertIsNone(job["revision"])
        self.orch.close()
        self.orch = Orchestrator(self.root / "plan.sqlite", self.eng)
        self.pump(lambda: self.task("first")["status"] == "passed")
        self.assertEqual(self.task("first")["revision"], candidate)
        self.assertEqual(self.orch._db.execute("SELECT count(*) FROM candidates").fetchone()[0], 1)

    def test_return_to_candidate_base_replaces_canceled_verifier_after_restart(self):
        self.orch.create("p", [item("first")])
        self.pump(lambda: self.task("first")["status"] == "passed")
        original = self.task("first")
        target_branch = git(self.repo, "branch", "--show-current")
        git(self.repo, "branch", "alternate-target")
        git(self.repo, "commit", "--allow-empty", "-m", "Advance the target")
        self.orch.tick()
        self.orch.tick()
        queued = self.task("first")
        self.assertEqual(queued["status"], "verifying", queued)
        self.assertEqual(self.eng.member_summary([queued["verifier"]])[0]["status"], "queued")

        git(self.repo, "switch", "alternate-target")
        git(self.repo, "commit", "--allow-empty", "-m", "Advance the alternate target")
        self.orch.tick()
        self.assertTrue(self.eng.is_cancelled(queued["verifier"]))
        self.assertEqual(self.task("first")["status"], "needs_reverify")
        git(self.repo, "switch", target_branch)
        self.assertEqual(git(self.repo, "rev-parse", "HEAD"), queued["candidate_base"])

        with patch.object(self.orch.integration, "prepare", side_effect=AssertionError("already pinned")):
            with patch.object(self.eng, "spawn", side_effect=KeyboardInterrupt):
                with self.assertRaises(KeyboardInterrupt):
                    self.orch.tick()
        replacement = self.task("first")["verifier"]
        self.assertNotEqual(replacement, queued["verifier"])
        self.assertNotIn(replacement, [member["name"] for member in self.eng.members()])
        self.orch.close()
        self.eng.close()
        self.eng = Engine(self.root / "eng.sqlite", self.repo, self.runner)
        self.orch = Orchestrator(self.root / "plan.sqlite", self.eng)

        with patch.object(self.orch.integration, "prepare", side_effect=AssertionError("already pinned")):
            self.pump(lambda: self.task("first")["status"] == "passed")
        final = self.task("first")
        self.assertEqual((final["verifier"], final["revision"], final["source_revision"], final["attempt"]),
                         (replacement, queued["revision"], original["revision"], 1))
        self.assertEqual(self.orch.task_for_actor(queued["verifier"]), ("p", "first"))
        self.assertTrue(self.eng.is_cancelled(queued["verifier"]))
        self.assertEqual(self.seen, [("first", "implementation", 1), ("first", "verifier", 1),
                                     ("first", "verifier", 1)])
        history = self.orch.review_history("p", "first")["reports"]
        self.assertIn((original["verifier"], original["revision"], "pass"),
                      [(report["actor"], report["revision"], report["verdict"]) for report in history])
        self.orch.merge(final["worker"], final["revision"], final["candidate_base"])
        self.assertTrue(self.task("first")["integrated"])

    def test_amendment_replays_and_cancel_blocks_dependency(self):
        self.orch.create("p", [item("first")])
        added = item("second", dependencies=["first"]) | {"topic": "Delivery"}
        amendments = {"first": ["also.txt"]}
        response = self.orch.amend("p", 1, "amend-1", [added], amendments, None)
        self.assertEqual(response["revision_no"], 2)
        self.assertEqual(response["tasks"][0]["allowed_paths"], ["also.txt", "first.txt"])
        self.assertEqual(response["tasks"][1]["topic"], "Delivery")
        self.orch.tick()
        self.orch.cancel("p", "first")
        self.orch.tick()
        self.assertEqual(self.task("first")["status"], "canceled")
        self.assertTrue(self.eng.is_cancelled(self.task("first")["worker"]))
        self.assertEqual(self.task("second")["status"], "blocked")
        self.assertEqual(self.orch.amend("p", 1, "amend-1", [added], amendments, None), response)
        with self.assertRaisesRegex(ValueError, "current revision"):
            self.orch.amend("p", 1, "amend-2", [item("third")], {}, None)
        events = self.orch.outbox()
        self.assertEqual(sum(event["status"] == "plan_amended" for event in events), 1)
        self.orch.ack_outbox([event["key"] for event in events])
        self.assertEqual(self.orch.outbox(), [])
        self.orch.close()
        self.orch = Orchestrator(self.root / "plan.sqlite", self.eng)
        self.assertEqual(self.orch.tick(), [])
        self.assertTrue(self.eng.is_cancelled(self.task("first")["worker"]))


if __name__ == "__main__":
    unittest.main()
