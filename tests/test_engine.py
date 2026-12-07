import os
import runpy
import sqlite3
from contextlib import closing
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from engine import Engine
from integration import Integration
from runner import command, parse_result, run_process
from swarm import Service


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
        self.assertEqual(git(self.repo, "rev-parse", "ORIG_HEAD"), base)

    def test_merge_rejects_an_ancestor_checkout_selected_after_validation(self):
        ancestor = git(self.repo, "rev-parse", "HEAD")
        git(self.repo, "branch", "other-target", ancestor)
        git(self.repo, "commit", "--allow-empty", "-m", "Approved target base")
        engine = self.engine_with(lambda req: {})
        checkout = Path(self.spawn(engine)["repo_path"])
        (checkout / "allowed.txt").write_text("candidate")
        git(checkout, "add", "allowed.txt")
        git(checkout, "commit", "-m", "Implement candidate")
        review = engine.preview_merge("builder")
        preflight = engine.integration_blocker

        def switch_after_preflight(base):
            self.assertIsNone(preflight(base))
            git(self.repo, "switch", "other-target")

        with patch.object(engine, "integration_blocker", side_effect=switch_after_preflight):
            with self.assertRaisesRegex(ValueError, "target base changed"):
                engine.merge_candidate(review, review["revision"], review["base_revision"])
        self.assertEqual(git(self.repo, "rev-parse", "HEAD"), ancestor)
        self.assertEqual(git(self.repo, "status", "--porcelain"), "")
        self.assertEqual((self.repo / "allowed.txt").read_text(), "base")

    def test_interrupted_merge_restores_candidate_index_before_ref_commit(self):
        engine = self.engine_with(lambda req: {})
        checkout = Path(self.spawn(engine)["repo_path"])
        (checkout / "allowed.txt").write_text("candidate")
        git(checkout, "add", "allowed.txt")
        git(checkout, "commit", "-m", "Implement candidate")
        review = engine.preview_merge("builder")
        base, revision = review["base_revision"], review["revision"]
        git_call = Integration._git

        def interrupt_after_checkout(integration, path, *args):
            result = git_call(integration, path, *args)
            if args == ("read-tree", "-m", "-u", base, revision):
                self.assertEqual((self.repo / "allowed.txt").read_text(), "candidate")
                raise KeyboardInterrupt
            return result

        with patch.object(Integration, "_git", interrupt_after_checkout), self.assertRaises(KeyboardInterrupt):
            engine.merge_candidate(review, revision, base)
        self.assertEqual(git(self.repo, "rev-parse", "HEAD"), base)
        self.assertEqual(git(self.repo, "status", "--porcelain"), "")
        self.assertEqual((self.repo / "allowed.txt").read_text(), "base")
        engine.merge_candidate(review, revision, base)
        self.assertEqual(git(self.repo, "rev-parse", "HEAD"), revision)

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

    def test_inherited_manual_worker_reads_live_checkout_and_resumes_without_worktree(self):
        session = "70bc01ab-d74d-4c87-8178-14fb0a01cd03"
        commands = []
        note = self.repo / "local-note.txt"
        note.write_text("First local draft")

        def run(request):
            argv, _ = command(request, 7420)
            commands.append((argv, (Path(request["repo_path"]) / note.name).read_text()))
            return {"session_id": session, "status": "paused" if len(commands) == 1 else "completed"}

        engine = self.engine_with(run)
        service = Service(engine, "owner", "view")
        args = {"name": "reader", "role": "worker", "brief": "Read the live checkout",
                "workspace": "inherit", "allowed_paths": []}
        with self.assertRaisesRegex(ValueError, "no allowed write paths"):
            service.tool("coordinator", "swarm_spawn", args | {"allowed_paths": ["allowed.txt"]})
        with self.assertRaisesRegex(ValueError, "manual Codex or mock worker"):
            service.tool("coordinator", "swarm_spawn", args | {"role": "verifier"})
        member = engine.spawn("reader", "worker", args["brief"], [], "codex", "prior", workspace="inherit")
        self.pump(lambda: engine.member_summary(["reader"])[0]["status"] == "paused")
        self.assertEqual(Path(member["repo_path"]), self.repo.resolve())
        self.assertEqual(git(self.repo, "worktree", "list", "--porcelain").count("worktree "), 1)
        engine.close()
        note.write_text("Updated live draft")
        engine = self.engine_with(run)
        engine.resume("reader", "next", "medium", None)
        self.pump(lambda: len(commands) == 2 and not engine._get("reader")["active"])
        self.assertIn("read-only", commands[0][0])
        self.assertIn("read-only", commands[1][0])
        self.assertEqual(commands[1][0][-2:], [session, "-"])
        self.assertEqual([text for _, text in commands], ["First local draft", "Updated live draft"])
        with self.assertRaisesRegex(ValueError, "read-only workspace cannot be merged"):
            engine.preview_merge("reader")
        report, = engine.maintain_worktrees({"reader": member["base_revision"]}, 20, 0)
        self.assertEqual(report["reason"], "Inherited read-only checkout")
        engine.cancel("reader")
        self.assertEqual(git(self.repo, "status", "--short"), "?? local-note.txt")

    @unittest.skipUnless(os.name == "nt", "native Windows launcher")
    def test_windows_launcher_scopes_inherited_root_to_read_only(self):
        launcher = Path(__file__).resolve().parents[1] / "examples" / "codex" / "windows_launcher.py"
        main = runpy.run_path(str(launcher))["main"]
        codex = self.root / "codex.exe"
        codex.touch()
        with (patch.dict(os.environ, {"LOCALSWARM_CODEX_EXE": str(codex), "LOCALSWARM_WORKSPACE": "inherit"}),
              patch("pathlib.Path.cwd", return_value=self.repo), patch("subprocess.call", return_value=0) as launch,
              patch.object(sys, "argv", [str(launcher), "codex", "-C", str(self.repo), "-s", "read-only", "exec"])):
            self.assertEqual(main(), 0)
            permissions = next(arg for arg in launch.call_args.args[0] if arg.startswith("permissions.localswarm="))
            self.assertIn('":workspace_roots" = { "." = "read"', permissions)
            self.assertIn("network = { enabled = false }", permissions)
            sys.argv[5] = "workspace-write"
            with self.assertRaisesRegex(SystemExit, "requires the read-only sandbox"):
                main()
            self.assertEqual(launch.call_count, 1)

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

    def test_wait_stalls_only_after_queued_recipient_runs_and_parks_without_reply(self):
        def run(request):
            if request["actor"] == "alpha":
                engine.post("alpha", ["beta"], "Waiting for beta", "waiting")
            else:
                self.release.wait(5)
            return {}

        engine = self.engine_with(run, max_workers=1)
        self.spawn(engine, "alpha")
        self.spawn(engine, "beta")
        engine.tick()
        engine._active["alpha"][1].result(timeout=3)
        self.assertEqual(engine.member_summary(["beta"])[0]["status"], "queued")
        self.assertEqual(engine.inbox("coordinator")["events"], [])
        engine.tick()
        self.assertEqual(engine.member_summary(["beta"])[0]["status"], "running")
        self.assertFalse(engine.member_summary(["alpha"])[0]["stalled"])
        self.release.set()
        self.pump(lambda: engine.member_summary(["beta"])[0]["status"] == "idle")
        alpha = engine.member_summary(["alpha"])[0]
        self.assertTrue(alpha["stalled"])
        engine.tick()
        alert, = engine.inbox("coordinator")["events"]
        self.assertEqual(alert["status"], "stalled")
        self.assertIn(f"#{alpha['wait_seq']}", alert["content"])
        engine.post("beta", ["alpha"], "Here is the answer")
        engine.tick()
        self.assertFalse(engine.member_summary(["alpha"])[0]["stalled"])

    def test_wait_includes_manual_done_but_not_plan_done_or_provider_receipts(self):
        engine = self.engine_with(lambda req: {"status": "done"})
        self.spawn(engine, "manual")
        engine.spawn("planned", "verifier", "Review", [], "mock", "fake", plan_id="review")
        self.pump(lambda: all(row["status"] == "idle" for row in engine.member_summary()))
        self.assertTrue(engine.wait_for_events(0, timeout=0)["timed_out"])
        cursor = engine.latest_seq()
        engine.post("planned", [], "Routine plan update", "done")
        engine.post("manual", [], "Still working")
        self.assertTrue(engine.wait_for_events(cursor, timeout=0)["timed_out"])
        seq = engine.post("manual", [], "Findings ready", "done", plan_ids=("review",))
        self.assertTrue(engine.wait_for_events(cursor, "review", timeout=0)["timed_out"])
        result = engine.wait_for_events(cursor, timeout=0)
        self.assertEqual([row["seq"] for row in result["events"]], [seq])
        self.assertTrue(engine.wait_for_events(result["next_seq"], timeout=0)["timed_out"])

    def test_turn_prompt_points_to_every_older_mention_in_its_claim(self):
        prompts = []
        engine = self.engine_with(lambda req: prompts.append(command(req, 7420)[1]) or {})
        engine.spawn("builder", "worker", "Read requests", [], "codex", "default")
        with engine._lock, engine._txn():
            older = engine._insert("coordinator", ["builder"], "Read this whole post " + "x" * 1600, None, None)
        seqs = [older]
        for index in range(11):
            engine.post("operator", [], "Another conversation")
            seqs.append(engine.post("coordinator", ["builder"], f"Addressed message {index:02}"))
        self.pump(lambda: bool(prompts) and not engine._get("builder")["active"])

        first, last = seqs[0], seqs[3]
        self.assertIn('swarm_inbox using {"since_seq": %d, "through_seq": %d}' % (first - 1, last), prompts[0])
        self.assertIn("Addressed message 10", prompts[0])
        self.assertNotIn("Addressed message 01", prompts[0])

        service = Service(engine, "owner", "view")
        upper = {"through_seq": last, "limit": 2}
        page = service.tool("builder", "swarm_inbox", {"since_seq": first - 1, **upper})
        self.assertTrue(page["events"][0]["truncated"])
        self.assertTrue(page["has_more"])
        tail = service.tool("builder", "swarm_inbox", {"since_seq": page["next_seq"], **upper})
        self.assertFalse(tail["has_more"])
        self.assertEqual(tail["next_seq"], last)
        self.assertEqual([entry["seq"] for entry in page["events"] + tail["events"]], seqs[:4])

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

    def test_quota_before_first_session_resumes_same_member_and_worktree(self):
        calls = []

        def run(request):
            calls.append(request)
            if len(calls) == 1:
                return parse_result("codex", '{"type":"error","message":"429 quota reached"}', 1)
            return {"session_id": "new-session", "content": "Private final reply"}

        engine = self.engine_with(run)
        member = engine.spawn("manual", "worker", "Produce findings", [], "codex", "prior")
        with self.assertRaisesRegex(ValueError, "requires a Codex session"):
            engine.resume("manual", "next", "medium", None)
        self.pump(lambda: engine.member_summary(["manual"])[0]["status"] == "paused")
        self.assertIsNone(engine._get("manual")["session_id"])
        engine.close()
        engine = self.engine_with(run)
        engine.post("coordinator", ["manual"], "Please continue")
        self.assertEqual(engine.tick()["launched"], [])
        engine.resume("manual", "next", "medium", {"model": "coordinator", "reasoning_effort": "high"})
        self.pump(lambda: engine._get("manual")["session_id"] == "new-session")
        self.assertIsNone(calls[1]["session_id"])
        argv, _ = command(calls[1], 7420)
        self.assertEqual(argv[argv.index("exec") + 1], "--json")
        self.assertEqual((calls[1]["model"], calls[1]["repo_path"]), ("next", member["repo_path"]))
        self.assertEqual(engine._get("manual")["turns"], 2)
        self.assertNotIn("Private final reply", [event["content"] for event in engine.read()])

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
