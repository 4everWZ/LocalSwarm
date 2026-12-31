"""Deterministic provider receipts over the real SQLite scheduler and a disposable Git repo."""
from contextlib import closing
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

from engine import Engine
from orchestrator import Orchestrator
from swarm import Service


def git(path, *args):
    return subprocess.check_output(["git", "-C", str(path), *args], stderr=subprocess.STDOUT, text=True).strip()


MODEL = "codex-test"
BUDGET = {"model": MODEL, "reasoning_effort": "high"}
BRIEF = "Coordinate approved isolated local work; inspect evidence, never merge."
SESSION = "c3f9e7e8-3a35-4e2c-9df0-bef6fba067ef"


class Catalog:
    def models(self, **kwargs):
        return {MODEL: ["high"]}


class ManagedCoordinatorTest(unittest.TestCase):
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
        self.held = threading.Event()
        self.engine = self.app = self.thread = self.orch = None
        self.db = self.root / "board.sqlite"

    def tearDown(self):
        self.held.set()
        self.close()
        self.tmp.cleanup()

    def close(self):
        if self.app:
            self.app.stop.set()
            self.engine.changed.set()
        if self.thread:
            self.thread.join(5)
            self.assertFalse(self.thread.is_alive())
        if self.engine:
            self.engine.close()
        if self.orch:
            self.orch.close()
        self.engine = self.app = self.thread = self.orch = None

    def open(self, runner, *, enabled=True, schedule=True, max_workers=2):
        self.engine = Engine(self.db, self.repo, runner, max_workers=max_workers, managed_available=enabled)
        self.orch = Orchestrator(self.root / "plan.sqlite", self.engine)
        self.app = Service(self.engine, "owner", "browser", backends=("mock","codex"),
                           catalog=Catalog(), orchestrator=self.orch)
        if schedule:
            self.thread = threading.Thread(target=self.app.schedule, daemon=True)
            self.thread.start()

    def until(self, predicate, timeout=8):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return
            time.sleep(.02)
        self.fail(f"condition not reached; {self.app.coordinator_status() if self.app else ''}")

    def start(self, request="start"):
        return self.app.tool("coordinator", "swarm_coordinator_start",
                             {"coordinator":BUDGET,"brief":BRIEF,"request_id":request})

    def test_event_coalesce_steer_and_real_worktree_completion(self):
        calls = []
        steer_ack = threading.Event()
        def runner(req):
            if req["actor"] == "coordinator":
                calls.append(req)
                req["provider_event"]({"session_id":SESSION, "turn_id":f"t{len(calls)}", "status":"running"})
                if len(calls) == 1:
                    item = req["steer_queue"].get(timeout=5)
                    self.assertEqual(item["content"], "Owner's actual new question")
                    req["provider_event"]({"steer_seq":item["seq"],"steer_status":"accepted",
                                           "session_id":SESSION,"turn_id":"t1"})
                    steer_ack.set()
                    self.held.wait(5)
                req["provider_event"]({"session_id":SESSION,"turn_id":f"t{len(calls)}","status":"completed"})
                return {"session_id":SESSION,"turn_id":f"t{len(calls)}","status":"waiting",
                        "usage":{"input_tokens":10,"cached_input_tokens":0,"output_tokens":2,"total_tokens":12}}
            worktree = Path(req["repo_path"])
            self.assertNotEqual(worktree,self.repo)
            (worktree/"result.txt").write_text("isolated")
            git(worktree,"add","result.txt")
            git(worktree,"commit","-m","actual local isolated work")
            self.engine.post(req["actor"], ["coordinator"], "done fixture", "done")
            return {"status":"completed"}

        self.open(runner)
        self.assertEqual(self.app.coordinator_status()["phase"],"disabled")
        self.start()
        self.until(lambda: len(calls)==1 and self.app.coordinator_status()["turn_id"]=="t1")
        self.start()  # exact retry is idempotent, even during active turn
        self.app.add_actor("ephemeral","coordinator")
        self.assertEqual(self.app.actor("ephemeral"),"managed-coordinator")
        with self.assertRaises(PermissionError):
            self.app.tool("managed-coordinator","swarm_coordinator_stop",{"request_id":"illegal"})
        with self.assertRaises(ValueError):
            self.app.tool("managed-coordinator","swarm_spawn",
                          {"name":"bad","role":"worker","brief":"x","allowed_paths":[],"backend":"mock"})
        sent=self.app.tool("coordinator","swarm_coordinator_message",
                      {"content":"Owner's actual new question","request_id":"s1"})
        self.assertTrue(steer_ack.wait(5))
        retry=self.app.tool("coordinator","swarm_coordinator_message",
                      {"content":"Owner's actual new question","request_id":"s1"})
        self.assertEqual(retry["receipt"]["seq"],sent["receipt"]["seq"])
        self.assertEqual(retry["receipt"]["steer_status"],"accepted")
        # Real scheduler launches and reaps an isolated Git worktree.
        self.app.tool("coordinator","swarm_spawn",
                      {"name":"fixture","role":"worker","brief":"write result","allowed_paths":["result.txt"],"backend":"mock"})
        self.until(lambda:any(e["actor"]=="fixture" and e["source"]=="scheduler" and e["status"]=="done"
                              for e in self.engine.read()))
        self.engine.publish_plan_event("fake-plan:1","p","verification passed","passed")
        self.engine.publish_plan_event("fake-plan:1","p","verification passed","passed")
        self.engine.publish_plan_event("fake-plan:2","p","needs operator decision","blocked")
        self.held.set()
        self.until(lambda:len(calls)==2 and self.app.coordinator_status()["phase"]=="idle")
        second = calls[1]
        self.assertEqual(second["session_id"], SESSION)
        self.assertEqual(len([e for e in second["events"] if e["status"]=="passed"]),1)
        self.assertTrue(any(e["actor"]=="fixture" and "done fixture" in e["content"] for e in second["events"]))
        self.assertEqual(len([e for e in second["events"] if e["actor"]=="fixture"]),1)
        self.assertTrue(any(e["status"]=="blocked" for e in second["events"]))
        self.assertFalse(any(e["content"]=="Owner's actual new question" for e in second["events"]))
        self.assertFalse((self.repo/"result.txt").exists())
        self.assertEqual((Path(self.engine.members()[0]["repo_path"])/"result.txt").read_text(),"isolated")
        time.sleep(.25)
        self.assertEqual(len(calls),2)
        usage = self.app.usage_summary()
        self.assertEqual((usage["attempt_count"],usage["known_attempts"],usage["unknown_attempts"]),(3,2,1))
        self.assertEqual(usage["totals"]["input_tokens"],20)
        self.assertEqual(usage["totals"]["cached_input_tokens"],0)
        self.assertIsNone(usage["totals"]["reasoning_output_tokens"])
        self.assertEqual(usage["measured_attempts"]["input_tokens"],2)
        self.assertTrue(all(row["status"]=="waiting" and row["provider_status"]=="completed"
                            for row in usage["attempts"] if row["actor"]=="coordinator"))
        self.assertIsNone(next(row["provider_status"] for row in usage["attempts"] if row["actor"]=="fixture"))
        cursor = self.app.coordinator_status()["cursor"]
        self.close()
        self.open(runner)
        self.assertEqual(self.app.coordinator_status()["session_id"],SESSION)
        self.assertGreaterEqual(self.app.coordinator_status()["cursor"],cursor)
        time.sleep(.25)
        self.assertEqual(len(calls),2)
        self.assertEqual(self.app.usage_summary()["attempt_count"],3)

    def test_real_dag_wakes_after_pinned_verifier_exits(self):
        calls=[]
        reported=threading.Event()
        def runner(req):
            if req["actor"]=="coordinator":
                calls.append(req)
                return {"session_id":SESSION,"status":"waiting"}
            path=Path(req["repo_path"])
            if req["role"]=="verifier":
                self.assertEqual(git(path,"rev-parse","HEAD"),req["base_revision"])
                self.assertEqual((path/"change.txt").read_text(),"verified")
                result=self.orch.report(req["plan_id"],req["task_id"],req["actor"],req["base_revision"],
                                        "pass","actual pinned file checked")
                self.assertTrue(result["accepted"])
                self.app.publish_plan_events()
                reported.set()
                self.held.wait(5)
            else:
                (path/"change.txt").write_text("verified")
                git(path,"add","change.txt")
                git(path,"commit","-m","isolated implementation")
                result=self.orch.report(req["plan_id"],req["task_id"],req["actor"],git(path,"rev-parse","HEAD"),
                                        "ready","actual commit")
                self.assertTrue(result["accepted"])
                self.app.publish_plan_events()
            return {"status":"completed","usage":{"input_tokens":23,"output_tokens":7}}
        self.open(runner)
        self.start()
        self.until(lambda:len(calls)==1 and self.app.coordinator_status()["phase"]=="idle")
        self.app.tool("coordinator","swarm_plan",{"plan_id":"proof","goal":"isolated change","tasks":[
            {"id":"t","dependencies":[],"role":"worker","backend":"mock","allowed_paths":["change.txt"],
             "criterion":"pinned change.txt equals verified"}]})
        self.assertTrue(reported.wait(8))
        self.assertEqual(self.orch.summary("proof")["tasks"][0]["status"],"verification_reported")
        time.sleep(.25)
        self.assertEqual(len(calls),1) # report alone is not finished verification
        self.held.set()
        self.until(lambda:len(calls)==2 and self.app.coordinator_status()["phase"]=="idle")
        self.assertTrue(any(e["status"]=="passed" for e in calls[1]["events"]))
        self.assertFalse((self.repo/"change.txt").exists())
        task=self.orch.summary("proof")["tasks"][0]
        self.assertEqual(task["status"],"passed")
        self.assertFalse(task["integrated"])
        usage=self.app.usage_summary("proof")
        self.assertEqual(usage["attempt_count"],2)
        self.assertEqual(usage["totals"]["input_tokens"],46)
        self.assertTrue(all(a["task_id"]=="t" and a["plan_attempt"]==1 for a in usage["attempts"]))

    def test_interrupted_real_process_claim_not_replayed(self):
        # Kill an actual child Engine after its provider-start callback persisted the
        # exact owned session and cursor. This is not a graceful close.
        child_code = """
import sys,time
from engine import Engine
def runner(req):
    req["provider_event"]({"session_id":sys.argv[3],"turn_id":"interrupted-turn","status":"running"})
    while True: time.sleep(1)
eng=Engine(sys.argv[1],sys.argv[2],runner,managed_available=True)
eng.start_coordinator(sys.argv[4],"high",sys.argv[5],"old-start")
eng.tick()
while True: time.sleep(1)
"""
        child = subprocess.Popen([sys.executable,"-B","-c",child_code,str(self.db),str(self.repo),
                                  SESSION,MODEL,BRIEF], stdout=subprocess.PIPE,stderr=subprocess.PIPE)
        try:
            deadline = time.monotonic()+8
            while time.monotonic()<deadline:
                if child.poll() is not None:
                    self.fail(child.communicate()[1].decode(errors="replace"))
                try:
                    with closing(sqlite3.connect(self.db,timeout=.1)) as db:
                        row=db.execute("SELECT session_id,cursor FROM coordinator_state WHERE id=1").fetchone()
                    if row and row[0]==SESSION:
                        cursor=row[1]
                        break
                except sqlite3.Error:
                    pass
                time.sleep(.02)
            else:
                self.fail("child coordinator did not persist its provider receipt")
        finally:
            child.kill()
            child.communicate(timeout=5)
        calls=[]
        def runner(req):
            calls.append(req)
            return {"session_id":SESSION,"status":"waiting"}
        self.open(runner)
        self.assertEqual(self.app.coordinator_status()["phase"],"blocked")
        self.assertEqual(self.app.coordinator_status()["cursor"],cursor)
        self.assertEqual(self.app.usage_summary()["attempts"][0]["status"],"interrupted")
        self.assertEqual(self.app.usage_summary()["attempts"][0]["turn_id"],"interrupted-turn")
        time.sleep(.2)
        self.assertEqual(calls,[])
        self.start("explicit-recovery")
        self.until(lambda:len(calls)==1 and self.app.coordinator_status()["phase"]=="idle")
        self.assertEqual(calls[0]["session_id"],SESSION)
        self.assertTrue(all(e["seq"]>cursor for e in calls[0]["events"]))
        self.assertFalse(any(e["content"]==BRIEF for e in calls[0]["events"]))

    def test_uncertain_steer_requires_reconciliation_and_not_replay(self):
        calls = []
        def runner(req):
            calls.append(req)
            if len(calls)==1:
                item=req["steer_queue"].get(timeout=5)
                req["provider_event"]({"session_id":SESSION,"turn_id":"x","steer_seq":item["seq"],
                                       "steer_status":"unknown"})
            return {"session_id":SESSION,"status":"waiting"}
        self.open(runner)
        self.start()
        self.until(lambda:len(calls)==1)
        self.app.tool("coordinator","swarm_coordinator_message",{"content":"uncertain","request_id":"u1"})
        self.until(lambda:self.app.coordinator_status()["phase"]=="blocked")
        self.start("reconcile")
        self.until(lambda:len(calls)==2 and self.app.coordinator_status()["phase"]=="idle")
        self.assertFalse(any(e["content"]=="uncertain" for e in calls[1]["events"]))

    def test_default_cli_does_not_dispatch_managed_coordinator(self):
        self.open(lambda req:self.fail("unexpected dispatch"),enabled=False)
        with self.assertRaisesRegex(ValueError,"explicit Codex app-server"):
            self.start()
        self.assertFalse(self.app.coordinator_status()["available"])


if __name__=="__main__":
    unittest.main()
