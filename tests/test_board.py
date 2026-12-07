"""Exercise plan-scoped reads and lazy review details against persisted board state."""
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from board_api import BoardAPI, PAGE_SIZE
from engine import Engine
from orchestrator import Orchestrator
from swarm import Service, mock_runner


class BoardTest(unittest.TestCase):
    def setUp(self):
        state = tempfile.TemporaryDirectory()
        self.addCleanup(state.cleanup)
        folder = Path(state.name)
        repo = folder / "repo"
        subprocess.run(["git", "init", "-q", str(repo)], check=True)
        subprocess.run(["git", "-C", str(repo), "-c", "user.name=Test", "-c", "user.email=test@example.invalid",
                        "commit", "--allow-empty", "-qm", "initial"], check=True)
        self.engine = Engine(folder / "board.db", repo, mock_runner)
        self.addCleanup(self.engine.close)
        self.orchestrator = Orchestrator(folder / "board.db.plans", self.engine)
        self.addCleanup(self.orchestrator.close)
        task = dict(id="build", dependencies=[], role="implementation", backend="mock", model="default",
                    allowed_paths=["note.txt"], criterion="Check the result", topic="Release notes")
        self.orchestrator.create("alpha", [task], "Prepare Alpha")
        self.orchestrator.create("beta", [task], "Prepare Beta")
        self.app = Service(self.engine, "owner", "view", orchestrator=self.orchestrator)
        self.board = BoardAPI(self.app)

    def test_plan_filter_agrees_with_board_read_across_pages(self):
        for index in range(PAGE_SIZE + 1):
            self.engine.post("coordinator", ["reviewer"], f"Alpha result {index}", plan_ids=("alpha",))
            self.engine.post("coordinator", ["reviewer"], f"Beta result {index}", plan_ids=("beta",))
        self.engine.post("reviewer", ["coordinator"], "Alpha result in the other direction", plan_ids=("alpha",))
        self.engine.post("coordinator", ["reviewer"], "Unscoped result")
        filters = {"plan_id": ["alpha"], "member": ["reviewer"], "direction": ["to"], "q": ["RESULT"]}
        recent = self.board.messages(filters)
        self.assertEqual(len(recent["events"]), PAGE_SIZE)
        self.assertEqual(recent["total"], PAGE_SIZE + 1)
        self.assertEqual(self.board.plan_options({})["plan_ids"], ["alpha", "beta"])
        older = self.board.messages(filters | {"before": [str(recent["next_before"])],
                                              "through": [str(recent["through"])]})
        events = older["events"] + recent["events"]
        self.assertEqual(len(events), PAGE_SIZE + 1)
        self.assertEqual(len({event["seq"] for event in events}), len(events))
        scoped = self.app.tool("coordinator", "board_read", {"plan_id": "alpha", "actor": "coordinator"})
        self.assertEqual([event["seq"] for event in events], [event["seq"] for event in scoped])
        unscoped = self.board.messages({"q": ["Unscoped"]})
        self.assertEqual(unscoped["total"], 1)

    def test_overview_keeps_integration_detail_lazy_and_exact(self):
        revision = "a" * 40
        with self.orchestrator._transaction():
            self.orchestrator._db.execute(
                "UPDATE tasks SET status='passed', revision=?, evidence='review evidence' WHERE plan_id='alpha'",
                (revision,))
        worker, _ = self.orchestrator._names("alpha", "build", 1)
        preview = {"worker": worker, "revision": revision, "base_revision": "b" * 40,
                   "paths": ["note.txt"], "stat": "note.txt | 1 +", "internal": "do not return"}
        query = {"plan_id": ["alpha"]}
        with patch.object(self.app, "integration_preview", return_value=preview) as candidate:
            overview = self.board.plan(query)
            task = overview["plan"]["tasks"][0]
            self.assertEqual(task["topic"], "Release notes")
            self.assertNotIn("evidence", task)
            candidate.assert_not_called()
            self.assertEqual(overview["members"], self.app.tool("coordinator", "swarm_members",
                                                               {"plan_id": "alpha"}))
            detail = self.board.task(query | {"task_id": ["build"]})
            candidate.assert_called_once_with(worker)
            self.assertEqual(detail["task"]["evidence"], "review evidence")
            self.assertEqual(detail["integration"], {k: v for k, v in preview.items() if k != "internal"})
            candidate.return_value = preview | {"revision": "c" * 40}
            changed = self.board.task(query | {"task_id": ["build"]})
            self.assertTrue(changed["integration_unavailable"])
            self.assertNotIn("integration", changed)

    def test_task_review_history_keeps_prior_reports_paged_and_scoped(self):
        with self.orchestrator._transaction():
            self.orchestrator._db.executemany(
                "INSERT INTO reports VALUES(?,?,?,?,?,?,?)",
                [("alpha", "build", 1, f"reviewer-{index}", "a" * 40, "pass", f"Review {index}")
                 for index in range(21)] + [("beta", "build", 1, "reviewer-other", "b" * 40, "pass", "Beta only")],
            )
        query = {"plan_id": ["alpha"], "task_id": ["build"]}
        self.assertNotIn("reports", self.board.task(query))
        recent = self.board.review_history(query)
        self.assertEqual(len(recent["reports"]), 20)
        self.assertEqual(recent["reports"][0]["evidence"], "Review 20")
        older = self.board.review_history(query | {"before": [str(recent["next_before"])]})
        self.assertEqual([report["evidence"] for report in older["reports"]], ["Review 0"])
        self.assertIsNone(older["next_before"])
