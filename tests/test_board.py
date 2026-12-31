"""Exercise plan-scoped reads and lazy review details against persisted board state."""
import base64
from http.cookiejar import CookieJar
from http.server import ThreadingHTTPServer
import json
from pathlib import Path
import struct
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import HTTPCookieProcessor, ProxyHandler, build_opener
import zlib

from board_api import BoardAPI, PAGE_SIZE, SCREENSHOT_PAGE_SIZE
from engine import Engine, SCREENSHOT_LIMIT
from orchestrator import Orchestrator
from swarm import Service, make_handler, mock_runner, remote


def png_chunk(kind, data):
    return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data))


def screenshot_png(compressed=None):
    if compressed is None:
        compressed = zlib.compress(b"\x00\x40")
    return (b"\x89PNG\r\n\x1a\n" + png_chunk(b"IHDR", struct.pack(">IIBBBBB", 1, 1, 8, 0, 0, 0, 0))
            + png_chunk(b"tEXt", b"Fixture\x00" + b"a" * 100000)
            + png_chunk(b"IDAT", compressed) + png_chunk(b"IEND", b""))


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

    def test_mission_details_project_dependencies_sessions_and_events_without_cross_plan_leaks(self):
        self.orchestrator.tick()
        alpha, _ = self.orchestrator._names("alpha", "build", 1)
        beta, _ = self.orchestrator._names("beta", "build", 1)
        self.engine.post("coordinator", [alpha], "Alpha evidence", plan_ids=("alpha",))
        self.engine.post("coordinator", [beta], "Beta evidence", plan_ids=("beta",))
        query = {"plan_id": ["alpha"], "task_id": ["build"]}
        overview = self.board.plan({"plan_id": ["alpha"]})
        self.assertEqual(overview["plan"]["tasks"][0]["dependencies"], [])
        self.assertEqual(overview["plan"]["tasks"][0]["attempt"], 1)
        selected = self.board.task(query)
        self.assertIn(alpha, [row["name"] for row in selected["sessions"]])
        self.assertNotIn(beta, [row["name"] for row in selected["sessions"]])
        self.assertIn("Alpha evidence", [event["content"] for event in selected["timeline"]])
        self.assertNotIn("Beta evidence", [event["content"] for event in selected["timeline"]])
        self.assertTrue(all(set(row) == {"name", "role", "model", "reasoning_effort", "session_id",
                                       "repo_path", "workspace"} for row in selected["sessions"]))
        self.assertEqual(selected["artifacts"], [])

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

    def test_screenshot_upload_timeline_and_image_are_scoped_and_private(self):
        self.orchestrator.tick()
        alpha, _ = self.orchestrator._names("alpha", "build", 1)
        beta, _ = self.orchestrator._names("beta", "build", 1)
        self.app.add_actor("actor-alpha", alpha)
        self.app.add_actor("actor-beta", beta)
        png = screenshot_png()
        payload = {"plan_id": "alpha", "task_id": "build", "caption": "Before",
                   "png_base64": base64.b64encode(png).decode("ascii")}
        with ThreadingHTTPServer(("127.0.0.1", 0), make_handler(self.app)) as server:
            thread = threading.Thread(target=server.serve_forever)
            thread.start()
            try:
                def upload(token, args):
                    return remote(server.server_port, token, "/rpc", {"name": "swarm_screenshot", "args": args})

                with self.assertRaisesRegex(RuntimeError, "current task members"):
                    upload("actor-beta", payload)
                with self.assertRaisesRegex(RuntimeError, "valid base64"):
                    upload("actor-alpha", payload | {"png_base64": "C:/local.png"})
                with self.assertRaisesRegex(RuntimeError, "complete still PNG"):
                    upload("actor-alpha", payload | {"png_base64": base64.b64encode(png[:-1]).decode()})
                cursor = self.engine.latest_seq()
                for invalid_data in (b"invalid zlib data", zlib.compress(b"\x00"),
                                     zlib.compress(b"\x05\x40"), zlib.compress(b"\x00\x40\x00")):
                    with self.subTest(invalid_data=invalid_data):
                        invalid_png = base64.b64encode(screenshot_png(invalid_data)).decode()
                        with self.assertRaisesRegex(RuntimeError, "complete still PNG"):
                            upload("actor-alpha", payload | {"png_base64": invalid_png})
                self.assertEqual(self.engine.latest_seq(), cursor)
                self.assertFalse(self.board.screenshots({"plan_id": ["alpha"]})["items"])
                first = upload("actor-alpha", payload)["seq"]
                owner_file = self.engine.db_path.with_suffix(".owner")
                image_file = self.engine.db_path.with_suffix(".png")
                owner_file.write_text("owner\n")
                image_file.write_bytes(png)
                stdout = subprocess.check_output([sys.executable, str(Path(__file__).resolve().parents[1] / "swarm.py"),
                                                  "--port", str(server.server_port), "screenshot", "--owner-file",
                                                  str(owner_file), "--plan", "alpha", "--task", "build", "--caption",
                                                  "After", str(image_file)], text=True)
                self.assertGreater(json.loads(stdout)["seq"], first)
                for i in range(SCREENSHOT_PAGE_SIZE - 1):
                    upload("owner", payload | {"caption": f"Step {i}"})

                origin = f"http://127.0.0.1:{server.server_port}"
                browser = build_opener(ProxyHandler({}), HTTPCookieProcessor(CookieJar()))
                link = f"/board/screenshot?plan_id=alpha&seq={first}"
                with self.assertRaises(HTTPError) as denied:
                    browser.open(origin + link)
                self.assertEqual(denied.exception.code, 403)
                with browser.open(origin + "/open/view"):
                    pass
                with browser.open(origin + "/board/plan?plan_id=alpha") as response:
                    page = json.load(response)["screenshots"]
                self.assertEqual(len(page["items"]), SCREENSHOT_PAGE_SIZE)
                self.assertNotIn("png_base64", page["items"][0])
                with browser.open(origin + f"/board/screenshots?plan_id=alpha&before={page['next_before']}") as response:
                    older, = json.load(response)["items"]
                self.assertEqual((older["seq"], older["actor"], older["caption"]), (first, alpha, "Before"))
                with self.assertRaises(HTTPError) as wrong_plan:
                    browser.open(origin + link.replace("plan_id=alpha", "plan_id=beta"))
                self.assertEqual(wrong_plan.exception.code, 404)
                self.engine.cancel(alpha)
                with self.assertRaisesRegex(RuntimeError, "cancelled worker"):
                    upload("actor-alpha", payload)
                self.engine.close()
                with browser.open(origin + link) as response:
                    self.assertEqual(response.headers.get_content_type(), "image/png")
                    self.assertEqual(response.read(), png)
            finally:
                server.shutdown()
                thread.join()

    def test_screenshot_limit_leaves_published_history_intact(self):
        png = screenshot_png()
        for i in range(SCREENSHOT_LIMIT):
            self.orchestrator.record_screenshot("alpha", "build", "coordinator", str(i), png)
        cursor = self.engine.latest_seq()
        with self.assertRaisesRegex(ValueError, "screenshot limit"):
            self.orchestrator.record_screenshot("alpha", "build", "coordinator", "extra", png)
        self.assertEqual(self.engine.latest_seq(), cursor)
        self.assertEqual(self.board.screenshot({"plan_id": ["alpha"], "seq": [str(cursor)]}), png)

    def test_interlaced_indexed_screenshot_preserves_split_idat(self):
        # In a 5×5, 2-bit Adam7 image, the first six passes have nine one-byte rows.
        # Each row in the final pass has a filter byte followed by two data bytes.
        compressed = zlib.compress(b"\x00" * (9 * 2 + 2 * 3))
        png = (b"\x89PNG\r\n\x1a\n" + png_chunk(b"IHDR", struct.pack(">IIBBBBB", 5, 5, 2, 3, 0, 0, 1))
               + png_chunk(b"PLTE", b"\x70\x80\x90") + png_chunk(b"IDAT", compressed[:3])
               + png_chunk(b"IDAT", b"") + png_chunk(b"IDAT", compressed[3:]) + png_chunk(b"IEND", b""))
        sequence = self.orchestrator.record_screenshot("alpha", "build", "coordinator", "Indexed fixture", png)["seq"]
        item, = self.board.screenshots({"plan_id": ["alpha"]})["items"]
        self.assertEqual((item["seq"], item["width"], item["height"]), (sequence, 5, 5))
        self.assertEqual(self.board.screenshot({"plan_id": ["alpha"], "seq": [str(sequence)]}), png)
