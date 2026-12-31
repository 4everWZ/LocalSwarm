"""Real loopback Mission Control acceptance; browser testing only requires optional Playwright."""

from http.server import ThreadingHTTPServer
from pathlib import Path
import os
import subprocess
import tempfile
import time
import threading
import unittest

from playwright.sync_api import expect, sync_playwright

from engine import Engine
from orchestrator import Orchestrator
from swarm import Service, make_handler


def git(path, *args):
    return subprocess.check_output(["git", "-C", str(path), *args], text=True, stderr=subprocess.STDOUT).strip()


def task(task_id, deps=()):
    return {"id": task_id, "dependencies": list(deps), "role": "implementation", "backend": "mock",
            "model": "fixture", "allowed_paths": [task_id + ".txt"], "criterion": "Read exact committed text",
            "topic": "Release checks"}


class MissionControlAcceptance(unittest.TestCase):
    def test_actual_local_http_git_tasks_sse_and_terminal_boundary(self):
        with tempfile.TemporaryDirectory(prefix="localswarm-mission-") as folder:
            root = Path(folder)
            repo = root / "repo"
            repo.mkdir()
            git(repo, "init")
            git(repo, "config", "user.name", "Mission test")
            git(repo, "config", "user.email", "mission@example.invalid")
            (repo / "README.md").write_text("Fixture\n", encoding="utf-8")
            git(repo, "add", ".")
            git(repo, "commit", "-m", "fixture base")

            def runner(req):
                worktree = Path(req["repo_path"])
                plan, task_id, attempt = req["brief"].split("plan_id=")[1].split(".")[0].split("; ")
                task_id = task_id.split("=")[1]
                if req["role"] == "verifier":
                    self.assertEqual(git(worktree, "rev-parse", "HEAD"), req["base_revision"])
                    self.assertEqual((worktree / (task_id + ".txt")).read_text(), task_id)
                    orch.report(plan, task_id, req["actor"], req["base_revision"], "pass", "Read exact committed text")
                else:
                    (worktree / (task_id + ".txt")).write_text(task_id, encoding="utf-8")
                    git(worktree, "add", ".")
                    git(worktree, "commit", "-m", "fixture implementation")
                    orch.report(plan, task_id, req["actor"], git(worktree, "rev-parse", "HEAD"), "ready", "Wrote file")
                # A controlled provider receipt exercises the real persisted usage projection when integrated.
                # The fixture does not call a paid model, and the verifier deliberately reports no counters.
                return {"session_id": "fixture-" + req["role"] + "-" + task_id,
                        "turn_id": "turn-" + req["role"] + "-" + task_id, "status": "completed",
                        "usage": {"input_tokens": 11, "output_tokens": 3, "total_tokens": 14}
                        if req["role"] != "verifier" else None}

            engine = Engine(root / "events.db", repo, runner)
            orch = Orchestrator(root / "plans.db", engine)
            app = Service(engine, "fixture-owner", "fixture-view", orchestrator=orch, archive_days=0)

            def record(task_id):
                return next(item for item in orch.summary("mission-alpha")["tasks"] if item["id"] == task_id)

            def pump(predicate):
                until = time.monotonic() + 12
                while time.monotonic() < until:
                    orch.tick()
                    engine.tick()
                    app.publish_plan_events()
                    if predicate():
                        return
                    time.sleep(.025)
                self.fail("Task state did not arrive: " + str(orch.summary("mission-alpha")))

            try:
                orch.create("mission-alpha", [task("collect-evidence"), task("verify-release", ["collect-evidence"])],
                            "Verify release from exact reviewed revision")
                pump(lambda: record("collect-evidence")["status"] == "passed")
                first = record("collect-evidence")
                worker = engine._get(first["worker"])
                pump(lambda: bool(engine._get(first["worker"])["session_id"])
                     and bool(engine._get(first["verifier"])["session_id"]))
                self.assertEqual(record("verify-release")["waiting_on"], ["collect-evidence"])
                self.assertTrue(Path(worker["repo_path"]).is_dir())
                engine.post(first["worker"], ["coordinator"], "Local fixture evidence ready", plan_ids=("mission-alpha",))
                app.publish_plan_events()
                with ThreadingHTTPServer(("127.0.0.1", 0), make_handler(app)) as server:
                    thread = threading.Thread(target=server.serve_forever, daemon=True)
                    thread.start()
                    try:
                        origin = f"http://127.0.0.1:{server.server_port}"
                        with sync_playwright() as pw:
                            browser = pw.chromium.launch(channel="msedge", args=["--disable-background-networking"])
                            try:
                                context = browser.new_context(viewport={"width": 1440, "height": 900}, service_workers="block")
                                context.route("**/*", lambda route: route.continue_() if route.request.url.startswith(origin + "/") else route.abort())
                                denied = context.request.get(origin + "/board/plan?plan_id=mission-alpha")
                                self.assertEqual(denied.status, 403)
                                page = context.new_page()
                                errors, stream = [], []
                                page.on("pageerror", lambda error: errors.append(str(error)))
                                page.on("request", lambda req: stream.append(req.url) if "/events?" in req.url else None)
                                page.goto(origin + "/open/fixture-view", wait_until="domcontentloaded")
                                expect(page.locator("#overview-goal")).to_have_text(
                                    "Verify release from exact reviewed revision", timeout=10000)
                                expect(page.locator("#connection")).to_have_text("Local board live")
                                if callable(getattr(app, "usage_summary", None)):
                                    usage = page.locator("#usage-summary")
                                    expect(usage).to_contain_text("11 input")
                                    expect(usage).to_contain_text("1 measured attempt")
                                    expect(usage).to_contain_text("1 without usage")
                                expect(page.locator("#task-map g[data-task='collect-evidence']")).to_be_visible()
                                expect(page.locator("#task-map g[data-task='verify-release']")).to_be_visible()
                                expect(page.locator("#task-map path title")).to_have_text("collect-evidence → verify-release")
                                first_node = page.locator("#task-map g[data-task='collect-evidence']")
                                first_node.focus()
                                page.keyboard.press("Enter")
                                inspector = page.locator("#inspector-body")
                                expect(inspector.get_by_role("heading", name="collect-evidence")).to_be_visible()
                                expect(inspector.get_by_text(first["revision"], exact=True).first).to_be_visible()
                                expect(inspector.get_by_text("fixture-implementation-collect-evidence", exact=True)).to_be_visible()
                                if callable(getattr(app, "usage_summary", None)):
                                    expect(inspector.get_by_text("11 input · 3 output · 14 total", exact=True)).to_have_count(1)
                                    expect(inspector.get_by_text("No measured token usage for this attempt.", exact=True)).to_have_count(1)
                                expect(inspector.get_by_text("Read exact committed text", exact=True).first).to_be_visible()
                                expect(inspector.get_by_role("button", name="Copy merge command")).to_be_visible()
                                expect(inspector.locator(".command").first).to_contain_text(first["revision"])
                                expect(inspector.get_by_text("Local fixture evidence ready", exact=True)).to_have_count(1)
                                self.assertFalse((repo / "collect-evidence.txt").exists())
                                fixture = context.request.post(origin + "/rpc", data={
                                    "name": "swarm_cancel", "args": {"plan_id": "mission-alpha", "task_id": "collect-evidence"}
                                })
                                self.assertIn(fixture.status, (401, 403))
                                self.assertEqual(record("collect-evidence")["status"], "passed")
                                self.assertTrue(any("compact=1&since=" in url for url in stream))
                                # Real terminal-side test integration, not a browser action.
                                review = engine.preview_merge(first["worker"])
                                self.assertTrue(orch.require_merge_ready(first["worker"], review["revision"]))
                                engine.merge(first["worker"], review["revision"], review["base_revision"])
                                pump(lambda: record("verify-release")["status"] == "passed")
                                expect(page.locator("#task-map g[data-task='collect-evidence']")).to_have_attribute(
                                    "aria-label", "collect-evidence · Integrated", timeout=10000)
                                expect(page.locator("#task-map g[data-task='verify-release']")).to_have_attribute(
                                    "aria-label", "verify-release · Awaiting integration", timeout=10000)
                                expect(inspector.get_by_role("button", name="Copy merge command")).to_have_count(0)
                                # Show actual second preview and verify mobile viewport stays usable.
                                second = page.locator("#task-map g[data-task='verify-release']")
                                second.click()
                                expect(inspector.get_by_role("heading", name="verify-release")).to_be_visible()
                                expect(inspector.get_by_role("button", name="Copy merge command")).to_be_visible()
                                screenshots = os.environ.get("LOCALSWARM_UI_SCREENSHOTS")
                                if screenshots:
                                    image_dir = Path(screenshots)
                                    image_dir.mkdir(parents=True, exist_ok=True)
                                    page.screenshot(path=image_dir / "mission-desktop.png")
                                page.get_by_role("tab", name="Board").click()
                                expect(page.locator("#view-board")).to_be_visible()
                                expect(page.get_by_text("Local fixture evidence ready", exact=True).first).to_be_visible()
                                page.get_by_role("tab", name="Members").click()
                                expect(page.locator("#view-members")).to_be_visible()
                                page.get_by_role("tab", name="Graph").click()
                                expect(page.locator("#canvas")).to_be_visible()
                                page.get_by_role("tab", name="Mission").click()
                                expect(page.locator("#overview-goal")).to_be_visible()
                                page.set_viewport_size({"width":390, "height":844})
                                self.assertTrue(page.evaluate("document.documentElement.scrollWidth <= innerWidth"))
                                if page.locator("#task-map g[data-task='verify-release']").get_attribute("aria-pressed") != "true":
                                    page.locator("#task-map g[data-task='verify-release']").click()
                                expect(inspector.get_by_role("heading", name="verify-release")).to_be_visible()
                                expect(inspector.get_by_role("button", name="Copy merge command")).to_be_visible()
                                first_box=page.locator("#task-map g[data-task='collect-evidence']").bounding_box()
                                second_box=page.locator("#task-map g[data-task='verify-release']").bounding_box()
                                self.assertGreater(second_box["y"], first_box["y"])
                                if screenshots:
                                    page.screenshot(path=image_dir / "mission-mobile.png", full_page=True)
                                page.set_viewport_size({"width":1440, "height":900})
                                orch.create("mission-beta", [task("unrelated")], "Independent second plan")
                                app.publish_plan_events()
                                switch = page.locator("#sidebar-plans button[data-sidebar-key='plan-mission-beta']")
                                expect(switch).to_be_visible(timeout=10000)
                                switch.click()
                                expect(page.locator("#overview-goal")).to_have_text("Independent second plan")
                                expect(page.locator("#task-map g[data-task='unrelated']")).to_be_visible()
                                expect(inspector.get_by_role("heading", name="verify-release")).to_have_count(0)
                                self.assertEqual(errors, [])
                            finally:
                                browser.close()
                    finally:
                        server.shutdown()
                        thread.join()
            finally:
                orch.close()
                engine.close()


if __name__ == "__main__":
    unittest.main()
