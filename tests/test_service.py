"""Exercise the real local HTTP and MCP surfaces with the mock runner."""
import json
from http.cookiejar import CookieJar
import os
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPConnection
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import Request, build_opener, HTTPCookieProcessor, ProxyHandler

from engine import Engine
from runner import command, parse_result, run_with_launcher
from swarm import Service, make_handler, mock_runner, remote
from http.server import ThreadingHTTPServer


class ServiceTest(unittest.TestCase):
    def test_wait_filters_events_does_not_hold_service_lock_and_releases_disconnect(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            engine = Engine(root / "board.db", root, mock_runner)
            app = Service(engine, "owner", "view")
            app.add_actor("worker-token", "builder")
            server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(app))
            thread = threading.Thread(target=server.serve_forever)
            thread.start()

            def rpc(name, args, token="owner"):
                return remote(server.server_port, token, "/rpc", {"name": name, "args": args})

            def check_requests(expected):
                deadline = time.monotonic() + 4
                while time.monotonic() < deadline:
                    with app.lock:
                        if app.requests == expected:
                            return
                    time.sleep(.01)
                self.fail(f"expected {expected} open requests, found {app.requests}")

            try:
                with ThreadPoolExecutor(max_workers=1) as pool:
                    pending = pool.submit(rpc, "swarm_wait", {"since_seq": 0, "timeout_seconds": 5})
                    check_requests(1)
                    rpc("board_post", {"content": "ordinary discussion"})
                    self.assertFalse(pending.done())
                    engine.post("builder", ["coordinator"], "Needs a decision")
                    reply = pending.result(timeout=2)
                self.assertEqual([row["content"] for row in reply["events"]], ["Needs a decision"])
                self.assertFalse(reply["timed_out"])
                self.assertFalse(reply["has_more"])
                self.assertTrue(rpc("swarm_wait", {"since_seq": reply["next_seq"], "timeout_seconds": 0})["timed_out"])
                with self.assertRaisesRegex(RuntimeError, "coordinator action only"):
                    rpc("swarm_wait", {"since_seq": 0}, "worker-token")

                connection = HTTPConnection("127.0.0.1", server.server_port, timeout=2)
                try:
                    connection.request("POST", "/rpc",
                                       json.dumps({"name": "swarm_wait", "args": {"since_seq": reply["next_seq"]}}),
                                       {"Authorization": "Bearer owner", "Content-Type": "application/json"})
                    check_requests(1)
                finally:
                    connection.close()
                check_requests(0)
            finally:
                app.stop.set()
                server.shutdown()
                server.server_close()
                thread.join()
                engine.close()

    def test_browser_cookie_keeps_two_checkouts_open(self):
        with tempfile.TemporaryDirectory() as name:
            root = Path(name)
            engines = [Engine(root / f"{index}.db", root, mock_runner) for index in range(2)]
            servers = [ThreadingHTTPServer(("127.0.0.1", 0), make_handler(Service(
                engine, "owner", f"view-{index}"))) for index, engine in enumerate(engines)]
            threads = [threading.Thread(target=server.serve_forever, daemon=True) for server in servers]
            for thread in threads:
                thread.start()
            try:
                http = build_opener(ProxyHandler({}), HTTPCookieProcessor(CookieJar()))
                urls = [f"http://127.0.0.1:{server.server_port}" for server in servers]
                for index, url in enumerate(urls):
                    with http.open(url + f"/open/view-{index}") as response:
                        self.assertEqual(response.status, 200)
                for url in urls:
                    with http.open(url + "/board/messages") as response:
                        self.assertEqual(response.status, 200)
            finally:
                for server, thread, engine in zip(servers, threads, engines):
                    server.shutdown()
                    server.server_close()
                    thread.join()
                    engine.close()

    def test_idle_lifecycle_respects_requests_and_lease(self):
        class IdleEngine:
            def has_work(self):
                return False

        app = Service(IdleEngine(), "owner", "view", idle_seconds=30, clock=lambda: 10)
        self.assertFalse(app.should_drain(0))
        self.assertTrue(app.admit())
        self.assertFalse(app.should_drain(60))
        app.release()
        app.lease({"id": "a" * 32})
        self.assertFalse(app.should_drain(74))
        self.assertFalse(app.should_drain(75))
        self.assertFalse(app.should_drain(104))
        self.assertTrue(app.should_drain(105))
        self.assertFalse(app.admit())

    def test_bridge_roles_replay_and_http(self):
        with tempfile.TemporaryDirectory() as name:
            root = Path(name)
            subprocess.run(["git", "init", "-q", name], check=True)
            subprocess.run(["git", "-C", name, "-c", "user.name=Test", "-c",
                            "user.email=test@example.invalid", "commit", "--allow-empty",
                            "-m", "initial"], check=True, capture_output=True)
            e = Engine(root / "board.db", root, mock_runner)
            app = Service(e, "owner-secret", "view-secret", operator="operator-secret")
            app.add_actor("worker-secret", "build")
            server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(app))
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            port = server.server_port
            url = f"http://127.0.0.1:{port}"
            http = build_opener(ProxyHandler({}))
            try:
                pending = remote(port, "owner-secret", "/rpc", {"name": "swarm_spawn", "args": {
                    "name": "build", "role": "worker", "brief": "Build a local test fixture",
                    "allowed_paths": ["README.md"],
                }})
                self.assertEqual(pending["name"], "build")
                with self.assertRaisesRegex(RuntimeError, "coordinator"):
                    remote(port, "worker-secret", "/rpc", {"name": "swarm_merge",
                                                          "args": {"worker_name": "build"}})
                with self.assertRaisesRegex(RuntimeError, "operator capability"):
                    remote(port, "owner-secret", "/operator-merge", {})
                with self.assertRaisesRegex(RuntimeError, "unknown argument"):
                    remote(port, "worker-secret", "/rpc", {"name": "board_post", "args": {
                        "actor": "coordinator", "content": "spoof",
                    }})
                for _ in range(100):
                    e.tick()
                    if any(x["status"] == "waiting" for x in e.read()):
                        break
                    time.sleep(.005)
                self.assertEqual(e.members()[0]["session_id"], "mock-build")
                with self.assertRaises(HTTPError) as exc:
                    http.open(url + "/snapshot")
                self.assertEqual(exc.exception.code, 403)
                q = Request(url + "/snapshot", headers={"Cookie": "swarm_view=view-secret"})
                with http.open(q) as response:
                    snapshot = json.load(response)
                self.assertNotIn("session_id", snapshot["members"][0])
                self.assertNotIn("repo_path", snapshot["members"][0])
                since = snapshot["events"][-1]["seq"]
                remote(port, "owner-secret", "/rpc", {"name": "board_post", "args": {
                    "mentions": ["@build"], "content": "Wake up",
                }})
                e.tick()
                req = Request(url + f"/events?since={since}", headers={"Cookie": "swarm_view=view-secret"})
                with http.open(req, timeout=3) as stream:
                    self.assertEqual(stream.readline().strip(), f"id: {since + 1}".encode())
                    self.assertIn(b"Wake up", stream.readline())
                owner_file = root / "owner"
                owner_file.write_text("owner-secret")
                call = dict(jsonrpc="2.0", id=1, method="tools/list")
                cli = subprocess.run([sys.executable, "swarm.py", "--port", str(port), "mcp",
                                      "--owner-file", str(owner_file)], input=json.dumps(call) + "\n",
                                     text=True, capture_output=True, check=True)
                names = {tool["name"] for tool in json.loads(cli.stdout)["result"]["tools"]}
                self.assertTrue({"swarm_inbox", "swarm_policy", "swarm_spawn"} <= names)
            finally:
                app.stop.set()
                server.shutdown()
                server.server_close()
                thread.join()
                e.close()

    def test_provider_launch_flags_and_receipts(self):
        sid = "70bc01ab-d74d-4c87-8178-14fb0a01cd03"
        spec = {"actor":"reviewer", "role":"verifier", "backend":"codex", "repo_path":"/tmp/test",
                "brief":"Review the local docs", "events":[], "allowed_paths":[], "session_id":sid,
                "model": "gpt-6.1-terra", "reasoning_effort": "xhigh"}
        args, prompt = command(spec, 7420)
        self.assertIn("read-only", args)
        self.assertEqual(args[args.index("exec") + 1], "resume")
        self.assertEqual(args[-2:], [sid, "-"])
        self.assertIn('model_reasoning_effort="xhigh"', args)
        self.assertIn('mcp_servers.swarm.tools.swarm_report.approval_mode="approve"', args)
        stdout = "\n".join(json.dumps(x) for x in [
            {"type":"thread.started","thread_id":sid},
            {"type":"item.completed","item":{"type":"agent_message","text":"done"}},
            {"type":"turn.completed"},
        ])
        self.assertEqual(parse_result("codex", stdout, 0, sid)["content"], "done")
        self.assertEqual(parse_result("codex", stdout, 1, sid)["status"], "failed")
        spec = {**spec, "backend": "claude", "model": "default", "reasoning_effort": None}
        args, prompt = command(spec, 7420)
        self.assertIn("Read,Glob,Grep", args)
        self.assertNotIn("Bash", " ".join(args))
        self.assertEqual(args[-2:], ["--resume", sid])
        stdout = json.dumps({"type":"result","subtype":"success","session_id":sid,"result":"done"})
        self.assertEqual(parse_result("claude", stdout, 0, sid)["content"], "done")
        self.assertEqual(parse_result("claude", "{}", 0, sid)["status"], "failed")

    def test_messages_received_before_first_turn_reach_worker_prompt(self):
        req = {"actor": "builder", "role": "worker", "backend": "codex", "repo_path": "/tmp/test",
               "brief": "Update README", "allowed_paths": ["README.md"],
               "events": [{"status": "spawned", "content": "Redundant brief"},
                          {"seq": 2, "actor": "peer", "content": "Use marker cedar-429"}]}
        _, prompt = command(req, 7420)
        self.assertIn('"actor": "peer"', prompt)
        self.assertIn("cedar-429", prompt)
        self.assertNotIn("Redundant brief", prompt)
        self.assertIn("Final reply text stays in your session", prompt)
        self.assertIn("Post your completion summary with board_post and status done.", prompt)
        _, prompt = command({**req, "plan_id": "docs"}, 7420)
        self.assertNotIn("Post your completion summary with board_post and status done.", prompt)

    @unittest.skipUnless(os.name == "nt", "native Windows MCP host")
    def test_windows_mcp_survives_invalid_requests(self):
        root = Path(__file__).resolve().parents[1]
        source = root / "examples" / "codex" / "global-swarm-windows.py"
        with tempfile.TemporaryDirectory() as name:
            state = Path(name)
            host = state / source.name
            host.write_bytes(source.read_bytes())
            (state / "global-settings.json").write_text(json.dumps({"previous_checkout": name}), encoding="utf-8")
            requests = [
                "{",
                "[]",
                '{"jsonrpc":"2.0","id":1}',
                '{"jsonrpc":"2.0","id":2,"method":"initialize","params":null}',
                '{"jsonrpc":"2.0","method":"notifications/initialized"}',
                '{"jsonrpc":"2.0","id":3,"method":"ping"}',
            ]
            response = subprocess.run([sys.executable, str(host)], cwd=state,
                                      env=os.environ | {"PYTHONPATH": str(root)},
                                      input="\n".join(requests) + "\n", encoding="utf-8",
                                      capture_output=True, check=True, timeout=5)
            *invalid, ping = map(json.loads, response.stdout.splitlines())
            self.assertEqual([r["id"] for r in invalid], [None, None, 1, 2])
            self.assertEqual([r["error"] for r in invalid], [{"code": -32600, "message": "invalid request"}] * 4)
            self.assertEqual(ping, {"jsonrpc": "2.0", "id": 3, "result": {}})

    @unittest.skipUnless(os.name == "nt", "native Windows launcher")
    def test_windows_inherited_launcher_supports_external_git_metadata(self):
        path = Path(__file__).resolve().parents[1] / "examples" / "codex" / "windows_launcher.py"
        launch = runpy.run_path(str(path))["main"]
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            checkout, common_git, linked = root / "checkout", root / "git metadata", root / "linked"
            codex = root / "codex.exe"
            codex.touch()
            subprocess.run(["git", "init", "-q", "--separate-git-dir", str(common_git), str(checkout)], check=True)
            subprocess.run(["git", "-C", str(checkout), "-c", "user.name=Test", "-c",
                            "user.email=test@example.invalid", "commit", "--allow-empty", "-qm", "initial"], check=True)
            subprocess.run(["git", "-C", str(checkout), "worktree", "add", "-q", "--detach", str(linked)], check=True)
            with patch.dict(os.environ, {"LOCALSWARM_CODEX_EXE": str(codex), "LOCALSWARM_WORKSPACE": "inherit"}):
                for repo in (checkout, linked):
                    with (self.subTest(repo=repo.name), patch("pathlib.Path.cwd", return_value=repo),
                          patch.object(sys, "argv", [str(path), "codex", "-C", str(repo), "-s", "read-only", "exec"]),
                          patch("subprocess.call", return_value=0) as start):
                        self.assertEqual(launch(), 0)
                        argv, = start.call_args.args
                        self.assertEqual(argv[:3], [str(codex), "-C", str(repo)])
                        profile = next(arg for arg in argv if arg.startswith("permissions.localswarm="))
                        self.assertIn(f'{json.dumps(common_git.as_posix())} = "read"', profile)
                        self.assertIn('":workspace_roots" = { "." = "read"', profile)

    @unittest.skipUnless(os.name == "nt", "native Windows provider shutdown")
    def test_windows_reaps_cli_that_stays_alive_after_completed_receipt(self):
        sid = "70bc01ab-d74d-4c87-8178-14fb0a01cd03"
        rows = [{"type": "thread.started", "thread_id": sid},
                {"type": "item.completed", "item": {"type": "agent_message", "text": "done"}},
                {"type": "turn.completed"}]
        transcript = "\n".join(json.dumps(row) for row in rows)
        with tempfile.TemporaryDirectory() as temp:
            launcher = Path(temp) / "launcher.py"
            launcher.write_text(f"import sys, time\nsys.stdin.read()\nprint({transcript!r}, flush=True)\ntime.sleep(60)\n",
                                encoding="utf-8")
            app = Service(None, "owner", "browser")
            req = {"actor": "builder", "role": "worker", "backend": "codex", "repo_path": temp,
                   "brief": "Test shutdown", "allowed_paths": []}
            result = run_with_launcher(req, app, 7420, launcher, timeout=10)
            self.assertEqual(result, {"session_id": sid, "status": "waiting", "content": "done"})
            self.assertFalse(app.actors)


if __name__ == "__main__":
    unittest.main()
