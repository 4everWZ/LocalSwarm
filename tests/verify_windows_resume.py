"""Native integration check: python tests/verify_windows_resume.py."""

import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import tempfile
import time
from contextlib import closing

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from swarm import get_owner, remote


def wait_for(check, timeout=120):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(.3)
    raise TimeoutError("native worker did not reach the expected state")


def row_of(db, name):
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
        conn.row_factory = sqlite3.Row
        return dict(conn.execute("SELECT * FROM workers WHERE name=?", (name,)).fetchone())


def context_of(path):
    result = []
    for line in path.read_text(encoding="utf-8").splitlines():
        record = json.loads(line)
        if record.get("type") == "turn_context":
            ctx = record["payload"]
            result.append((ctx.get("model"), ctx.get("effort", ctx.get("reasoning_effort"))))
    return result


def check(process, state, cli, coordinator):
    log_path = state / "service.log"

    def port_from_log():
        if process.poll() is not None:
            raise RuntimeError("native fixture service failed to start")
        match = re.search(r"^Private board: http://127\.0\.0\.1:(\d+)/open/",
                          log_path.read_text(encoding="utf-8"), re.M)
        return int(match[1]) if match else None

    port = wait_for(port_from_log, 20)
    owner = get_owner(state / "owner.key")

    def rpc(tool, **args):
        return remote(port, owner, "/rpc", {"name": tool, "args": args})

    initial = rpc("swarm_policy", coordinator=coordinator)["preview"]["standard"]["auto"]
    rpc("swarm_spawn", name="native-recovery", role="worker", backend="codex",
        brief="Fixture only. Do not use commands or edit files. On each turn, post to @coordinator "
              "with status waiting and the text 'native session receipt', then finish.",
        allowed_paths=["sample.txt"], coordinator=coordinator)
    db = state / "board.db"

    def finished(turn):
        member = row_of(db, "native-recovery")
        if member["turns"] == turn and not member["active"] and member["session_id"]:
            return member
        return None

    first = wait_for(lambda: finished(1))
    context_root = Path(os.environ.get("CODEX_HOME") or Path.home() / ".codex")
    session = first["session_id"]
    rollout = wait_for(lambda: next((context_root / "sessions").rglob(f"*{session}.jsonl"), None), 10)
    with rollout.open(encoding="utf-8") as records:
        meta = json.loads(records.readline())["payload"]
    if Path(meta["cwd"]).resolve().parent.parent != state:
        raise AssertionError("refusing to use a session outside the disposable fixture")
    try:
        queued = rpc("swarm_resume", worker_name="native-recovery", coordinator=coordinator,
                     model_tier="coordinator", reasoning_effort="low")
        assert queued["model"] == coordinator["model"]
        second = wait_for(lambda: finished(2))
        assert second["session_id"] == session and second["repo_path"] == first["repo_path"]
        assert context_of(rollout)[-2:] == [
            (initial["model"], initial["reasoning_effort"]), (coordinator["model"], "low"),
        ], "Codex's saved turn settings differ from the requested routes"
        receipts = [event for event in rpc("board_read", actor="native-recovery", limit=50)
                    if event["source"] == "board" and event["status"] == "waiting"]
        assert len(receipts) == 2
        print(f"Native Windows resume verified with {cli.name}: "
              f"{initial['model']} {initial['reasoning_effort']} -> {coordinator['model']} low, same session.")
    finally:
        rollout.unlink(missing_ok=True)


def main():
    if os.name != "nt":
        raise SystemExit("Run this check in native Windows.")
    from catalog import resolve_codex

    cli = resolve_codex()
    coordinator = {"model": "gpt-6.2-sol", "reasoning_effort": "high"}
    scratch = ROOT / "tmp"
    scratch.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=scratch, prefix="native-resume-") as name:
        state = Path(name)
        repo = state / "repo"
        subprocess.run(["git", "init", "-q", repo], check=True)
        subprocess.run(["git", "-C", repo, "-c", "user.name=LocalSwarm Test",
                        "-c", "user.email=test@example.invalid", "commit", "-qm", "Base", "--allow-empty"], check=True)
        with (state / "service.log").open("wb") as log:
            argv = [sys.executable, ROOT / "swarm.py", "--port", "0", "serve", "--repo", repo,
                    "--db", state / "board.db", "--owner-file", state / "owner.key",
                    "--codex-launcher", ROOT / "examples/codex/windows_launcher.py",
                    "--codex-executable", cli, "--worker-timeout", "90"]
            with subprocess.Popen(argv, stdout=log, stderr=log, cwd=repo,
                                  creationflags=subprocess.CREATE_NO_WINDOW) as process:
                try:
                    check(process, state, cli, coordinator)
                finally:
                    if process.poll() is None:
                        taskkill = Path(os.environ["SYSTEMROOT"]) / "System32" / "taskkill.exe"
                        subprocess.run([taskkill, "/PID", str(process.pid), "/T", "/F"], capture_output=True)
                        process.wait(timeout=10)


if __name__ == "__main__":
    main()
