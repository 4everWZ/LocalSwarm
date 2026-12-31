"""Owned Codex App Server turns over an operator-provisioned stdio launcher."""
import json
import os
import re
from pathlib import Path
from queue import Empty, Full, Queue
import subprocess
import threading
import time

CLIENT = "localswarm-owned"
USAGE_FIELDS = {
    "inputTokens": "input_tokens", "cachedInputTokens": "cached_input_tokens",
    "outputTokens": "output_tokens", "reasoningOutputTokens": "reasoning_output_tokens",
    "totalTokens": "total_tokens",
}


class ProtocolError(Exception):
    def __init__(self, category="provider"):
        self.category = category


def usage_values(row):
    if not isinstance(row, dict):
        return None
    values = {name: row.get(key) for key, name in USAGE_FIELDS.items()}
    return values if all(type(n) is int and n >= 0 for n in values.values()) else None


class Usage:
    """The provider's cumulative totals, less the baseline inferred from first new usage."""
    def __init__(self):
        self.baseline = self.latest = None
        self.invalid = False

    def feed(self, usage):
        total = usage_values(usage.get("total"))
        last = usage_values(usage.get("last"))
        if total is None or last is None:
            self.invalid = True
            return
        if self.baseline is None:
            self.baseline = {k: total[k] - last[k] for k in total}
        if (any(n < 0 for n in self.baseline.values()) or
                self.latest and any(total[k] < self.latest[k] for k in total)):
            self.invalid = True
        self.latest = total

    def result(self):
        if self.invalid or self.latest is None:
            return None
        return {k: self.latest[k] - self.baseline[k] for k in self.latest}


class Connection:
    def __init__(self, child, deadline, cancellation):
        self.child, self.deadline, self.cancel = child, deadline, cancellation
        self.incoming = Queue(maxsize=256)
        self.counter = 0
        self.tail = bytearray()
        self.closed = threading.Event()
        self.readers = []
        for stream, target in ((child.stdout, self._read), (child.stderr, self._stderr)):
            thread = threading.Thread(target=target, args=(stream,), daemon=True)
            thread.start()
            self.readers.append(thread)

    def _put(self, msg):
        while not self.closed.is_set():
            try:
                self.incoming.put(msg, timeout=.1)
                return
            except Full:
                pass

    def _read(self, stream):
        try:
            with stream:
                for line in stream:
                    try:
                        obj = json.loads(line)
                    except (ValueError, UnicodeError):
                        obj = ProtocolError()
                    self._put(obj)
        finally:
            self._put(None)

    def _stderr(self, stream):
        with stream:
            while chunk := stream.read1(4096):
                del self.tail[:max(0, len(self.tail) + len(chunk) - 4096)]
                self.tail.extend(chunk)

    def send(self, obj):
        try:
            self.child.stdin.write((json.dumps(obj, ensure_ascii=False) + "\n").encode("utf-8"))
            self.child.stdin.flush()
        except (BrokenPipeError, OSError, ValueError):
            raise ProtocolError() from None

    def request(self, method, params):
        self.counter += 1
        self.send({"id": self.counter, "method": method, "params": params})
        return self.counter

    def notify(self, method, params):
        self.send({"method": method, "params": params})

    def receive(self, *, limit=None):
        while time.monotonic() < (limit if limit is not None else self.deadline):
            try:
                row = self.incoming.get(timeout=.05)
            except Empty:
                return {}
            if row is None:
                from runner import classify_failure
                raise ProtocolError(classify_failure(bytes(self.tail).decode("utf-8", "replace")) or "provider")
            if not isinstance(row, dict):
                raise ProtocolError()
            if "method" in row and "id" in row:
                self.deny(row)
                continue
            return row
        raise ProtocolError("timeout")

    def deny(self, row):
        """No request from a model/provider may grant permissions or access tokens."""
        if row["method"] in ("item/commandExecution/requestApproval", "item/fileChange/requestApproval"):
            self.send({"id": row["id"], "result": {"decision": "decline"}})
        else:
            self.send({"id": row["id"], "error": {"code": -32601, "message": "Not authorized by LocalSwarm"}})

    def rpc(self, method, params):
        ident = self.request(method, params)
        while True:
            if self.cancel.is_set():
                raise ProtocolError("cancelled")
            row = self.receive()
            if row.get("id") == ident:
                return rpc_result(row)


def rpc_result(row):
    if isinstance(row.get("result"), dict):
        return row["result"]
    from runner import classify_failure
    raise ProtocolError(classify_failure(str(row.get("error", ""))) or "provider")


def _same_path(a, b):
    return isinstance(a, str) and Path(a).resolve() == Path(b).resolve()


def validate_thread(thread, req):
    from uuid import UUID
    ident = thread.get("id")
    try:
        UUID(ident)
    except (ValueError, TypeError, AttributeError):
        raise ProtocolError("session") from None
    if (not _same_path(thread.get("cwd"), req["repo_path"]) or thread.get("ephemeral") is True
            or thread.get("originator") != CLIENT or thread.get("sessionId", ident) != ident
            or thread.get("forkedFromId")):
        raise ProtocolError("session")
    if req.get("session_id") and ident != req["session_id"]:
        raise ProtocolError("session")
    return ident


def _input(text):
    return [{"type": "text", "text": text, "text_elements": []}]


def disabled_config(config):
    """Return only local startup switches, never credential/config values."""
    switches = []
    for section in ("mcp_servers", "plugins"):
        entries = config.get(section) or {}
        if not isinstance(entries, dict):
            raise ProtocolError("sandbox")
        for name, entry in entries.items():
            if section == "mcp_servers" and name == "swarm":
                continue
            if not isinstance(entry, dict) or entry.get("enabled", True):
                if not re.fullmatch(r"[A-Za-z0-9_@-]+", name):
                    raise ProtocolError("sandbox")
                switches.extend(["-c", f"{section}.{name}.enabled=false"])
    return switches


def validate_bridge(config, argv):
    """Check the actual effective MCP bridge when invoked through the runner."""
    expected = {}
    prefix = "mcp_servers.swarm."
    for value in argv:
        if isinstance(value, str) and value.startswith(prefix):
            key, sep, raw = value[len(prefix):].partition("=")
            if sep and key in ("command", "args", "env_vars", "enabled_tools"):
                expected[key] = json.loads(raw)
    if not expected:
        return  # isolated wire fixtures have no MCP bridge
    actual = (config.get("mcp_servers") or {}).get("swarm") or {}
    if (actual.get("enabled") is False or actual.get("required") is not True
            or any(actual.get(k) != v for k, v in expected.items())
            or actual.get("env") or actual.get("url") or actual.get("bearer_token_env_var")):
        raise ProtocolError("sandbox")


def run_app_server(req, argv, env, prompt, timeout, *, _restricted=False):
    """Use one local stdio process per turn; persisted owned thread survives shutdown."""
    from runner import stop_worker, windows_process_job, worker_failure
    cancellation = req.get("cancel_event") or threading.Event()
    deadline = time.monotonic() + timeout
    sid, tid, final, pending = req.get("session_id"), None, "", {}
    usage = Usage()

    def event(status, **extra):
        callback = req.get("provider_event")
        if callback:
            callback({"session_id": sid, "turn_id": tid, "status": status,
                      "usage": usage.result(), **extra})

    def receipt(status, category=None):
        if category:
            result = worker_failure(sid, category)
        else:
            result = {"session_id": sid, "status": status}
            if status == "waiting":
                result["content"] = final or "Codex turn exited; waiting for a mention."
        result.update(turn_id=tid, usage=usage.result())
        return result

    if cancellation.is_set():
        return receipt("cancelled")
    try:
        child = subprocess.Popen(argv, cwd=req["repo_path"], env=env, stdin=subprocess.PIPE,
                                 stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                 start_new_session=os.name != "nt")
    except OSError:
        return receipt("failed", "cli")
    close_job = windows_process_job(child) if os.name == "nt" else None
    conn = Connection(child, deadline, cancellation)
    restart = None
    try:
        conn.rpc("initialize", {"clientInfo": {"name": CLIENT, "title": "LocalSwarm", "version": "1"}})
        conn.notify("initialized", {})
        config = conn.rpc("config/read", {"cwd": req["repo_path"], "includeLayers": False})["config"]
        extra = disabled_config(config)
        if extra:
            if _restricted:
                raise ProtocolError("sandbox")
            restart = argv[:argv.index("app-server")] + extra + argv[argv.index("app-server"):]
            raise ProtocolError("restrict_configuration")
        if (config.get("features", {}).get("apps") is not False
                or config.get("features", {}).get("hooks") is not False
                or config.get("web_search") != "disabled"
                or config.get("features", {}).get("multi_agent") is not False):
            raise ProtocolError("sandbox")
        validate_bridge(config, argv)
        # Launcher owns the OS sandbox. Never override its named permission profile with
        # the less precise legacy sandbox property or grant approvals via RPC.
        params = {"cwd": req["repo_path"], "approvalPolicy": "never"}
        if req.get("model") not in (None, "default"):
            params["model"] = req["model"]
        if sid:
            prior = conn.rpc("thread/read", {"threadId": sid, "includeTurns": False})["thread"]
            validate_thread(prior, req)
            params.update(threadId=sid, excludeTurns=True)
            result = conn.rpc("thread/resume", params)
        else:
            result = conn.rpc("thread/start", params)
        sid = validate_thread(result["thread"], req)
        if result.get("approvalPolicy") != "never":
            raise ProtocolError("sandbox")
        sandbox = result.get("sandbox", {})
        read_only = req["role"] in ("verifier", "coordinator") or req.get("workspace") == "inherit"
        if (sandbox.get("type") != ("readOnly" if read_only else "workspaceWrite")
                or sandbox.get("networkAccess") not in (False, None)):
            raise ProtocolError("sandbox")
        event("thread_started")
        if cancellation.is_set():
            return receipt("cancelled")
        params = {"threadId": sid, "input": _input(prompt)}
        if req.get("reasoning_effort"):
            params["effort"] = req["reasoning_effort"]
        # Notifications can precede the turn/start response. Keep them in the stream
        # and accept only the exact emitted thread and acknowledged turn identity.
        start_id = conn.request("turn/start", params)
        early = []
        interrupt_id = None
        interrupt_deadline = None
        steering = req.get("steer_queue")
        while True:
            now = time.monotonic()
            timed_out = now >= deadline and not cancellation.is_set()
            if (cancellation.is_set() or timed_out) and interrupt_deadline is None:
                interrupt_deadline = now + 5
            if interrupt_deadline is not None and tid and interrupt_id is None:
                interrupt_id = conn.request("turn/interrupt", {"threadId": sid, "turnId": tid})
            if interrupt_deadline is not None and now >= interrupt_deadline:
                raise ProtocolError("cancelled" if cancellation.is_set() else "timeout")
            if tid and interrupt_deadline is None and steering is not None and not pending and not early:
                try:
                    item = steering.get_nowait()
                except Empty:
                    pass
                else:
                    content = item.get("content") if isinstance(item, dict) else item
                    seq = item.get("seq") if isinstance(item, dict) else None
                    if isinstance(content, str) and content:
                        try:
                            ident = conn.request("turn/steer", {"threadId": sid, "expectedTurnId": tid,
                                                               "input": _input(content)})
                        except ProtocolError:
                            if seq is not None:
                                event("running", steer_seq=seq, steer_status="unknown")
                            raise
                        pending[ident] = seq
            row = early.pop(0) if tid and early else conn.receive(limit=interrupt_deadline)
            if row.get("id") == start_id:
                turn = rpc_result(row)["turn"]
                tid = turn["id"]
                if not isinstance(tid, str) or not tid:
                    raise ProtocolError()
                event("running")
                continue
            ident = row.get("id")
            if ident in pending:
                seq = pending.pop(ident)
                if seq is not None:
                    accepted = isinstance(row.get("result"), dict) and row["result"].get("turnId") == tid
                    event("running", steer_seq=seq, steer_status="accepted" if accepted else "unknown")
                continue
            method, data = row.get("method"), row.get("params", {})
            if not isinstance(data, dict) or data.get("threadId") != sid:
                continue
            if not tid:
                if len(early) >= 256:
                    raise ProtocolError()
                early.append(row)
                continue
            if method == "thread/tokenUsage/updated" and data.get("turnId") == tid:
                usage.feed(data.get("tokenUsage", {}))
                event("running")
            elif method == "item/completed" and data.get("turnId") == tid:
                item = data.get("item", {})
                if item.get("type") == "agentMessage":
                    final = str(item.get("text", ""))[:4000]
            elif method == "turn/completed" and data.get("turn", {}).get("id") == tid:
                turn = data["turn"]
                status = turn.get("status")
                if status == "completed" and not cancellation.is_set() and interrupt_deadline is None:
                    event("completed")
                    return receipt("waiting")
                if cancellation.is_set() or status == "interrupted":
                    event("interrupted")
                    return receipt("cancelled")
                if interrupt_deadline is not None:
                    raise ProtocolError("timeout")
                from runner import classify_failure
                raise ProtocolError(classify_failure(str(turn.get("error", ""))) or "provider")
    except ProtocolError as exc:
        if restart is not None:
            pass
        else:
            status = "cancelled" if cancellation.is_set() or exc.category == "cancelled" else "failed"
            event(status)
            return receipt(status, None if status == "cancelled" else exc.category)
    except (KeyError, TypeError, ValueError):
        return receipt("failed", "provider")
    finally:
        for seq in pending.values():
            if seq is not None:
                event("running", steer_seq=seq, steer_status="unknown")
        conn.closed.set()
        try:
            child.stdin.close()
        except OSError:
            pass
        try:
            child.wait(timeout=2)
        except subprocess.TimeoutExpired:
            if close_job:
                close_job()
            else:
                stop_worker(child)
            child.wait(timeout=5)
        finally:
            if close_job:
                close_job()
        for reader in conn.readers:
            reader.join(timeout=1)
    if restart is not None:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return receipt("failed", "timeout")
        return run_app_server(req, restart, env, prompt, remaining, _restricted=True)
