"""Real stdio protocol fixture; no model or real provider credentials required."""
import json
import os
from pathlib import Path
from queue import Queue
import subprocess
import sys
import tempfile
import threading
import unittest

from codex_app_server import Usage, disabled_config, run_app_server

SID = "57f8c87e-84a0-4d84-a4ce-37c6cabf0afd"
TID = "fixture-turn"
PROVIDER = r"""
import os,sys,json
sid="57f8c87e-84a0-4d84-a4ce-37c6cabf0afd"
turn="fixture-turn"
mode=sys.argv[1]
def send(x): print(json.dumps(x),flush=True)
def reply(i,v): send({"id":i,"result":v})
def emit(method,p): send({"method":method,"params":{"threadId":sid,**p}})
def thread(): return {"id":sid,"sessionId":sid,"cwd":os.getcwd(),"originator":"localswarm-owned" if mode!="wrong-owner" else "codex_desktop","ephemeral":False}
def tokens(n):
 return {"inputTokens":n,"cachedInputTokens":0,"outputTokens":n,"reasoningOutputTokens":0,"totalTokens":2*n}
def finish():
 emit("thread/tokenUsage/updated",{"turnId":turn,"tokenUsage":{"last":tokens(2),"total":tokens(12)}})
 emit("thread/tokenUsage/updated",{"turnId":turn,"tokenUsage":{"last":tokens(3),"total":tokens(15)}})
 emit("thread/tokenUsage/updated",{"turnId":turn,"tokenUsage":{"last":tokens(3),"total":tokens(15)}})
 emit("item/completed",{"turnId":turn,"item":{"type":"agentMessage","text":"receipt"}})
 emit("turn/completed",{"turn":{"id":turn,"status":"completed"}})
for line in sys.stdin:
 row=json.loads(line);method=row.get("method");i=row.get("id");p=row.get("params",{})
 if method=="initialize":reply(i,{})
 elif method=="config/read":reply(i,{"config":{"features":{"apps":False,"hooks":False,"multi_agent":False},"web_search":"disabled","mcp_servers":{},"plugins":{}}})
 elif method=="thread/read":reply(i,{"thread":thread()})
 elif method in ("thread/start","thread/resume"):reply(i,{"thread":thread(),"approvalPolicy":"never","sandbox":{"type":"readOnly","networkAccess":False}})
 elif method=="turn/start":
  emit("turn/started",{"turn":{"id":turn,"status":"inProgress"}})
  reply(i,{"turn":{"id":turn,"status":"inProgress"}})
  if mode=="normal":
   send({"id":"approval","method":"item/commandExecution/requestApproval","params":{}})
  elif mode=="early":
   finish()
 elif row.get("id")=="approval":
  assert row["result"]["decision"]=="decline"
  finish()
 elif method=="turn/steer":
  assert p["expectedTurnId"]==turn
  reply(i,{"turnId":turn});finish()
 elif method=="turn/interrupt":
  assert p["turnId"]==turn
  reply(i,{})
  emit("turn/completed",{"turn":{"id":turn,"status":"interrupted"}})
"""


class AppServerTest(unittest.TestCase):
    def run_fixture(self, mode, **extra):
        with tempfile.TemporaryDirectory() as d:
            source = Path(d) / "provider.py"
            source.write_text(PROVIDER, encoding="utf-8")
            req = {"repo_path": d, "role": "verifier", "workspace": "inherit", **extra}
            return run_app_server(req, [sys.executable, str(source), mode], os.environ.copy(), "fixture", 10)

    def test_receipt_and_cumulative_usage_not_duplicate(self):
        for mode in ("normal", "early"):
            with self.subTest(mode=mode):
                r = self.run_fixture(mode)
                self.assertEqual((r["session_id"], r["turn_id"], r["status"], r["content"]),
                                 (SID, TID, "waiting", "receipt"))
                self.assertEqual(r["usage"]["input_tokens"], 5)
                self.assertEqual(r["usage"]["total_tokens"], 10)

    def test_resume_rejects_unowned_thread(self):
        r = self.run_fixture("wrong-owner", session_id=SID)
        self.assertEqual(r["status"], "failed")
        self.assertIn("[session]", r["content"])

    def test_durable_steer_ack(self):
        events, q = [], Queue()
        q.put({"seq": 23, "content": "fixture update"})
        r = self.run_fixture("steer", steer_queue=q, provider_event=events.append)
        self.assertEqual(r["status"], "waiting")
        self.assertTrue(any(e.get("steer_seq") == 23 and e.get("steer_status") == "accepted" for e in events))

    def test_interrupt_exact_active_turn(self):
        stop = threading.Event()
        events = []
        def on_event(e):
            events.append(e)
            if e["status"] == "running":
                stop.set()
        r = self.run_fixture("interrupt", cancel_event=stop, provider_event=on_event)
        self.assertEqual((r["status"], r["turn_id"]), ("cancelled", TID))
        self.assertTrue(any(e["status"] == "interrupted" for e in events))

    def test_configuration_switches_are_local_and_fail_closed(self):
        switches = disabled_config({"mcp_servers": {"swarm": {}, "extra": {"command": "private"}, "off": {"enabled": False}},
                                   "plugins": {"other@market": {"enabled": True}}})
        self.assertEqual(switches, ["-c", "mcp_servers.extra.enabled=false", "-c", "plugins.other@market.enabled=false"])
        self.assertIsNone(Usage().result())


if __name__ == "__main__":
    unittest.main()
