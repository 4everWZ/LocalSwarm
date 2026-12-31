"""Opt-in native end-to-end checks: bounded coordinator or writing-plan turns in a disposable repo."""
import argparse
from collections import deque
import json
import os
from pathlib import Path
import queue
import subprocess
import sys
import tempfile
import threading
import time
from urllib.parse import urlsplit

from swarm import remote


def wait_for(check, timeout, label):
    deadline=time.monotonic()+timeout
    while time.monotonic()<deadline:
        value=check()
        if value:
            return value
        time.sleep(.25)
    raise RuntimeError(f"Timed out: {label}")


def verify_writing_plan(call, port, owner, operator_code, repo, base, model, effort, receipt_path):
    budget={"model":model,"reasoning_effort":effort}
    plan_id="native-proof"
    task_id="proof"
    expected=b"LOCALSWARM-NATIVE-PROOF"
    task={"id":task_id,"dependencies":[],"role":"worker","backend":"codex","model_tier":"coordinator",
          "reasoning_effort":effort,"verifier_backend":"codex","verifier_model_tier":"coordinator",
          "verifier_reasoning_effort":effort,"allowed_paths":["proof.txt"],"max_attempts":1,
          "criterion":("Create only proof.txt with exactly the ASCII/UTF-8 bytes LOCALSWARM-NATIVE-PROOF, "
                       "no newline, no BOM. The implementation uses the assigned workspace only, "
                       "does not commit or edit other paths, and reports ready via swarm_report without revision. "
                       "The verifier independently reads the exact pinned bytes without modifying the checkout, "
                       "then reports the exact revision and pass/rework using the prescribed swarm_report.")}
    call("swarm_plan",{"plan_id":plan_id,"goal":"One isolated native write/pinned verification fixture",
                       "coordinator":budget,"tasks":[task]})
    def passed():
        data=call("swarm_status",{"plan_id":plan_id})
        t=data["tasks"][0]
        if t["status"] in ("blocked","canceled"):
            raise RuntimeError(f"Native task {t['status']}: {str(t.get('evidence',''))[:200]}")
        return t if t["status"]=="passed" else None
    actual=wait_for(passed,155,"actual native implementation and pinned verifier")
    assert actual["attempt"]==1 and not actual["integrated"]
    assert not (repo/"proof.txt").exists()
    preview=call("swarm_merge",{"worker_name":actual["worker"]})
    assert preview["ready"] and preview["paths"]==["proof.txt"]
    assert preview["revision"]==actual["revision"] and preview["base_revision"]==base
    command={"worker":actual["worker"],"revision":preview["revision"],"base_revision":preview["base_revision"]}
    try:
        remote(port,owner,"/operator-merge",command)
    except RuntimeError as exc:
        assert "operator capability required" in str(exc)
    else:
        raise AssertionError("The owner MCP key unexpectedly authorized terminal integration")
    # This is the same endpoint and exact revision/base the terminal command uses.
    # The operator code is captured only from this explicitly authorized disposable fixture.
    remote(port,operator_code,"/operator-merge",command)
    final=call("swarm_status",{"plan_id":plan_id})["tasks"][0]
    assert final["integrated"] and final["revision"]==preview["revision"]
    assert (repo/"proof.txt").read_bytes()==expected
    assert subprocess.check_output(["git","-C",str(repo),"rev-parse","HEAD"],text=True).strip()==preview["revision"]
    assert subprocess.check_output(["git","-C",str(repo),"diff","--name-only",base,"HEAD"],text=True).splitlines()==["proof.txt"]
    assert not subprocess.check_output(["git","-C",str(repo),"status","--porcelain"],text=True).strip()
    usage=call("swarm_usage",{"plan_id":plan_id})
    runs=usage["attempts"]
    assert len(runs)==2 and usage["known_attempts"]==2 and usage["unknown_attempts"]==0
    assert {r["actor"] for r in runs}=={actual["worker"],actual["verifier"]}
    assert all(r["backend"]=="codex" and r["model"]==model and r["reasoning_effort"]==effort
               and r["plan_attempt"]==1 and r["task_id"]==task_id
               and r["provider_status"]=="completed" and r["usage"]["input_tokens"]>0 for r in runs)
    assert len({r["session_id"] for r in runs})==2
    assert call("swarm_coordinator_status")["attempts"]==0
    receipt={"actual_provider":True,"model":model,"effort":effort,"actual_write_plan":True,
             "worker_verifier_distinct_sessions":True,"operator_owner_key_denied":True,
             "terminal_exact_revision_integration":True,"only_allowed_file_changed":True,
             "final_git_clean":True,"exact_file_bytes":expected.decode(),"coordinator_turns":0,
             "base_revision":base,"verified_revision":preview["revision"],"plan_attempt":1,
             "usage":[{"role":"worker" if r["actor"]==actual["worker"] else "verifier",
                       "status":r["status"],"provider_status":r["provider_status"],
                       "usage":r["usage"],"duration_seconds":r["duration_seconds"]} for r in reversed(runs)]}
    print(json.dumps(receipt,ensure_ascii=False),flush=True)
    if receipt_path: receipt_path.write_text(json.dumps(receipt,indent=2)+"\n",encoding="utf-8")
    return receipt


def verify(executable, model, effort, receipt_path=None, *, scenario="coordinator"):
    root=Path(__file__).resolve().parents[1]
    budget={"model":model,"reasoning_effort":effort}
    with tempfile.TemporaryDirectory(prefix=".lmc-",dir=Path.home()) as folder:
        state=Path(folder); repo=state/"r"
        subprocess.run(["git","init","-q",str(repo)],check=True)
        subprocess.run(["git","-C",str(repo),"-c","user.name=Native fixture",
                        "-c","user.email=fixture@example.invalid","commit","--allow-empty","-qm","initial"],check=True)
        base=subprocess.check_output(["git","-C",str(repo),"rev-parse","HEAD"],text=True).strip()
        owner_file=state/"owner.key"
        cmd=[sys.executable,"-B",str(root/"swarm.py"),"--port","0","serve","--repo",str(repo),
             "--db",str(state/"b.db"),"--owner-file",str(owner_file),"--codex-launcher",
             str(root/"examples/codex/windows_launcher.py"),"--codex-executable",str(executable),
             "--codex-app-server","--coordinator-model",model,"--coordinator-reasoning-effort",effort,
             "--max-workers","2","--worker-timeout","65","--archive-days","0","--idle-seconds","7"]
        proc=subprocess.Popen(cmd,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,encoding="utf-8",
                              errors="replace",creationflags=subprocess.CREATE_NO_WINDOW if os.name=="nt" else 0)
        startup=queue.Queue(); operator_codes=queue.Queue(); errors=deque(maxlen=12)
        def stdout():
            for line in proc.stdout:
                if line.startswith("Private board: "):
                    startup.put(urlsplit(line.split(": ",1)[1].strip()).port)
                if line.startswith("Operator code (not in MCP): "):
                    operator_codes.put(line.split(": ",1)[1].strip())
        def stderr():
            for line in proc.stderr:
                errors.append(line.strip()[:200])
        threads=[threading.Thread(target=stdout,daemon=True),threading.Thread(target=stderr,daemon=True)]
        for thread in threads: thread.start()
        port=None; owner=None
        def call(name,args=None):
            return remote(port,owner,"/rpc",{"name":name,"args":args or {}})
        def status():
            return call("swarm_coordinator_status")
        def finished(n):
            data=status()
            if data["phase"]=="blocked":
                raise RuntimeError("Native coordinator blocked: "+str(data.get("reason",""))[:250])
            return data if data["phase"]=="idle" and data["attempts"]==n else None
        try:
            port=startup.get(timeout=20)
            owner=owner_file.read_text().strip()
            if scenario=="write-plan":
                return verify_writing_plan(call,port,owner,operator_codes.get(timeout=5),
                                           repo,base,model,effort,receipt_path)
            brief=("Disposable LocalSwarm native acceptance ONLY. Never edit files, run commands, delegate tasks, "
                   "use the network, or merge anything. On the first operator start event, invoke swarm_status, "
                   "then board_post exactly NATIVE-MISSION-START, no mentions and no status, and finish. "
                   "If later given a genuine scheduler cancellation of fixture-worker, invoke swarm_status, "
                   "then board_post exactly NATIVE-MISSION-WAKE and finish. Do not poll or perform other actions.")
            ack=call("swarm_coordinator_start",{"coordinator":budget,"brief":brief,"request_id":"native-start"})
            assert ack["receipt"]["request_id"]=="native-start"
            one=wait_for(lambda:finished(1),75,"initial real managed turn")
            assert one["session_id"] and one["turn_id"]
            assert any(e["actor"]=="coordinator" and e["source"]=="board" and e["content"]=="NATIVE-MISSION-START"
                       for e in call("board_read",{"limit":100}))
            # Same request ID is a read of its stored action receipt; no second submit.
            retry=call("swarm_coordinator_start",{"coordinator":budget,"brief":brief,"request_id":"native-start"})
            assert retry["receipt"]["seq"]==ack["receipt"]["seq"]
            first_usage=[r for r in call("swarm_usage")["attempts"] if r["actor"]=="coordinator"]
            assert len(first_usage)==1 and first_usage[0]["usage"] and first_usage[0]["usage"]["input_tokens"]>0
            partial={"actual_provider":True,"model":model,"effort":effort,"coordinator_turns":1,
                     "initial_mcp_board_receipt":True,"idempotent_start":True,
                     "usage":[first_usage[0]["usage"]],"second_wake_pending":True}
            print(json.dumps(partial),flush=True)
            if receipt_path: receipt_path.write_text(json.dumps(partial,indent=2)+"\n",encoding="utf-8")
            call("swarm_spawn",{"name":"fixture-worker","role":"worker","brief":"Isolated mock fixture",
                                "allowed_paths":[],"backend":"mock"})
            wait_for(lambda:any(m["name"]=="fixture-worker" and not m["active"] and m["turns"]>=1
                                for m in call("swarm_members")),12,"actual fixture worker parked")
            assert status()["attempts"]==1
            # Explicit authorized cancellation of this disposable worker emits the
            # real scheduler decision. No model input is manually appended.
            call("swarm_cancel",{"worker_name":"fixture-worker"})
            two=wait_for(lambda:finished(2),75,"actual scheduler decision resumes bound thread")
            assert two["session_id"]==one["session_id"] and two["turn_id"]!=one["turn_id"]
            events=call("board_read",{"limit":100})
            assert any(e["actor"]=="fixture-worker" and e["source"]=="scheduler" and e["status"]=="cancelled"
                       for e in events)
            assert any(e["actor"]=="coordinator" and e["source"]=="board" and e["content"]=="NATIVE-MISSION-WAKE"
                       for e in events)
            usage=call("swarm_usage")
            turns=[r for r in usage["attempts"] if r["actor"]=="coordinator"]
            assert len(turns)==2 and all(t["provider_status"]=="completed" for t in turns)
            assert len(turns)==2 and all(t["usage"] and t["usage"]["input_tokens"]>0
                                        and t["usage"]["output_tokens"]>0 for t in turns)
            time.sleep(1)
            assert status()["attempts"]==2
            assert subprocess.check_output(["git","-C",str(repo),"rev-parse","HEAD"],text=True).strip()==base
            assert not subprocess.check_output(["git","-C",str(repo),"status","--porcelain"],text=True).strip()
            call("swarm_coordinator_stop",{"request_id":"native-stop"})
            assert status()["phase"]=="disabled"
            receipt={"actual_provider":True,"model":model,"effort":effort,"coordinator_turns":2,
                     "same_owned_session":True,"distinct_turns":True,"initial_mcp_board_receipt":True,
                     "actual_scheduler_cancel_wake":True,"second_mcp_board_receipt":True,"idle_no_extra_turn":True,
                     "idempotent_start":True,"unchanged_target_git":True,
                     "usage":[{"status":t["status"],"provider_status":t.get("provider_status"),
                               "usage":t["usage"],"duration_seconds":t["duration_seconds"]} for t in reversed(turns)],
                     "unknown_attempts":usage["unknown_attempts"]}
            print(json.dumps(receipt,ensure_ascii=False),flush=True)
            if receipt_path: receipt_path.write_text(json.dumps(receipt,indent=2)+"\n",encoding="utf-8")
            return receipt
        finally:
            if proc.poll() is None and owner is not None:
                try:
                    if scenario=="coordinator":
                        call("swarm_coordinator_stop",{"request_id":"native-final-cleanup"})
                    else:
                        task=call("swarm_status",{"plan_id":"native-proof"})["tasks"][0]
                        if not task["integrated"] and task["status"]!="canceled":
                            call("swarm_cancel",{"plan_id":"native-proof","task_id":"proof"})
                except Exception: pass
            try: proc.wait(timeout=85)
            except subprocess.TimeoutExpired:
                proc.kill(); proc.wait(timeout=5)
            for thread in threads: thread.join(timeout=2)
            if proc.returncode not in (0,None):
                print("Fixture service exit:",proc.returncode,file=sys.stderr)


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--codex-executable",type=Path,required=True)
    parser.add_argument("--model",required=True)
    parser.add_argument("--effort",default="low")
    parser.add_argument("--receipt",type=Path)
    parser.add_argument("--scenario",choices=("coordinator","write-plan"),default="coordinator")
    args=parser.parse_args()
    verify(args.codex_executable,args.model,args.effort,args.receipt,scenario=args.scenario)
