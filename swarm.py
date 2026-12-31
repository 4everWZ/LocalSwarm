"""Local Swarm: stdio MCP bridge, durable scheduler, read-only web board."""
import argparse
import base64
import getpass
import hashlib
import http.cookies
import json
import os
from pathlib import Path
import re
import secrets
import select
import socket
import sys
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

from budget import AUTO_MODELS, Budget, MODEL_TIERS, RoutingPolicy, TASK_LEVELS
from engine import Engine, SCREENSHOT_BYTES
from runner import WORKER_TOOLS


def encode(obj):
    return json.dumps(obj, ensure_ascii=False, separators=(',', ':')).encode()


def schema(props, required=()):
    return dict(type="object", properties=props, required=list(required),
                additionalProperties=False)


STR = {"type": "string", "maxLength": 12000}
STRS = {"type": "array", "maxItems": 50, "items": STR}
COORDINATOR = schema({"model": STR, "reasoning_effort": STR}, ("model", "reasoning_effort"))
TASK_LEVEL = {"enum": list(TASK_LEVELS)}
MODEL_TIER = {"enum": list(MODEL_TIERS)}
SEQ = {"type": "integer", "minimum": 0}
RESUME_ROUTE = {"model": STR, "reasoning_effort": STR, "model_tier": MODEL_TIER}
SCREENSHOT_BASE64 = 4 * ((SCREENSHOT_BYTES + 2) // 3)
TASK = schema({"id": STR, "dependencies": STRS, "role": STR,
               "backend": {"enum": ["mock", "codex", "claude"]}, "model": STR,
               "allowed_paths": STRS, "criterion": STR,
               "task_level": TASK_LEVEL, "model_tier": MODEL_TIER, "verifier_model_tier": MODEL_TIER,
               "reasoning_effort": STR, "verifier_reasoning_effort": STR,
               "max_attempts": {"type": "integer", "minimum": 1, "maximum": 5},
               "verifier_backend": {"enum": ["mock", "codex", "claude"]}, "verifier_model": STR,
               "topic": {"type": "string", "maxLength": 120}},
              ("id", "dependencies", "role", "backend", "allowed_paths", "criterion"))
TOOLS = {
    "swarm_coordinator_start": ("Explicitly start or resume the one LocalSwarm-owned Codex coordinator thread.",
                    schema({"coordinator": COORDINATOR, "brief": STR, "request_id": STR},
                           ("coordinator","brief","request_id"))),
    "swarm_coordinator_status": ("Read managed coordinator state (does not dispatch).", schema({})),
    "swarm_coordinator_message": ("Send an operator input to the bound coordinator thread, idempotently.",
                    schema({"content": STR, "request_id": STR}, ("content","request_id"))),
    "swarm_coordinator_stop": ("Stop the managed coordinator, retaining state and evidence.",
                    schema({"request_id": STR}, ("request_id",))),
    "swarm_usage": ("Read actual provider usage for known attempts; unknown is not zero.",
                    schema({"plan_id": STR})),
    "swarm_plan": ("Create a dependency plan for the authorized local work.",
                   schema({"plan_id": STR, "goal": STR, "coordinator": COORDINATOR,
                           "tasks": {"type": "array", "maxItems": 64, "items": TASK}},
                          ("plan_id", "goal", "tasks"))),
    "swarm_status": ("Read one plan and its task evidence, or all plans.",
                     schema({"plan_id": STR, "compact": {"type": "boolean"}})),
    "swarm_members": ("Read member activity, models, and waiting state.",
                      schema({"plan_id": STR})),
    "swarm_wait": ("Wait for actionable coordinator events, optionally for one plan. "
                   "Repository-wide waits also include manual workers' done posts.",
                   schema({"since_seq": SEQ, "plan_id": STR,
                           "timeout_seconds": {"type": "integer", "minimum": 0, "maximum": 25}},
                          ("since_seq",))),
    "swarm_cancel": ("Cancel a manual member by name or an unintegrated plan task by plan and task ID.",
                     schema({"worker_name": STR, "plan_id": STR, "task_id": STR})),
    "swarm_resume": ("Resume a paused Codex member, or start another attempt of a blocked plan task.",
                     schema({"worker_name": STR, "plan_id": STR, "task_id": STR,
                             "coordinator": COORDINATOR, **RESUME_ROUTE,
                             **{"verifier_" + key: value for key, value in RESUME_ROUTE.items()}})),
    "swarm_plan_amend": ("Append tasks or extend allowed paths for future attempts of a plan.",
                         schema({"plan_id": STR, "expected_revision": SEQ, "request_id": STR,
                                 "coordinator": COORDINATOR,
                                 "tasks": {"type": "array", "maxItems": 64, "items": TASK},
                                 "allowed_paths": {"type": "array", "items": schema(
                                     {"task_id": STR, "paths": STRS}, ("task_id", "paths"))}},
                                ("plan_id", "expected_revision", "request_id"))),
    "swarm_policy": ("Read the optional service ceiling or preview routes for the active Codex coordinator.",
                     schema({"coordinator": COORDINATOR})),
    "swarm_inbox": ("Read a bounded page of board messages addressed to you, excluding routine run output.",
                    schema({"since_seq": SEQ, "through_seq": SEQ,
                            "limit": {"type": "integer", "minimum": 1, "maximum": 50}})),
    "swarm_report": ("Submit authenticated evidence. Ready without a SHA checkpoints scoped changes; pass/rework requires the exact review SHA.",
                     schema({"plan_id": STR, "task_id": STR, "revision": STR,
                             "verdict": {"enum": ["ready", "pass", "rework"]}, "evidence": STR},
                            ("plan_id", "task_id", "verdict", "evidence"))),
    "swarm_spawn": ("Start an approved local development task.",
                    schema({"name": STR, "role": {"enum": ["worker", "verifier"]},
                            "workspace": {"enum": ["isolated", "inherit"], "description":
                                          "Set inherit for a read-only manual Codex worker with empty allowed_paths."},
                            "brief": STR, "allowed_paths": STRS,
                            "backend": {"enum": ["mock", "codex", "claude"]}, "model": STR,
                            "task_level": TASK_LEVEL, "model_tier": MODEL_TIER, "reasoning_effort": STR,
                            "coordinator": COORDINATOR,
                            "review_worker": STR, "review_revision": STR},
                           ("name", "role", "brief", "allowed_paths"))),
    "swarm_screenshot": ("Publish a still PNG as timeline evidence for a plan task.",
                         schema({"plan_id": STR, "task_id": STR, "caption": {"type": "string", "maxLength": 160},
                                 "png_base64": {"type": "string", "maxLength": SCREENSHOT_BASE64}},
                                ("plan_id", "task_id", "caption", "png_base64"))),
    "board_post": ("Post as the authenticated actor. Mention @name, @coordinator or @plan:<plan-id>.",
                   schema({"mentions": STRS, "content": STR, "plan_id": STR, "status": {"enum": ["waiting", "done"]}},
                          ("content",))),
    "board_read": ("Read detailed board events in sequence order. Use actor and limit to focus a lookup.",
                   schema({"since_seq": SEQ, "actor": STR, "plan_id": STR,
                           "limit": {"type": "integer", "minimum": 1, "maximum": 100}})),
    "swarm_merge": ("Preview integration. An operator must separately approve the exact revision.",
                    schema({"worker_name": STR}, ("worker_name",))),
}
COORDINATOR_TOOLS = tuple(name for name in TOOLS if name != "swarm_report")
MANAGED_OPERATOR_TOOLS = frozenset(("swarm_coordinator_start","swarm_coordinator_stop","swarm_coordinator_message"))
MANAGED_COORDINATOR_TOOLS = tuple(name for name in COORDINATOR_TOOLS
                                  if name not in MANAGED_OPERATOR_TOOLS and name != "swarm_wait")


def validate(data, spec):
    if not isinstance(data, dict):
        raise ValueError("expected an object")
    if not (set(spec["required"]) <= data.keys() <= spec["properties"].keys()):
        raise ValueError("missing or unknown argument")
    for k, v in data.items():
        s = spec["properties"][k]
        if "enum" in s and v not in s["enum"]:
            raise ValueError(f"invalid {k}")
        typ = s.get("type")
        if typ == "object":
            validate(v, s)
        if typ == "string" and (not isinstance(v, str) or len(v) > s.get("maxLength", 12000)):
            raise ValueError(f"invalid {k}")
        if typ == "array":
            if not isinstance(v, list) or len(v) > s.get("maxItems", 64):
                raise ValueError(f"invalid {k}")
            for item in v:
                specitem = s["items"]
                if specitem.get("type") == "object":
                    validate(item, specitem)
                elif not isinstance(item, str) or len(item) > 300:
                    raise ValueError(f"invalid {k}")
        if typ == "integer" and (type(v) is not int or not s.get("minimum", 0) <= v <= s.get("maximum", 2**63 - 1)):
            raise ValueError(f"invalid {k}")
        if typ == "boolean" and type(v) is not bool:
            raise ValueError(f"invalid {k}")



class Service:
    def __init__(self, engine, owner, browser, backends=("mock",), operator=None, orchestrator=None,
                 budget=None, policy=None, catalog=None, *, idle_seconds=0, archive_days=7,
                 worker_timeout=300, task_timeouts=None,
                 clock=time.monotonic):
        self.engine, self.orchestrator = engine, orchestrator
        self.owner, self.browser, self.operator = owner, browser, operator
        self.backends = frozenset(backends)
        self.budget = budget
        self.catalog = catalog
        self.policy = policy if policy is not None or catalog is None else RoutingPolicy.from_file()
        self.actors = {}
        self.lock = threading.RLock()
        self.actor_lock = threading.Lock()
        self.stop = threading.Event()
        self.idle_seconds = idle_seconds
        self.archive_retention = archive_days * 86400
        self.worker_timeout = worker_timeout
        self.task_timeouts = dict(task_timeouts or {})
        self.clock = clock
        self.idle_since = None
        self.leases = {}
        self.requests = 0
        self.draining = False
        self.scheduler_failed = False

    def admit(self):
        with self.lock:
            if self.draining:
                return False
            self.requests += 1
            self.idle_since = None
            return True

    def release(self):
        with self.lock:
            self.requests -= 1

    def lease(self, data):
        if (not isinstance(data, dict) or set(data) - {"id", "release"}
                or not isinstance(data.get("id"), str) or not re.fullmatch(r"[a-f0-9]{32}", data["id"])
                or type(data.get("release", False)) is not bool):
            raise ValueError("invalid MCP lease")
        with self.lock:
            if data.get("release"):
                self.leases.pop(data["id"], None)
            else:
                self.leases[data["id"]] = self.clock() + 65
        return {"ttl_seconds": 65}

    def should_drain(self, now):
        with self.lock:
            self.leases = {key: expiry for key, expiry in self.leases.items() if expiry > now}
            if (not self.idle_seconds or self.requests or self.leases or self.engine.has_work()
                    or (self.orchestrator and self.orchestrator.depends_on_git())):
                self.idle_since = None
                return False
            if self.idle_since is None:
                self.idle_since = now
            if now - self.idle_since < self.idle_seconds:
                return False
            self.draining = True
            return True

    def add_actor(self, token, name):
        with self.actor_lock:
            self.actors[token] = "managed-coordinator" if name == "coordinator" else name

    def remove_actor(self, token):
        with self.actor_lock:
            self.actors.pop(token, None)

    def actor(self, token):
        if token and secrets.compare_digest(token, self.owner):
            return "coordinator"
        with self.actor_lock:
            return self.actors.get(token)

    def timeout_for_level(self, level):
        return self.task_timeouts.get(level, self.worker_timeout)

    def coordinator_budget(self, args):
        supplied = args.get("coordinator")
        if supplied is None:
            return self.budget
        return Budget(supplied["model"], supplied["reasoning_effort"])

    @staticmethod
    def budget_record(budget):
        return {"model": budget.model, "reasoning_effort": budget.effort} if budget else None

    def codex_models(self, coordinator, explicit=(), *, executable=None):
        if coordinator is None:
            raise ValueError("Codex workers require the active coordinator model and reasoning effort")
        if self.catalog is None:
            raise ValueError("Codex model catalog is not configured on this service")
        required = [coordinator.model, *(model for model in explicit if model not in AUTO_MODELS)]
        options = {"executable": executable} if executable is not None else {}
        models = self.catalog.models(required=required, **options)
        self.policy.validate_coordinator(coordinator, models, ceiling=self.budget)
        return models

    def route(self, backend, model, effort, level, tier, coordinator, models):
        if backend not in self.backends:
            raise ValueError("backend not enabled by the operator")
        if backend == "codex":
            return self.policy.select(coordinator, models, level, model, effort,
                                      model_tier=tier, ceiling=self.budget)
        if effort is not None or tier != "auto" or (backend == "claude" and coordinator is not None):
            raise ValueError("Codex reasoning budgets apply only to Codex workers")
        return model, None

    def plan_tasks(self, tasks, coordinator, models):
        routed = []
        for source in tasks:
            task = dict(source)
            task.setdefault("model", "default")
            task.setdefault("verifier_backend", task["backend"])
            task.setdefault("verifier_model", task["model"] if task["verifier_backend"] == task["backend"]
                            and task.get("verifier_model_tier", "auto") == "auto" else "default")
            level = task.get("task_level", "standard")
            task["timeout"] = self.timeout_for_level(level)
            for prefix in ("", "verifier_"):
                model, effort = self.route(task[prefix + "backend"], task[prefix + "model"],
                                           task.get(prefix + "reasoning_effort"), level,
                                           task.get(prefix + "model_tier", "auto"), coordinator, models)
                task[prefix + "model"] = model
                if effort is not None:
                    task[prefix + "reasoning_effort"] = effort
            routed.append(task)
        return routed

    def submit_plan(self, args):
        if self.orchestrator is None:
            raise ValueError("plan service unavailable")
        tasks = args["tasks"]
        roles = [(task["backend"], task.get("model", "default")) for task in tasks]
        roles.extend((task.get("verifier_backend", task["backend"]), task.get("verifier_model", "default"))
                     for task in tasks)
        if any(backend not in self.backends for backend, _ in roles):
            raise ValueError("backend not enabled by the operator")
        codex = [model for backend, model in roles if backend == "codex"]
        coordinator = self.coordinator_budget(args) if codex else None
        snapshot = self.budget_record(coordinator)
        request = sorted(({**task, "dependencies": sorted(task["dependencies"]),
                           "allowed_paths": sorted(task["allowed_paths"])} for task in tasks), key=lambda task: task["id"])
        plan_id, goal = args["plan_id"], args["goal"]
        replay = self.orchestrator.replay(plan_id, goal, request, snapshot)
        if replay is not None:
            return replay
        models = self.codex_models(coordinator, codex) if codex else None
        routed = self.plan_tasks(tasks, coordinator, models)
        with self.lock:
            replay = self.orchestrator.replay(plan_id, goal, request, snapshot)
            if replay is not None:
                return replay
            result = self.orchestrator.create(plan_id, routed, goal, coordinator=snapshot, request=request)
            self.publish_plan_events()
            return result

    def spawn_worker(self, args):
        if args["name"].startswith("plan-"):
            raise ValueError("member names beginning with plan- are reserved")
        backend = args.get("backend", "mock")
        if backend not in self.backends:
            raise ValueError("backend not enabled by the operator")
        model = args.get("model", "")
        coordinator = self.coordinator_budget(args) if backend == "codex" else None
        models = self.codex_models(coordinator, (model,)) if backend == "codex" else None
        model, effort = self.route(backend, model, args.get("reasoning_effort"),
                                   args.get("task_level", "standard"), args.get("model_tier", "auto"), coordinator, models)
        with self.lock:
            return self.engine.spawn(args["name"], args["role"], args["brief"], args["allowed_paths"], backend, model,
                                     reasoning_effort=effort, coordinator=self.budget_record(coordinator),
                                     timeout=self.timeout_for_level(args.get("task_level", "standard")),
                                     workspace=args.get("workspace", "isolated"),
                                     review_worker=args.get("review_worker"), review_revision=args.get("review_revision"))

    def amend_plan(self, args):
        if self.orchestrator is None:
            raise ValueError("plan service unavailable")
        tasks = args.get("tasks", [])
        paths = {}
        for patch in args.get("allowed_paths", []):
            if patch["task_id"] in paths:
                raise ValueError("duplicate task in allowed_paths")
            paths[patch["task_id"]] = patch["paths"]
        if not tasks and not paths:
            raise ValueError("amendment requires tasks or allowed paths")
        roles = [(task["backend"], task.get("model", "default")) for task in tasks]
        roles.extend((task.get("verifier_backend", task["backend"]), task.get("verifier_model", "default"))
                     for task in tasks)
        codex = [model for backend, model in roles if backend == "codex"]
        budget = self.coordinator_budget(args) if codex else None
        snapshot = self.budget_record(budget)
        request = {"tasks": tasks, "allowed_paths": paths, "coordinator": snapshot}
        plan_id, expected, request_id = args["plan_id"], args["expected_revision"], args["request_id"]
        with self.lock:
            previous = self.orchestrator.replay_amendment(plan_id, expected, request_id, request)
            if previous is not None:
                return previous
        models = self.codex_models(budget, codex) if codex else None
        routed = self.plan_tasks(tasks, budget, models)
        with self.lock:
            result = self.orchestrator.amend(plan_id, expected, request_id, routed, paths, snapshot, request=request)
            self.publish_plan_events()
            return result

    @staticmethod
    def task_target(args):
        worker = args.get("worker_name")
        plan, task = args.get("plan_id"), args.get("task_id")
        if not (worker and plan is None and task is None or worker is None and plan and task):
            raise ValueError("provide either worker_name or both plan_id and task_id")
        return worker, plan, task

    def resume(self, args):
        worker, plan, task = self.task_target(args)
        budget = self.coordinator_budget(args)
        if worker:
            return self.resume_member(worker, args, budget)
        if self.orchestrator is None:
            raise ValueError("plan service unavailable")
        tasks = self.orchestrator.summary(plan, compact=True)["tasks"]
        detail = next((item for item in tasks if item["id"] == task), None)
        if detail is None or detail["status"] != "blocked":
            raise ValueError("only a blocked task can start another attempt")
        explicit = [args.get(prefix + "model", "default") for prefix in ("", "verifier_")
                    if detail[prefix + "backend"] == "codex"]
        models = self.codex_models(budget, explicit) if explicit else None
        routing = {}
        level = detail.get("task_level", "standard")
        for prefix in ("", "verifier_"):
            backend = detail[prefix + "backend"]
            model = args.get(prefix + "model", "default" if backend == "codex" else detail[prefix + "model"])
            model, effort = self.route(backend, model, args.get(prefix + "reasoning_effort"), level,
                                       args.get(prefix + "model_tier", "auto"), budget if explicit else None, models)
            routing[prefix + "model"] = model
            if effort is not None:
                routing[prefix + "reasoning_effort"] = effort
        with self.lock:
            result = self.orchestrator.retry_task(plan, task, routing, self.budget_record(budget) if explicit else None,
                                                  expected_attempt=detail["attempt"])
            self.publish_plan_events()
            return result

    def resume_member(self, worker, args, budget):
        member = next((item for item in self.engine.members() if item["name"] == worker), None)
        if member is None or member["backend"] != "codex":
            raise ValueError("resume by member requires an existing Codex member")
        if any(key.startswith("verifier_") for key in args):
            raise ValueError("provide model settings directly for a named member")
        model = args.get("model", "default")
        models = self.codex_models(budget, (model,))
        with self.lock:
            level = "standard"
            if self.orchestrator and (owner := self.orchestrator.task_for_actor(worker)):
                self.orchestrator.validate_resume_member(worker)
                tasks = self.orchestrator.summary(owner[0], compact=True)["tasks"]
                detail = next(item for item in tasks if item["id"] == owner[1])
                level = detail.get("task_level", level)
            model, effort = self.route("codex", model, args.get("reasoning_effort"), level,
                                       args.get("model_tier", "auto"), budget, models)
            result = self.engine.resume(worker, model, effort, self.budget_record(budget))
            if self.orchestrator:
                self.orchestrator.resume_member(worker)
                self.publish_plan_events()
            return result

    def preview_policy(self, args):
        coordinator = self.coordinator_budget(args)
        result = {"coordinator": self.budget_record(coordinator), "ceiling": self.budget_record(self.budget),
                  "task_levels": TASK_LEVELS, "backends": sorted(self.backends)}
        if "coordinator" in args:
            models = self.codex_models(coordinator)
            result["preview"] = preview = {}
            for level in TASK_LEVELS:
                preview[level] = {}
                for tier in MODEL_TIERS:
                    try:
                        model, effort = self.route("codex", "default", None, level, tier, coordinator, models)
                    except ValueError as exc:
                        preview[level][tier] = {"blocked": str(exc)}
                    else:
                        preview[level][tier] = {"model": model, "reasoning_effort": effort}
        return result

    def worker_assignment(self, req, *, executable=None):
        """Use a saved assignment without rerouting when the active coordinator changes."""
        if self.catalog is None or "codex" not in self.backends:
            raise ValueError("Enable a Codex launcher and model catalog to run this saved assignment")
        model, effort = req["model"], req.get("reasoning_effort")
        if req.get("role") == "coordinator":
            assigned = Budget(model, effort)
            self.codex_models(assigned, executable=executable)
            return model, effort
        snapshot = req.get("coordinator")
        if snapshot is None:
            if self.budget is None:
                raise ValueError("legacy Codex assignment has no saved coordinator budget. "
                                 "Use the legacy startup ceiling or submit a new assignment")
            models = self.codex_models(self.budget, (model,), executable=executable)
            return self.route("codex", model, effort, "standard", "auto", self.budget, models)
        if self.budget is not None:
            models = self.codex_models(self.budget, (model,), executable=executable)
            # A fixed service ceiling continues to limit assignments after restart.
            self.route("codex", model, effort, "standard", "auto", self.budget, models)
        else:
            options = {"executable": executable} if executable is not None else {}
            models = self.catalog.models(required=(model,), **options)
        if model not in models or effort not in models[model]:
            raise ValueError(f"Saved Codex assignment {model!r} at {effort!r} is unavailable. "
                             "Restore provider availability or submit a new assignment")
        return model, effort

    def mention_targets(self, mentions):
        targets = []
        for mention in mentions:
            name = mention.removeprefix("@")
            if name.startswith("plan:"):
                if self.orchestrator is None:
                    raise ValueError("plan service unavailable")
                targets.extend(self.orchestrator.plan_members(name.removeprefix("plan:")))
            else:
                targets.append(name)
        return targets

    def integration_preview(self, worker_name):
        with self.lock:
            if self.orchestrator is not None:
                review = self.orchestrator.integration_preview(worker_name)
            else:
                review = self.engine.preview_merge(worker_name)
            blocker = self.engine.integration_blocker(review["base_revision"])
            return {**review, "ready": blocker is None, "blocker": blocker}

    def members(self, plan_id=None):
        with self.lock:
            names = None
            if plan_id is not None:
                if self.orchestrator is None:
                    raise ValueError("plan service unavailable")
                self.orchestrator.summary(plan_id, compact=True)
                names = [member["name"] for member in self.engine.members() if member["plan_id"] == plan_id]
            members = self.engine.member_summary(names=names)
            managed = self.coordinator_status()
            if plan_id is None and (managed["enabled"] or managed["session_id"] or members or
                                    self.engine.read(0, actor="coordinator", limit=1)):
                members.insert(0, {"name": "coordinator", "role": "coordinator",
                                   "status": managed["phase"] if managed["model"] else "coordinating",
                                   "active": managed["phase"]=="running", "waiting_on": [],
                                   "last_message": None, "model": managed["model"],
                                   "reasoning_effort": managed["reasoning_effort"]})
            return members

    def publish_plan_events(self):
        if self.orchestrator is not None:
            keys = []
            for event in self.orchestrator.outbox():
                self.engine.publish_plan_event(event["key"], event["plan_id"], event["content"], event["status"])
                keys.append(event["key"])
            if keys:
                self.orchestrator.ack_outbox(keys)

    def coordinator_status(self):
        return self.engine.coordinator_status()

    def usage_summary(self, plan_id=None):
        if plan_id is not None:
            with self.lock:
                if self.orchestrator is None:
                    raise ValueError("plan service unavailable")
                self.orchestrator.summary(plan_id, compact=True)
        return self.engine.usage_summary(plan_id)

    def tool(self, actor, name, args, *, disconnected=None):
        if name not in TOOLS:
            raise ValueError("unknown tool")
        validate(args, TOOLS[name][1])
        if actor == "managed-coordinator":
            if name not in MANAGED_COORDINATOR_TOOLS:
                raise PermissionError("managed coordinator cannot perform this operator action")
            state = self.coordinator_status()
            if name in ("swarm_plan","swarm_spawn","swarm_plan_amend","swarm_resume",
                        "swarm_cancel","board_post","swarm_screenshot") and (
                        not state["enabled"] or state["phase"] != "running"):
                raise PermissionError("managed coordinator turn is not active")
            actor = "coordinator"
            if name in ("swarm_plan","swarm_spawn","swarm_plan_amend","swarm_resume"):
                bound = {"model":state["model"], "reasoning_effort":state["reasoning_effort"]}
                if args.get("coordinator", bound) != bound:
                    raise ValueError("use the saved managed coordinator budget")
                args = {**args, "coordinator":bound}
                if name == "swarm_spawn":
                    if args.get("backend","codex") != "codex":
                        raise ValueError("managed delegation is Codex-only")
                    args["backend"] = "codex"
                if any(t.get("backend") != "codex" or t.get("verifier_backend","codex") != "codex"
                       for t in args.get("tasks", [])):
                    raise ValueError("managed delegation and verification are Codex-only")
        if name not in WORKER_TOOLS and actor != "coordinator":
            raise PermissionError("coordinator action only")
        if name == "swarm_coordinator_status":
            return self.coordinator_status()
        if name == "swarm_usage":
            return self.usage_summary(args.get("plan_id"))
        if name == "swarm_coordinator_start":
            budget = self.coordinator_budget(args)
            if self.engine.replay_coordinator_start(budget.model,budget.effort,args["brief"],args["request_id"]):
                return {**self.coordinator_status(),"receipt":self.engine.coordinator_receipt(args["request_id"])}
            if not self.engine.managed_available:
                raise ValueError("enable the explicit Codex app-server runtime first")
            self.codex_models(budget)
            self.engine.start_coordinator(budget.model, budget.effort, args["brief"], args["request_id"])
            return {**self.coordinator_status(),"receipt":self.engine.coordinator_receipt(args["request_id"])}
        if name == "swarm_coordinator_message":
            self.engine.message_coordinator(args["content"],args["request_id"])
            return {**self.coordinator_status(),"receipt":self.engine.coordinator_receipt(args["request_id"])}
        if name == "swarm_coordinator_stop":
            self.engine.stop_coordinator(args["request_id"])
            return {**self.coordinator_status(),"receipt":self.engine.coordinator_receipt(args["request_id"])}
        if name == "swarm_plan":
            return self.submit_plan(args)
        if name == "swarm_spawn":
            return self.spawn_worker(args)
        if name == "swarm_policy":
            return self.preview_policy(args)
        if name == "swarm_plan_amend":
            return self.amend_plan(args)
        if name == "swarm_members":
            return self.members(args.get("plan_id"))
        if name == "swarm_wait":
            if args.get("plan_id"):
                with self.lock:
                    if self.orchestrator is None:
                        raise ValueError("plan service unavailable")
                    self.orchestrator.summary(args["plan_id"], compact=True)
            return self.engine.wait_for_events(args["since_seq"], plan_id=args.get("plan_id"),
                                               timeout=args.get("timeout_seconds", 25),
                                               stopped=lambda: self.stop.is_set() or bool(disconnected and disconnected()))
        if name == "swarm_resume":
            return self.resume(args)
        with self.lock:
            if name in ("swarm_status", "swarm_report") and self.orchestrator is None:
                raise ValueError("plan service unavailable")
            if name == "swarm_screenshot":
                if self.orchestrator is None:
                    raise ValueError("plan service unavailable")
                try:
                    png = base64.b64decode(args["png_base64"], validate=True)
                except ValueError:
                    raise ValueError("screenshot must contain valid base64 PNG data") from None
                return self.orchestrator.record_screenshot(args["plan_id"], args["task_id"], actor,
                                                           args["caption"], png)
            if name == "swarm_cancel":
                worker, plan, task = self.task_target(args)
                if worker:
                    if worker.startswith("plan-"):
                        raise ValueError("use plan_id and task_id for a plan member")
                    return self.engine.cancel(worker)
                if self.orchestrator is None:
                    raise ValueError("plan service unavailable")
                result = self.orchestrator.cancel(plan, task)
                self.publish_plan_events()
                return result
            if name in ("swarm_report", "board_post") and actor != "coordinator" and self.engine.is_cancelled(actor):
                raise PermissionError("member was cancelled")
            if name == "swarm_status":
                if args.get("plan_id"):
                    return self.orchestrator.summary(args["plan_id"], compact=args.get("compact", False))
                return self.orchestrator.plans()
            if name == "swarm_inbox":
                return self.engine.inbox(actor, args.get("since_seq", 0), args.get("limit", 20),
                                         through_seq=args.get("through_seq"))
            if name == "swarm_report":
                revision = args.get("revision")
                if not revision and args["verdict"] == "ready":
                    revision = self.orchestrator.checkpoint(args["plan_id"], args["task_id"], actor,
                                                           args["evidence"])
                result = self.orchestrator.report(args["plan_id"], args["task_id"], actor, revision,
                                                  args["verdict"], args["evidence"])
                self.publish_plan_events()
                return {**result, "revision": revision}
            if name == "board_post":
                if actor == "coordinator" and args.get("status") is not None:
                    raise ValueError("coordinator has no scheduling status")
                mentions = args.get("mentions", [])
                plans = {m.removeprefix("@").removeprefix("plan:") for m in mentions
                         if m.removeprefix("@").startswith("plan:")}
                if args.get("plan_id"):
                    if self.orchestrator is None:
                        raise ValueError("plan service unavailable")
                    self.orchestrator.summary(args["plan_id"], compact=True)
                    if actor != "coordinator" and self.orchestrator.plan_for_actor(actor) != args["plan_id"]:
                        raise PermissionError("member does not belong to this plan")
                    plans.add(args["plan_id"])
                return self.engine.post(actor, self.mention_targets(mentions), args["content"],
                                        args.get("status"), plan_ids=plans)
            if name == "board_read":
                return self.engine.read(args.get("since_seq", 0), actor=args.get("actor"), limit=args.get("limit"),
                                        plan_id=args.get("plan_id"))
            return self.integration_preview(args["worker_name"])

    def schedule(self, shutdown=None):
        last_head = None
        next_head_check = next_archive = 0
        needs_tick = True
        while not self.stop.is_set():
            try:
                now = self.clock()
                if self.engine.changed.is_set():
                    self.engine.changed.clear()
                    needs_tick = True
                with self.lock:
                    if self.orchestrator and (needs_tick or now >= next_head_check):
                        head = self.orchestrator.refresh_head()
                        needs_tick |= head != last_head
                        last_head = head
                        next_head_check = now + 1
                    if needs_tick:
                        if self.orchestrator:
                            with self.orchestrator.git_view(refresh=False):
                                self.orchestrator.tick()
                                self.publish_plan_events()
                        self.engine.tick()
                        needs_tick = False
                    if self.orchestrator and self.archive_retention and now >= next_archive:
                        self.engine.maintain_worktrees(self.orchestrator.archive_candidates(),
                                                       time.time(), self.archive_retention)
                        next_archive = now + 600
                    if self.should_drain(now):
                        self.stop.set()
            except Exception as e:
                print(f"scheduler stopped: {type(e).__name__}: {e}", file=sys.stderr)
                with self.lock:
                    self.draining = True
                    self.scheduler_failed = True
                self.stop.set()
            if self.stop.is_set():
                if shutdown:
                    shutdown()
                return
            wait = 1
            if self.idle_since is not None:
                wait = min(wait, max(.001, self.idle_since + self.idle_seconds - self.clock()))
            self.engine.changed.wait(wait)


def make_handler(app):
    from board_api import BoardAPI
    board = BoardAPI(app)
    cookie_name = "swarm_view_" + hashlib.sha256(os.fsencode(app.engine.db_path)).hexdigest()[:16]

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass  # Never log capabilities embedded in preview URLs.

        def response_headers(self, kind, length=None):
            self.send_header("Content-Type", kind)
            if length is not None:
                self.send_header("Content-Length", str(length))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header("Content-Security-Policy",
                             "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; "
                             "connect-src 'self'; img-src 'self' data:; base-uri 'none'; frame-ancestors 'none'")

        def send(self, code, obj, kind="application/json"):
            content = encode(obj) if kind == "application/json" else obj
            self.send_response(code)
            self.response_headers(kind, len(content))
            self.end_headers()
            self.wfile.write(content)

        def valid_origin(self):
            h = f"127.0.0.1:{self.server.server_port}"
            return (self.headers.get("Host") == h and
                    self.headers.get("Origin", f"http://{h}") == f"http://{h}")

        def view_access(self):
            c = http.cookies.SimpleCookie()
            try:
                c.load(self.headers.get("Cookie", ""))
                cookie = c.get(cookie_name) or c.get("swarm_view")
                return cookie is not None and secrets.compare_digest(cookie.value, app.browser)
            except (TypeError, ValueError, http.cookies.CookieError):
                return False

        def do_GET(self):
            if not self.valid_origin():
                return self.send(403, {"error": "unexpected origin"})
            if not app.admit():
                return self.send(503, {"error": "LocalSwarm service is going idle", "not_executed": True})
            try:
                return self.get()
            except (ConnectionError, TimeoutError):
                return  # The browser canceled the request or closed its stream.
            finally:
                app.release()

        def get(self):
            u = urlsplit(self.path)
            if u.path.startswith("/open/") and secrets.compare_digest(u.path[6:], app.browser):
                self.send_response(303)
                self.send_header("Location", "/")
                self.send_header("Set-Cookie", f"{cookie_name}={app.browser}; Path=/; HttpOnly; SameSite=Strict")
                self.send_header("Referrer-Policy", "no-referrer")
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                return
            if not self.view_access():
                return self.send(403, {"error": "open the private board URL printed in the terminal"})
            if u.path == "/":
                return self.send(200, Path(__file__).with_name("board.html").read_bytes(),
                                 "text/html; charset=utf-8")
            if u.path == "/snapshot":
                with app.lock:
                    safe = ("name", "role", "backend", "model", "reasoning_effort", "active")
                    members = [{k: (bool(m[k]) if k == "active" else m[k])
                                for k in safe if k in m} for m in app.engine.members()]
                    data = dict(events=app.engine.read(0), members=members,
                                plans=app.orchestrator.plans() if app.orchestrator else [])
                return self.send(200, data)
            if u.path.startswith("/board/"):
                try:
                    query = parse_qs(u.query)
                    if u.path == "/board/screenshot":
                        return self.send(200, board.screenshot(query), "image/png")
                    return self.send(200, board.get(u.path, query))
                except ValueError as exc:
                    return self.send(400, {"error": str(exc)})
                except KeyError:
                    return self.send(404, {"error": "board item not found"})
            if u.path != "/events":
                return self.send(404, {"error": "not found"})
            try:
                params = parse_qs(u.query)
                since = int(self.headers.get("Last-Event-ID") or params.get("since", ["0"])[0])
                validate({"since_seq": since}, TOOLS["board_read"][1])
                compact = params.get("compact") == ["1"]
            except (ValueError, OverflowError):
                return self.send(400, {"error": "invalid cursor"})
            self.send_response(200)
            self.response_headers("text/event-stream; charset=utf-8")
            self.end_headers()
            self.connection.settimeout(5)
            try:
                while not app.stop.is_set():
                    if compact:
                        rows = [{"seq": seq} for seq in app.engine.sequences(since, 100)]
                    else:
                        rows = app.engine.read(since, limit=100)
                    if not rows:
                        self.wfile.write(b": heartbeat\n\n")
                    for row in rows:
                        since = row["seq"]
                        self.wfile.write(f"id: {since}\ndata: ".encode() + encode(row) + b"\n\n")
                    self.wfile.flush()
                    if len(rows) < 100:
                        app.stop.wait(1)
            except OSError:
                return

        def do_POST(self):
            if not self.valid_origin() or self.path not in ("/rpc", "/operator-merge", "/lease", "/archive-status"):
                return self.send(403, {"error": "unexpected origin or route"})
            raw = self.headers.get("Authorization", "").removeprefix("Bearer ")
            actor = app.actor(raw)
            if self.path == "/operator-merge":
                if not app.operator or not secrets.compare_digest(raw, app.operator):
                    return self.send(403, {"error": "operator capability required"})
            elif not actor or (self.path in ("/lease", "/archive-status") and actor != "coordinator"):
                return self.send(403, {"error": "invalid capability"})
            if not app.admit():
                return self.send(503, {"error": "LocalSwarm service is going idle", "not_executed": True})
            try:
                return self.post(actor)
            finally:
                app.release()

        def post(self, actor):
            try:
                self.connection.settimeout(5)
                length = int(self.headers.get("Content-Length", "0"))
                maximum = SCREENSHOT_BASE64 + 32768 if self.path == "/rpc" else 100000
                if not 0 < length <= maximum:
                    raise ValueError("invalid body length")
                data = json.loads(self.rfile.read(length))
                if not isinstance(data, dict):
                    raise ValueError("expected object")
                if length > 100000 and data.get("name") != "swarm_screenshot":
                    raise ValueError("invalid body length")
                if self.path == "/operator-merge":
                    if set(data) != {"worker", "revision", "base_revision"} or not isinstance(data["worker"], str):
                        raise ValueError("expected worker and reviewed revision")
                    if any(not re.fullmatch("[a-f0-9]{40}|[a-f0-9]{64}", str(data[field]))
                           for field in ("revision", "base_revision")):
                        raise ValueError("exact reviewed commit hash required")
                    with app.lock:
                        if app.orchestrator:
                            result = app.orchestrator.merge(data["worker"], data["revision"], data["base_revision"])
                            app.publish_plan_events()
                        else:
                            result = app.engine.merge(data["worker"], expected_revision=data["revision"],
                                                      expected_base_revision=data["base_revision"])
                elif self.path == "/lease":
                    result = app.lease(data)
                elif self.path == "/archive-status":
                    if data:
                        raise ValueError("archive status takes no arguments")
                    with app.lock:
                        eligible = app.orchestrator.archive_candidates() if app.orchestrator else {}
                        result = app.engine.maintain_worktrees(eligible, time.time(), app.archive_retention, dry_run=True)
                else:
                    result = app.tool(actor, data.get("name"), data.get("args", {}),
                                      disconnected=self.disconnected)
                return self.send(200, {"result": result})
            except (ConnectionError, TimeoutError):
                return
            except PermissionError as e:
                return self.send(403, {"error": str(e)})
            except (ValueError, KeyError, RuntimeError, TypeError, OSError) as e:
                return self.send(400, {"error": str(e)[:500]})

        def disconnected(self):
            # An RPC has one request body. EOF on the read half frees a parked waiter.
            try:
                readable, _, _ = select.select([self.connection], [], [], 0)
                return bool(readable and not self.connection.recv(1, socket.MSG_PEEK))
            except (OSError, ValueError):
                return True

    return Handler


def remote(port, token, path, data):
    r = urllib.request.Request(f"http://127.0.0.1:{port}{path}", encode(data),
                               {"Authorization": f"Bearer {token}",
                                "Content-Type": "application/json"})
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(r, timeout=30) as resp:
            return json.load(resp)["result"]
    except urllib.error.HTTPError as e:
        raise RuntimeError(json.load(e).get("error", "local service error")) from None


def bridge(port, token, coordinator, *, managed=False):
    protocols = ("2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05")
    for row in sys.stdin:
        req = None
        try:
            req = json.loads(row)
            if not isinstance(req, dict) or req.get("jsonrpc") != "2.0":
                raise ValueError("invalid JSON-RPC request")
            if "id" not in req:
                continue
            method, params = req["method"], req.get("params", {})
            if method == "initialize":
                p = params.get("protocolVersion")
                result = {"protocolVersion": p if p in protocols else protocols[0],
                          "capabilities": {"tools": {"listChanged": False}},
                          "serverInfo": {"name": "local-swarm", "version": "0.1.0"}}
                if coordinator:
                    result["instructions"] = "Use LocalSwarm only when the user explicitly requests it for this task."
            elif method == "ping":
                result = {}
            elif method == "tools/list":
                names = MANAGED_COORDINATOR_TOOLS if managed else (COORDINATOR_TOOLS if coordinator else WORKER_TOOLS)
                result = {"tools": [dict(name=n, description=TOOLS[n][0], inputSchema=TOOLS[n][1])
                                    for n in names]}
            elif method == "tools/call":
                try:
                    value = remote(port, token, "/rpc", {"name": params["name"],
                                                          "args": params.get("arguments", {})})
                    result = {"content": [{"type": "text", "text": encode(value).decode()}]}
                except (RuntimeError, OSError, KeyError, TypeError) as e:
                    result = {"isError": True, "content": [{"type": "text", "text": str(e)[:500]}]}
            else:
                print(encode(dict(jsonrpc="2.0", id=req["id"],
                                  error=dict(code=-32601, message="method not found"))).decode(), flush=True)
                continue
            print(encode(dict(jsonrpc="2.0", id=req["id"], result=result)).decode(), flush=True)
        except (ValueError, TypeError, KeyError, AttributeError):
            print(encode(dict(jsonrpc="2.0", id=req.get("id") if isinstance(req, dict) else None,
                              error=dict(code=-32600, message="invalid request"))).decode(), flush=True)


def mock_runner(req):
    event_list = req.get("events") or []
    if req.get("session_id"):
        return {"session_id": req["session_id"], "content": f"Mock resumed with {len(event_list)} new event(s).",
                "status": "waiting"}
    return {"session_id": f"mock-{req['actor']}", "content": "Mock initial turn exited; waiting for a mention.",
            "status": "waiting"}


def get_owner(file, create=False):
    p = Path(file).expanduser()
    if create and not p.exists():
        p.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with os.fdopen(os.open(p, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as f:
            f.write(secrets.token_urlsafe(32) + "\n")
    return p.read_text().strip()


def add_screenshot_arguments(parser):
    parser.add_argument("--plan", required=True)
    parser.add_argument("--task", required=True)
    parser.add_argument("--caption", required=True)
    parser.add_argument("file", type=Path)


def screenshot_arguments(args):
    with args.file.open("rb") as image:
        data = image.read(SCREENSHOT_BYTES + 1)
    if len(data) > SCREENSHOT_BYTES:
        raise ValueError("screenshot must be at most 1 MiB")
    arguments = {"plan_id": args.plan, "task_id": args.task, "caption": args.caption,
                 "png_base64": base64.b64encode(data).decode("ascii")}
    validate(arguments, TOOLS["swarm_screenshot"][1])
    return arguments


def main():
    p = argparse.ArgumentParser(prog="local-swarm")
    p.add_argument("--port", type=int, default=int(os.environ.get("SWARM_PORT", 7420)))
    s = p.add_subparsers(dest="mode", required=True)
    start = s.add_parser("serve")
    start.add_argument("--repo", required=True)
    start.add_argument("--db", required=True)
    start.add_argument("--owner-file", required=True)
    start.add_argument("--codex-launcher", type=Path)
    start.add_argument("--codex-app-server", action="store_true", help="explicitly enable persistent Codex app-server turns")
    start.add_argument("--claude-launcher", type=Path)
    start.add_argument("--coordinator-model")
    start.add_argument("--coordinator-reasoning-effort")
    start.add_argument("--routing-policy", type=Path)
    start.add_argument("--codex-executable", type=Path)
    start.add_argument("--idle-seconds", type=float, default=0, help="stop after this many idle seconds (0 keeps running)")
    start.add_argument("--archive-days", type=float, default=7, help="retain eligible worktrees for this many days (0 disables)")
    start.add_argument("--max-workers", type=int, default=4)
    start.add_argument("--max-turns", type=int, default=8)
    start.add_argument("--worker-timeout", type=int, default=300)
    start.add_argument("--task-timeout", action="append", default=[], metavar="LEVEL=SECONDS")
    m = s.add_parser("mcp")
    m.add_argument("--owner-file")
    m.add_argument("--managed-coordinator", action="store_true")
    g = s.add_parser("merge")
    g.add_argument("worker")
    g.add_argument("--revision", required=True)
    g.add_argument("--base-revision", required=True)
    archive = s.add_parser("archive-status")
    archive.add_argument("--owner-file", required=True)
    capture = s.add_parser("screenshot", help="publish a local PNG to a plan's timeline")
    capture.add_argument("--owner-file", required=True)
    add_screenshot_arguments(capture)
    a = p.parse_args()
    if a.mode == "mcp":
        sys.stdin.reconfigure(encoding="utf-8")
        sys.stdout.reconfigure(encoding="utf-8")
        token = get_owner(a.owner_file) if a.owner_file else os.environ.get("SWARM_ACTOR_TOKEN", "")
        if not token:
            p.error("provide --owner-file or injected worker capability")
        if a.owner_file and a.managed_coordinator:
            p.error("managed coordinator uses an injected capability, not the owner key")
        bridge(a.port, token, bool(a.owner_file), managed=a.managed_coordinator)
    elif a.mode == "merge":
        print(encode(remote(a.port, getpass.getpass("Operator code: "), "/operator-merge",
                            {"worker": a.worker, "revision": a.revision, "base_revision": a.base_revision})).decode())
    elif a.mode == "archive-status":
        print(encode(remote(a.port, get_owner(a.owner_file), "/archive-status", {})).decode())
    elif a.mode == "screenshot":
        try:
            result = remote(a.port, get_owner(a.owner_file), "/rpc",
                            {"name": "swarm_screenshot", "args": screenshot_arguments(a)})
        except (OSError, RuntimeError, ValueError) as exc:
            p.error(str(exc))
        print(encode(result).decode())
    else:
        import math
        from catalog import CodexCatalog, resolve_codex
        from orchestrator import Orchestrator
        if any(not math.isfinite(value) or value < 0 for value in (a.idle_seconds, a.archive_days)):
            p.error("idle seconds and archive days must be finite nonnegative numbers")
        if min(a.max_workers, a.max_turns, a.worker_timeout) < 1:
            p.error("worker limit, turn limit and timeout must be positive integers")
        try:
            task_timeouts = {}
            for setting in a.task_timeout:
                level, seconds_text = setting.split("=", 1)
                seconds = int(seconds_text)
                if level not in TASK_LEVELS or level in task_timeouts or seconds < 1:
                    raise ValueError
                task_timeouts[level] = seconds
        except ValueError:
            p.error("--task-timeout expects each task level at most once and positive integer seconds")
        state = Path(a.db).expanduser().resolve()
        os.umask(0o077)
        state.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        if bool(a.coordinator_model) != bool(a.coordinator_reasoning_effort):
            p.error("the optional fixed ceiling requires both --coordinator-model and --coordinator-reasoning-effort")
        try:
            budget = Budget(a.coordinator_model, a.coordinator_reasoning_effort) if a.coordinator_model else None
            policy = RoutingPolicy.from_file(a.routing_policy) if a.codex_launcher else None
            executable = resolve_codex(a.codex_executable) if a.codex_launcher else None
            resolver = resolve_codex if os.name == "nt" and not a.codex_executable else None
            catalog = CodexCatalog(executable, resolver=resolver) if executable else None
        except (OSError, ValueError) as exc:
            p.error(str(exc))
        if a.codex_app_server and not a.codex_launcher:
            p.error("--codex-app-server requires an explicitly provisioned Codex launcher")
        if a.claude_launcher and (budget is not None or a.codex_launcher):
            p.error("use a separate service for Claude workers without a Codex model budget")
        launchers = {name: launcher.resolve(strict=True) for name, launcher in
                     {"codex": a.codex_launcher, "claude": a.claude_launcher}.items() if launcher}
        for launcher in launchers.values():
            if not launcher.is_file() or not os.access(launcher, os.X_OK):
                p.error("launcher must be an operator-selected local executable")
            if os.name == "nt" and launcher.suffix.lower() not in (".exe", ".py"):
                p.error("Windows launchers must be .exe executables or .py scripts")
        def run(req):
            if req["backend"] == "mock":
                return mock_runner(req)
            if req["backend"] not in launchers:
                return {"status": "blocked", "content": f"Enable the {req['backend']} launcher to run this saved assignment"}
            from runner import run_with_launcher
            worker_cli = None
            if req["backend"] == "codex":
                try:
                    if os.name == "nt":
                        worker_cli = resolve_codex(a.codex_executable)
                    model, effort = app.worker_assignment(req, executable=worker_cli)
                except (OSError, ValueError) as exc:
                    return {"status": "blocked", "content": str(exc)}
                req = {**req, "model": model, "reasoning_effort": effort}
            elif budget is not None:
                raise ValueError("Claude workers cannot run under a Codex budget")
            return run_with_launcher(req, app, server.server_port, launchers[req["backend"]],
                                     timeout=req.get("timeout") or a.worker_timeout,
                                     codex_executable=worker_cli, **({"app_server":True} if a.codex_app_server else {}))
        eng = Engine(state, Path(a.repo).resolve(), run, max_workers=a.max_workers, max_turns=a.max_turns,
                     worker_timeout=a.worker_timeout, managed_available=a.codex_app_server)
        app = Service(eng, get_owner(a.owner_file, True), secrets.token_urlsafe(32),
                      backends=("mock", *launchers), operator=secrets.token_urlsafe(24),
                      orchestrator=Orchestrator(state.with_suffix(state.suffix + ".plans"), eng), budget=budget,
                      policy=policy, catalog=catalog, idle_seconds=a.idle_seconds, archive_days=a.archive_days,
                      worker_timeout=a.worker_timeout, task_timeouts=task_timeouts)
        server = ThreadingHTTPServer(("127.0.0.1", a.port), make_handler(app))
        thread = threading.Thread(target=app.schedule, args=(server.shutdown,), daemon=True)
        thread.start()
        print(f"Private board: http://127.0.0.1:{server.server_port}/open/{app.browser}", flush=True)
        print(f"Operator code (not in MCP): {app.operator}", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            app.stop.set()
            eng.changed.set()
            server.server_close()
            thread.join()
            app.orchestrator.close()
            eng.close()
        if app.scheduler_failed:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
