"""Run three acceptance experiments against the installed router and coordinator."""

import argparse
import json
import os
import secrets
import shutil
import subprocess
import tempfile
import time
from contextlib import contextmanager
from copy import deepcopy
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from fixtures import (
    STATES,
    beacon_experiment,
    categorical,
    equal_probabilities,
    scientific_model,
)


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def write_file(path, value):
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False) + "\n")
    return path


def command(*args, payload=None, error=None):
    run = subprocess.run(
        [str(arg) for arg in args],
        text=True,
        check=False,
        capture_output=True,
        input=json.dumps(payload) if payload is not None else None,
        timeout=45,
    )
    if error is not None:
        check(
            run.returncode != 0 and error in run.stderr,
            f"expected diagnostic {error!r}; got {run.returncode}, {run.stderr!r}",
        )
        return
    if run.returncode:
        raise RuntimeError(
            f"{Path(args[0]).name} {args[1:]} failed: {run.stderr or run.stdout}"
        )
    return json.loads(run.stdout)


class Session:
    def __init__(self, directory):
        self.directory = directory
        self.db = directory / "runs.sqlite"
        self.router = os.environ.get("GNN_ROUTER_BIN", "gnn-router")
        self.coordinator = os.environ.get("GNN_ORCHESTRATE_BIN", "gnn-orchestrate")

    def cli(self, *args):
        return command(self.coordinator, "--db", self.db, *args)

    def portable_topology(self, topology):
        topology = deepcopy(topology)
        for participant in topology["participants"]:
            if "model" in participant:
                for key in ("record", "source"):
                    path = Path(participant["model"][key])
                    dest = self.directory / "models" / path.name
                    dest.parent.mkdir(exist_ok=True)
                    shutil.copyfile(path, dest)
                    participant["model"][key] = str(dest.relative_to(self.directory))
        return topology

    def run(self, name, workflow):
        workflow = dict(workflow, topology=self.portable_topology(workflow["topology"]))
        path = write_file(self.directory / f"{name}.workflow.json", workflow)
        return self.cli("run", path, "--id", name)


def scientific(session):
    workflow = beacon_experiment()
    invalid = deepcopy(workflow["topology"])
    invalid["participants"][2]["ports"]["prior"]["labels"].reverse()
    command(
        session.router,
        "validate",
        write_file(
            session.directory / "reversed.json", session.portable_topology(invalid)
        ),
        error="labels",
    )
    result = session.run("beacon-run", workflow)
    check(result["state"] == "completed", "beacon run did not complete")
    calls = sorted(result["calls"], key=lambda entry: entry["tick"])
    check(
        [(c["participant"], c["tick"]) for c in calls]
        == [("beacon", 0), ("relay", 1), ("beacon", 2)],
        "the feedback route must produce exactly three model calls",
    )
    for entry, expected in zip(
        calls, [[0.2, 0.8], [1 / 9, 8 / 9], [1 / 9, 8 / 9]], strict=True
    ):
        check(
            equal_probabilities(entry["outputs"]["belief"], expected),
            f"incorrect posterior at {entry['participant']} tick {entry['tick']}",
        )
    check(
        set(calls[1]["inputs"]) == {"prior", "observation"}, "relay inputs were split"
    )
    recovered = session.cli("replay", "beacon-run")
    check(result["calls"] == recovered["calls"], "replayed model calls differ")
    return {
        "ringing_probabilities": [call["outputs"]["belief"][1] for call in calls],
        "terminal_tick": calls[-1]["tick"],
        "deliveries": len(result["deliveries"]),
    }


def envelope(identifier, source, payload, evidence_id):
    return {
        "run_id": "evidence-run",
        "id": identifier,
        "tick": 0,
        "source": source,
        "payload": payload,
        "evidence_ids": [evidence_id],
    }


def evidence(session):
    from gnn_router import Topology, route

    def array(direction, **settings):
        return {"direction": direction, "schema": "array", "labels": STATES, **settings}

    sources = [
        {"id": name, "ports": {"belief": array("out"), "likelihood": array("out")}}
        for name in ("microphone", "lamp")
    ]
    receiver = {
        "id": "observer",
        "ports": {
            "stream": array("in", reducer="passthrough"),
            "ordered": {
                "direction": "in",
                "schema": "array",
                "items": "array",
                "item_port": {"labels": STATES},
                "reducer": "collect",
            },
            "mixture": array(
                "in",
                reducer={
                    "kind": "mixture",
                    "weights": {"microphone.belief": 3, "lamp.belief": 1},
                },
            ),
            "posterior": array(
                "in",
                reducer={"kind": "bayes", "prior": [0.5, 0.5], "independent": True},
            ),
        },
    }
    topology = {
        "schema": "gnn-topology/v1",
        "participants": [*sources, receiver],
        "routes": [],
    }
    for name in ("microphone", "lamp"):
        for port in ("stream", "ordered", "mixture", "posterior"):
            out = "likelihood" if port == "posterior" else "belief"
            topology["routes"].append(
                {"from": f"{name}.{out}", "to": f"observer.{port}"}
            )
    messages = [
        envelope("a", "microphone.belief", [0.2, 0.8], "sound"),
        envelope("b", "lamp.belief", [1 / 3, 2 / 3], "light"),
        envelope("c", "microphone.likelihood", [0.2, 0.8], "sound"),
        envelope("d", "lamp.likelihood", [0.3, 0.6], "light"),
    ]
    path = write_file(session.directory / "evidence.topology.json", topology)
    result = command(session.router, "route", path, payload=messages)
    check(
        result == command(session.router, "route", path, payload=messages[::-1]),
        "input arrival order changed a deterministic batch",
    )
    by_port = {}
    for item in result:
        by_port.setdefault(item["target"], []).append(item["payload"])
    check(
        by_port["observer.stream"] == [[0.2, 0.8], [1 / 3, 2 / 3]],
        "pass-through changed packets",
    )
    check(
        by_port["observer.ordered"] == [by_port["observer.stream"]],
        "collection reordered packets",
    )
    check(
        equal_probabilities(by_port["observer.mixture"][0], [7 / 30, 23 / 30]),
        "wrong mixture",
    )
    check(
        equal_probabilities(by_port["observer.posterior"][0], [1 / 9, 8 / 9]),
        "wrong posterior",
    )
    duplicate = deepcopy(messages)
    duplicate[-1]["evidence_ids"] = ["sound"]
    command(
        session.router, "route", path, payload=duplicate, error="duplicate evidence"
    )
    contradictory = deepcopy(messages)
    contradictory[-2]["payload"], contradictory[-1]["payload"] = [1, 0], [0, 1]
    command(
        session.router,
        "route",
        path,
        payload=contradictory,
        error="zero Bayesian evidence",
    )
    custom = deepcopy(topology)
    custom["participants"][-1]["ports"]["mixture"]["reducer"] = "most_confident"

    def most_confident(envelopes, config):
        return max((entry["payload"] for entry in envelopes), key=max)

    plugins = {"most_confident": most_confident}
    extended = route(Topology(custom, reducers=plugins), messages, reducers=plugins)
    winner = next(item for item in extended if item["target"] == "observer.mixture")
    check(winner["payload"] == [0.2, 0.8], "custom reducer returned wrong result")
    return {
        "delivery_count": len(result),
        "bayes": by_port["observer.posterior"][0],
        "mixture": by_port["observer.mixture"][0],
        "extension": winner["payload"],
    }


@contextmanager
def running(server):
    with server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            thread.join()


def llm_server(requests):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            if self.path != "/v1/chat/completions":
                self.send_error(404)
                return
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            requests.append(
                {
                    "prompt": request["messages"][0]["content"],
                    "idempotency": self.headers.get("Idempotency-Key"),
                }
            )
            content = json.dumps(
                {"choices": [{"message": {"content": "Review the beacon reading."}}]}
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            self.wfile.write(content)

    return ThreadingHTTPServer(("127.0.0.1", 0), Handler)


def collaboration_workflow(url):
    beacon, adapter = scientific_model("beacon")
    typed = {"direction": "in", "schema": "string"}
    out = {"direction": "out", "schema": "string"}
    prompt = dict(beacon["ports"]["belief"], direction="in")
    del prompt["variable"]
    topology = {
        "schema": "gnn-topology/v1",
        "participants": [
            {
                "id": "experiment",
                "ports": {"cue": categorical("out", ["clear", "detected"])},
            },
            beacon,
            {"id": "writer", "ports": {"prompt": prompt, "text": out}},
            {"id": "reviewer", "ports": {"text": typed, "decision": out}},
            {"id": "worker", "ports": {"decision": typed, "receipt": out}},
        ],
        "routes": [
            {"from": "experiment.cue", "to": "beacon.observation"},
            {"from": "beacon.belief", "to": "writer.prompt"},
            {"from": "writer.text", "to": "reviewer.text"},
            {"from": "reviewer.decision", "to": "worker.decision"},
        ],
    }
    return {
        "schema": "gnn-workflow/v1",
        "topology": topology,
        "adapters": {
            "beacon": adapter,
            "writer": {
                "kind": "openai",
                "model": "test-model",
                "url": url + "/v1/chat/completions",
            },
            "reviewer": {
                "kind": "human",
                "question": "Release this interpretation to the worker?",
                "consequence": "The worker will record the decision.",
            },
            "worker": {"kind": "worker", "operation": "record-decision"},
        },
        "initial": [{"source": "experiment.cue", "payload": 1, "tick": 0}],
    }


def call_api(base, path, token, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = Request(
        base + path,
        data=data,
        headers={
            "Authorization": "Bearer " + token,
            "Content-Type": "application/json",
        },
    )
    with urlopen(req, timeout=5) as reply:
        return json.load(reply)


def collaboration(session):
    from gnn_orchestrate.store import Store
    from gnn_orchestrate.web import make_server

    requests = []
    with running(llm_server(requests)) as provider:
        workflow = collaboration_workflow(provider)
        first = session.run("reviewed", workflow)
        check(first["state"] == "waiting", "the run must wait for review")
    # The original coordinator CLI has exited and the provider is offline. All
    # following CLI calls and the worker API open the database independently.
    check(
        session.cli("resume", "reviewed")["state"] == "waiting",
        "restart lost the human task",
    )
    human = secrets.token_urlsafe(24)
    worker = secrets.token_urlsafe(24)
    bindings = {"GNN_HUMAN_TOKEN": human, "GNN_WORKER_TOKEN": worker}
    with running(make_server(Store(session.db), port=0, environ=bindings)) as base:

        def tasks(role, token):
            return call_api(base, f"/api/{role}/tasks", token)["tasks"]

        def complete(role, token, task_id, outputs):
            endpoint = f"/api/{role}/tasks/{task_id}"
            call_api(base, endpoint + "/claim", token, {})
            call_api(base, endpoint + "/respond", token, {"outputs": outputs})

        inbox = tasks("human", human)
        check(
            len(inbox) == 1
            and inbox[0]["inputs"]["text"] == "Review the beacon reading.",
            "human inbox missed the model's actual output",
        )
        try:
            tasks("human", worker)
        except HTTPError as exc:
            check(exc.code == 403, "unexpected role authorization response")
        else:
            raise RuntimeError("worker credentials opened a human task")
        task_id = inbox[0]["id"]
        complete("human", human, task_id, {"decision": "approved"})
        # A repeated HTTP response with the same content must be idempotent.
        call_api(
            base,
            f"/api/human/tasks/{task_id}/respond",
            human,
            {"outputs": {"decision": "approved"}},
        )
        pending = session.cli("resume", "reviewed")
        check(pending["state"] == "waiting", "worker should be pending")
        work = tasks("worker", worker)
        check(
            len(work) == 1 and work[0]["inputs"]["decision"] == "approved",
            "worker delivery mismatch",
        )
        complete("worker", worker, work[0]["id"], {"receipt": "recorded"})
    finish = session.cli("resume", "reviewed")
    check(finish["state"] == "completed", "run did not finish")
    replay = session.cli("replay", "reviewed")
    check(
        replay["calls"] == finish["calls"]
        and replay["deliveries"] == finish["deliveries"],
        "replay differed from retained run",
    )
    check(
        len(replay["deliveries"]) == 4 and len(replay["calls"]) == 4,
        "duplicate calls or deliveries",
    )
    check(len(requests) == 1 and requests[0]["idempotency"], "unexpected LLM calls")
    check(
        equal_probabilities(json.loads(requests[0]["prompt"]), [0.2, 0.8]),
        "LLM did not receive model posterior",
    )
    # Distinct runs exercise operator cancellation and a real elapsed human deadline.
    review_only = {
        "schema": "gnn-workflow/v1",
        "adapters": {"reviewer": {"kind": "human"}},
        "topology": {
            "schema": "gnn-topology/v1",
            "participants": [
                {
                    "id": "seed",
                    "ports": {"question": {"direction": "out", "schema": "string"}},
                },
                {
                    "id": "reviewer",
                    "ports": {"text": {"direction": "in", "schema": "string"}},
                },
            ],
            "routes": [{"from": "seed.question", "to": "reviewer.text"}],
        },
        "initial": [{"source": "seed.question", "payload": "Review this reading."}],
    }
    session.run("cancel-review", review_only)
    check(
        session.cli("cancel", "cancel-review")["state"] == "cancelled",
        "cancel was lost",
    )
    review_only["adapters"]["reviewer"]["expires_after"] = 1
    session.run("expire-review", review_only)
    until = time.monotonic() + 5
    store = Store(session.db)
    while time.monotonic() < until:
        expired = store.resume("expire-review")
        if expired["state"] == "failed":
            break
        time.sleep(0.05)
    check(expired["calls"][0]["state"] == "expired", "human deadline was lost")
    return {
        "terminal_state": finish["state"],
        "provider_requests": len(requests),
        "calls": len(replay["calls"]),
        "deliveries": len(replay["deliveries"]),
        "cancelled_run": "cancelled",
        "expired_task": "expired",
    }


EXPERIMENTS = {
    "models": scientific,
    "evidence": evidence,
    "collaboration": collaboration,
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "experiment", choices=["all", *EXPERIMENTS], default="all", nargs="?"
    )
    parser.add_argument(
        "--output",
        type=Path,
        help="New directory to retain the workflows, database and report",
    )
    args = parser.parse_args()
    jobs = (
        EXPERIMENTS
        if args.experiment == "all"
        else {args.experiment: EXPERIMENTS[args.experiment]}
    )
    with tempfile.TemporaryDirectory(prefix="gnn-acceptance-") as tmp:
        directory = Path(tmp) if args.output is None else args.output
        if args.output is not None:
            directory.mkdir(parents=True, exist_ok=False)
        session = Session(directory.resolve())
        for tool in [session.coordinator, session.router]:
            if shutil.which(tool) is None:
                parser.error(f"install {tool} in the qualifying environment")
        result = {name: job(session) for name, job in jobs.items()}
        write_file(session.directory / "report.json", result)
        print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
