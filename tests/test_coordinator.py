"""The coordinator's scheduling and durable-work contract at its process boundary."""

import json
import os
import shutil
import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from copy import deepcopy
from pathlib import Path
from unittest.mock import patch

from gnn_orchestrate import adapters
from gnn_orchestrate.store import Store
from gnn_orchestrate.workflow import digest


def node(ident, incoming=(), outgoing=()):
    return {
        "id": ident,
        "ports": {
            **{p: {"direction": "in", "schema": "number"} for p in incoming},
            **{p: {"direction": "out", "schema": "number"} for p in outgoing},
        },
    }


def edge(src, dst, delay=0):
    return {"from": src, "to": dst, "delay": delay}


def isolated_router(command, topology, assets, messages=None, options=()):
    if command in {"validate", "validate-envelopes"}:
        return {"valid": True}
    _, participant, _, tick = options
    result = []
    for m in messages:
        for e in topology["routes"]:
            if (
                e["from"] == m["source"]
                and e["to"].split(".")[0] == participant
                and m["tick"] + e["delay"] == int(tick)
            ):
                result.append(
                    dict(
                        m,
                        target=e["to"],
                        tick=int(tick),
                        parents=[m["id"]],
                        id=digest([m["id"], e["to"]]),
                        evidence_ids=m.get("evidence_ids", [m["id"]]),
                    )
                )
    return result


class CoordinatorTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.store = Store(self.root / "runs.sqlite")
        self.router = patch(
            "gnn_orchestrate.workflow._router", side_effect=isolated_router
        )
        self.router.start()
        self.addCleanup(self.router.stop)

    def fixture(self, participants, routes, bindings, initial=None, **kw):
        file = self.root / "workflow.json"
        data = {
            "schema": "gnn-workflow/v1",
            "topology": {
                "schema": "gnn-topology/v1",
                "participants": participants,
                "routes": routes,
            },
            "adapters": bindings,
            "initial": initial or [{"source": "seed.x", "payload": 2}],
            **kw,
        }
        file.write_text(json.dumps(data))
        return file

    def human(self, **opts):
        return self.fixture(
            [node("seed", outgoing=["x"]), node("review", ["x"], ["y"])],
            [edge("seed.x", "review.x")],
            {"review": {"kind": "human", **opts}},
        )

    def test_restart_and_duplicate_reply(self):
        path = self.human(assigned_to="alice")
        result = self.store.run(path, "R")
        self.assertEqual(result["state"], "waiting")
        s = Store(self.store.path)
        ident = s.tasks("human", "alice")[0]["id"]
        self.assertEqual(s.tasks("human", "bob"), [])
        with self.assertRaises(ValueError):
            s.claim(ident, "worker", "alice")
        with self.assertRaises(ValueError):
            s.claim(ident, "human", "bob")
        s.claim(ident, "human", "alice")
        completed = s.respond(ident, "human", "alice", {"y": 5})
        self.assertEqual(completed["state"], "completed")
        self.assertEqual(completed, s.respond(ident, "human", "alice", {"y": 5}))
        with self.assertRaises(ValueError):
            s.respond(ident, "human", "alice", {"y": 6})
        self.assertEqual(s.replay("R")["integrity"], "verified")
        self.assertEqual(s.run(path, "R"), completed)
        self.assertEqual(len(s.replay("R")["recorded_outputs"]), 1)

    def test_delayed_and_uneven_join(self):
        file = self.fixture(
            [
                node("seed", outgoing=["x"]),
                node("A", ["x"], ["y"]),
                node("B", ["x", "y"], ["z"]),
            ],
            [edge("seed.x", "A.x"), edge("seed.x", "B.x", 1), edge("A.y", "B.y", 1)],
            {
                "A": {"kind": "exec", "argv": ["fixture-worker"]},
                "B": {"kind": "exec", "argv": ["fixture-worker"]},
            },
        )

        def call(spec, inputs, *, call_id):
            if "y" in inputs:
                return {"z": inputs["x"] + inputs["y"]}
            return {"y": inputs["x"] * 3}

        with patch.object(adapters, "invoke", side_effect=call):
            result = self.store.run(file, "join")
        self.assertEqual(result["state"], "completed")
        self.assertEqual(
            [(c["tick"], c["outputs"]) for c in result["calls"]],
            [(0, {"y": 6}), (1, {"z": 8})],
        )
        replay = self.store.replay("join")
        seed_id = replay["emissions"][0]["id"]
        self.assertEqual(replay["emissions"][-1]["evidence_ids"], [seed_id])

    def test_cross_record_substitution_rejected(self):
        file = self.human()
        data = json.loads(file.read_text())
        model = {
            "schema": "gnn-model-record/v1",
            "source": {"sha256": "sha256:" + "a" * 64},
        }
        (self.root / "record.json").write_text(json.dumps(model))
        data["topology"]["participants"][1]["model"] = {"record": "record.json"}
        other = deepcopy(model)
        other["extraction"] = {"state": 123}
        data["adapters"]["review"] = {"kind": "gnn", "model": other}
        file.write_text(json.dumps(data))
        with self.assertRaisesRegex(ValueError, "differs"):
            self.store.run(file)

    def test_cancellation_and_expiry(self):
        first = self.store.run(self.human(), "cancel")
        call = first["calls"][0]["id"]
        self.store.cancel("cancel")
        with self.assertRaises(ValueError):
            self.store.claim(call, "human", "alice")
        self.assertEqual(self.store.replay("cancel")["state"], "cancelled")
        self.store.run(self.human(expires_after=5), "expire")
        with patch("gnn_orchestrate.store.time.time", return_value=99999999999):
            self.assertEqual(self.store.resume("expire")["state"], "failed")
        self.assertEqual(self.store.replay("expire")["calls"][0]["state"], "expired")

    def test_uncertain_external_call_and_explicit_reconciliation(self):
        file = self.fixture(
            [node("seed", outgoing=["x"]), node("service", ["x"], ["y"])],
            [edge("seed.x", "service.x")],
            {"service": {"kind": "http", "url": "http://127.0.0.1:9000/worker"}},
        )
        with patch.object(
            adapters, "invoke", side_effect=adapters.AmbiguousCall("connection lost")
        ) as call:
            first = self.store.run(file, "ext")
            self.assertEqual(first["state"], "uncertain")
            self.store.resume("ext")
            self.store.replay("ext")
            self.assertEqual(call.call_count, 1)
        ident = first["calls"][0]["id"]
        self.assertEqual(
            self.store.reconcile(ident, outputs={"y": 8})["state"], "completed"
        )

    def test_retry_only_declared_idempotent_call(self):
        file = self.fixture(
            [node("seed", outgoing=["x"]), node("service", ["x"], ["y"])],
            [edge("seed.x", "service.x")],
            {
                "service": {
                    "kind": "http",
                    "url": "http://127.0.0.1:9000/worker",
                    "idempotent": True,
                }
            },
        )
        with patch.object(
            adapters,
            "invoke",
            side_effect=[adapters.AmbiguousCall("unknown"), {"y": 4}],
        ) as call:
            result = self.store.run(file, "retry")
        self.assertEqual(result["state"], "completed")
        self.assertEqual(call.call_args_list[0].kwargs, call.call_args_list[1].kwargs)

    def test_wrong_output_is_atomic(self):
        result = self.store.run(self.human(), "R")
        call = result["calls"][0]["id"]
        self.store.claim(call, "human", "editor")
        with self.assertRaisesRegex(ValueError, "unknown output"):
            self.store.respond(call, "human", "editor", {"y": 6, "unknown": 9})
        self.assertEqual(len(self.store.replay("R")["emissions"]), 1)
        self.store.respond(call, "human", "editor", {"y": 1})

    def test_two_concurrent_claims_one_wins(self):
        ident = self.store.run(self.human(), "claims")["calls"][0]["id"]

        def attempt(actor):
            try:
                self.store.claim(ident, "human", actor)
                return True
            except ValueError:
                return False

        with ThreadPoolExecutor(2) as pool:
            self.assertEqual(sum(pool.map(attempt, ["first", "second"])), 1)

    def test_journal_detects_artifact_and_event_tampering(self):
        self.store.run(self.human(), "evidence")
        with closing(sqlite3.connect(self.store.path)) as db, db:
            db.execute("UPDATE deliveries SET data=json_set(data,'$.payload',42)")
        with self.assertRaisesRegex(ValueError, "disagrees"):
            self.store.replay("evidence")
        with closing(sqlite3.connect(self.store.path)) as db, db:
            db.execute("UPDATE events SET kind='run.changed' WHERE seq=1")
        with self.assertRaisesRegex(ValueError, "checksum"):
            self.store.replay("evidence")

    def test_duplicate_run_id_rejects_changed_workflow(self):
        self.store.run(self.human(), "same")
        with self.assertRaisesRegex(ValueError, "different workflow"):
            self.store.run(self.human(assigned_to="bob"), "same")

    def test_worker_deadline_after_claim_requires_reconciliation(self):
        file = self.fixture(
            [node("seed", outgoing=["x"]), node("service", ["x"], ["y"])],
            [edge("seed.x", "service.x")],
            {"service": {"kind": "worker", "expires_after": 5}},
        )
        first = self.store.run(file, "remote")
        task = first["calls"][0]["id"]
        self.store.claim(task, "worker", "remote-handler")
        with patch("gnn_orchestrate.store.time.time", return_value=99999999999):
            self.assertEqual(self.store.resume("remote")["state"], "uncertain")
        self.assertEqual(
            self.store.reconcile(task, outputs={"y": 1})["state"], "completed"
        )

    def test_terminal_port_shape_against_actual_router(self):
        if not shutil.which(os.environ.get("GNN_ROUTER_BIN", "gnn-router")):
            self.skipTest("install gnn-router for terminal port validation")
        self.router.stop()
        path = self.human()
        wf = json.loads(path.read_text())
        wf["topology"]["participants"][1]["ports"]["y"].update(
            schema="array", shape=[2]
        )
        path.write_text(json.dumps(wf))
        ident = self.store.run(path, "shape")["calls"][0]["id"]
        self.store.claim(ident, "human", "reviewer")
        with self.assertRaises(ValueError):
            self.store.respond(ident, "human", "reviewer", {"y": [1]})
        self.assertEqual(
            self.store.respond(ident, "human", "reviewer", {"y": [1, 2]})["state"],
            "completed",
        )

    def test_validate_rejects_misspelled_kind(self):
        path = self.human()
        wf = json.loads(path.read_text())
        wf["adapters"]["review"]["kind"] = "humn"
        path.write_text(json.dumps(wf))
        with self.assertRaisesRegex(ValueError, "unrecognized adapter"):
            self.store.run(path, "typo")

    def test_shared_evidence_diamond_rejected_by_actual_router(self):
        executable = os.environ.get("GNN_ROUTER_BIN", "gnn-router")
        if not shutil.which(executable):
            self.skipTest(
                "install gnn-router to exercise the actual scientific reducer"
            )
        self.router.stop()
        participants = [
            node("seed", outgoing=["x"]),
            node("A", ["x"], ["y"]),
            node("B", ["x"], ["y"]),
            node("join", ["belief"]),
        ]
        for participant in participants:
            for port in participant["ports"].values():
                port.update(schema="array", labels=["off", "on"])
        participants[-1]["ports"]["belief"]["reducer"] = {"kind": "mixture"}
        file = self.fixture(
            participants,
            [
                edge("seed.x", "A.x"),
                edge("seed.x", "B.x"),
                edge("A.y", "join.belief"),
                edge("B.y", "join.belief"),
            ],
            {
                "A": {"kind": "exec", "argv": ["fixture-worker"]},
                "B": {"kind": "exec", "argv": ["fixture-worker"]},
                "join": {"kind": "human"},
            },
            initial=[{"id": "one-reading", "source": "seed.x", "payload": [0.5, 0.5]}],
        )
        with patch.object(adapters, "invoke", return_value={"y": [0.5, 0.5]}):
            result = self.store.run(file, "diamond")
        self.assertEqual(result["state"], "failed")
        evidence = self.store.replay("diamond")
        self.assertIn("duplicate evidence", str(evidence["events"]))
