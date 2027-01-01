"""The coordinator's scheduling and durable-work contract at its process boundary."""

import hashlib
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from copy import deepcopy
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from threading import Barrier, Event, Thread
from unittest.mock import patch

from gnn_orchestrate import adapters
from gnn_orchestrate.jsonio import loads
from gnn_orchestrate.store import Store
from gnn_orchestrate.trace import project
from gnn_orchestrate.workflow import digest, route_frontiers, snapshot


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
    runtime = {
        "package": "gnn-router",
        "version": "fixture",
        "reducers": {},
        "transforms": {},
    }
    topo_hash = "sha256:" + digest(
        {"topology": topology, "model_sources": {}, "model_records": {}}
    )
    if command == "validate":
        ranks = {p["id"]: 0 for p in topology["participants"]}
        for _ in ranks:
            for link in topology["routes"]:
                if not link.get("delay"):
                    a, b = link["from"].split(".")[0], link["to"].split(".")[0]
                    ranks[b] = max(ranks[b], ranks[a] + 1)
        return {
            "valid": True,
            "models": {},
            "model_records": {},
            "runtime": runtime,
            "topology_digest": topo_hash,
            "schedule": {
                "schema": "gnn-route-schedule/v1",
                "ranks": ranks,
                "topology_digest": topo_hash,
            },
        }
    if command == "validate-envelopes":
        return {
            "valid": True,
            "count": len(messages),
            "topology_digest": topo_hash,
            "runtime": runtime,
        }
    assert command == "route-batch"
    rows = []
    for item in messages["frontiers"]:
        node, tick = item["participant"], item["tick"]
        result = []
        for m in item["messages"]:
            for i, edge in enumerate(topology["routes"]):
                if (
                    edge["from"] != m["source"]
                    or edge["to"].partition(".")[0] != node
                    or m["tick"] + edge.get("delay", 0) != tick
                ):
                    continue
                d = {
                    "schema": "gnn-delivery/v1",
                    "run_id": m["run_id"],
                    "source": m["source"],
                    "target": edge["to"],
                    "tick": tick,
                    "payload": m["payload"],
                    "parents": [m["id"]],
                    "evidence_ids": m.get("evidence_ids", [m["id"]]),
                    "provenance": {
                        "sources": [m["source"]],
                        "routes": [i],
                        "input_digests": ["sha256:" + digest(m)],
                        "topology_digest": topo_hash,
                        "reducer": "single",
                    },
                }
                d["id"] = "sha256:" + digest(d)
                result.append(d)
        rows.append(
            {
                "participant": node,
                "tick": tick,
                "deliveries": sorted(result, key=lambda d: d["target"]),
            }
        )
    return {
        "schema": "gnn-route-batch-result/v1",
        "runtime": runtime,
        "topology_digest": topo_hash,
        "frontiers": rows,
    }


class WorkflowTestCase(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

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


class CoordinatorTests(WorkflowTestCase):
    def setUp(self):
        super().setUp()
        self.store = Store(self.root / "runs.sqlite")
        self.router = patch(
            "gnn_orchestrate.workflow._router", side_effect=isolated_router
        )
        self.router.start()
        self.addCleanup(self.router.stop)

    def human(self, **opts):
        return self.fixture(
            [node("seed", outgoing=["x"]), node("review", ["x"], ["y"])],
            [edge("seed.x", "review.x")],
            {"review": {"kind": "human", **opts}},
        )

    def test_digest_requires_string_keys_at_every_depth(self):
        valid = {"z": ({"1": 3},), "a": True}
        expected = hashlib.sha256(b'{"a":true,"z":[{"1":3}]}').hexdigest()
        self.assertEqual(digest(valid), expected)
        for name in [None, True, 1, 0.5]:
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, "string"):
                digest({"z": ({name: 3},)})

    def test_response_keys_survive_the_journal_unchanged(self):
        review = node("review", ["x"], ["y"])
        review["ports"]["y"]["schema"] = "object"
        path = self.fixture(
            [node("seed", outgoing=["x"]), review],
            [edge("seed.x", "review.x")],
            {"review": {"kind": "human"}},
        )
        self.store.run(path, "keys")
        ident = self.store.tasks("human", "alice")[0]["id"]
        self.store.claim(ident, "human", "alice")
        wrong = {"y": {"nested": [{1: 3}]}}
        right = {"y": {"nested": [{"1": 3}]}}
        with self.assertRaisesRegex(ValueError, "string"):
            self.store.respond(ident, "human", "alice", wrong)
        self.assertEqual(self.store.replay("keys")["recorded_outputs"], {})
        completed = self.store.respond(ident, "human", "alice", right)
        fresh = Store(self.store.path)
        self.assertEqual(fresh.respond(ident, "human", "alice", right), completed)
        with self.assertRaisesRegex(ValueError, "string"):
            fresh.respond(ident, "human", "alice", wrong)
        self.assertEqual(fresh.replay("keys")["integrity"], "verified")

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

    def test_respond_without_resume_commits_but_does_not_advance(self):
        path = self.human(assigned_to="alice")
        self.store.run(path, "deferred")
        ident = self.store.tasks("human", "alice")[0]["id"]
        self.store.claim(ident, "human", "alice")
        result = self.store.respond(
            ident, "human", "alice", {"y": 5}, resume=False
        )
        self.assertEqual(result["state"], "waiting")
        fresh = Store(self.store.path)
        self.assertEqual(fresh.status("deferred")["state"], "waiting")
        self.assertEqual(len(fresh.replay("deferred")["recorded_outputs"]), 1)
        completed = fresh.resume("deferred")
        self.assertEqual(completed["state"], "completed")
        self.assertEqual(fresh.replay("deferred")["integrity"], "verified")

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

    def test_strict_json_and_timeouts(self):
        for doc in (
            '{"id":1,"id":2}',
            '[{"payload":1,"payload":2}]',
            "1e5000",
            "-Infinity",
            "NaN",
        ):
            with self.assertRaises(ValueError):
                loads(doc)
        path = self.human(timeout=300, lease_seconds=3600)
        snapshot(path)
        with self.assertRaisesRegex(ValueError, "300"):
            snapshot(self.human(timeout=301))
        wf = loads(path.read_text())
        wf["adapters"]["review"] = {"kind": "gnn", "model": "bad.json"}
        (self.root / "bad.json").write_text('{"source":1,"source":2}')
        path.write_text(json.dumps(wf))
        with self.assertRaisesRegex(ValueError, "duplicate"):
            snapshot(path)

    def test_legacy_waiting_run_migrates_with_unchanged_receipts(self):
        dbfile = self.root / "legacy.sqlite"
        with closing(sqlite3.connect(dbfile)) as db:
            db.executescript(
                (Path(__file__).parent / "fixtures/e2b3e77-waiting.sql").read_text()
            )
            workflow_text = db.execute(
                "SELECT workflow FROM runs WHERE id='legacy-run'"
            ).fetchone()[0]
        path = self.root / "legacy-workflow.json"
        path.write_text(workflow_text)
        store = Store(dbfile)
        self.assertEqual(store.run(path, "legacy-run")["state"], "waiting")
        replay = store.replay("legacy-run")
        self.assertEqual(
            replay["journal_sha256"],
            "ce3321078176ff2c016fce60a4ec77a101895064ce6375c6e66fa463f78b3f89",
        )
        call = replay["calls"][0]["id"]
        self.assertEqual(
            call, "c948a57cbd039628b712a9075f4be207020c7c00fac27fbf59b5d4650e741e7c"
        )
        store.claim(call, "human", "reviewer")
        store.respond(call, "human", "reviewer", {"answer": True})
        self.assertEqual(store.replay("legacy-run")["state"], "completed")

    def test_cancel_preempts_routing_and_stale_frontier_is_discarded(self):
        reached, release = Event(), Event()

        def delayed(*args):
            reached.set()
            if not release.wait(10):
                raise ValueError("test timeout")
            return route_frontiers(*args)

        with (
            patch("gnn_orchestrate.store.route_frontiers", side_effect=delayed),
            ThreadPoolExecutor(2) as pool,
        ):
            first = pool.submit(self.store.run, self.human(), "busy")
            self.assertTrue(reached.wait(5))
            try:
                self.assertEqual(
                    pool.submit(self.store.cancel, "busy").result(2)["state"],
                    "cancelled",
                )
            finally:
                release.set()
            self.assertEqual(first.result(3)["calls"], [])
        self.assertEqual(self.store.replay("busy")["deliveries"], [])

    def test_competing_frontiers_commit_once(self):
        with patch.object(self.store, "resume"):
            self.store.run(self.human(), "race")
        barrier = Barrier(2)

        def delayed(*args):
            barrier.wait(5)
            return route_frontiers(*args)

        with (
            patch("gnn_orchestrate.store.route_frontiers", side_effect=delayed),
            ThreadPoolExecutor(2) as pool,
        ):
            list(pool.map(self.store.resume, ["race", "race"]))
        replay = self.store.replay("race")
        self.assertEqual(len(replay["calls"]), 1)
        self.assertEqual(len(replay["deliveries"]), 1)
        self.assertEqual(sum(e["kind"] == "call.created" for e in replay["events"]), 1)

    def test_trace_omits_private_payloads_evidence_and_actors(self):
        file = self.human(assigned_to="private reviewer")
        wf = loads(file.read_text())
        wf["initial"][0]["evidence_ids"] = ["private seed"]
        file.write_text(json.dumps(wf))
        ident = self.store.run(file, "trace")["calls"][0]["id"]
        self.store.claim(ident, "human", "private reviewer")
        self.store.respond(ident, "human", "private reviewer", {"y": 9})
        trace = project(self.store.replay("trace"))
        self.assertEqual(trace["schema"], "gnn-run-trace/v1")
        self.assertEqual(trace["calls"][0]["id"], ident)
        for key in (
            "private reviewer",
            "private seed",
            "payload",
            "outputs",
            "inputs",
            "assigned_to",
        ):
            self.assertNotIn(key, json.dumps(trace))

    def test_cancellation_during_validated_response_discards_late_reply(self):
        ident = self.store.run(self.human(), "responding")["calls"][0]["id"]
        self.store.claim(ident, "human", "reviewer")
        ready, release = Event(), Event()

        def slow_validation(*_args):
            ready.set()
            if not release.wait(10):
                raise ValueError("validation test timeout")

        with (
            patch(
                "gnn_orchestrate.store.validate_envelopes", side_effect=slow_validation
            ),
            ThreadPoolExecutor(2) as pool,
        ):
            reply = pool.submit(
                self.store.respond, ident, "human", "reviewer", {"y": 4}
            )
            self.assertTrue(ready.wait(5))
            try:
                self.assertEqual(
                    pool.submit(self.store.cancel, "responding").result(2)["state"],
                    "cancelled",
                )
            finally:
                release.set()
            with self.assertRaises(ValueError):
                reply.result(3)
        self.assertEqual(self.store.replay("responding")["recorded_outputs"], {})

    def test_faulty_router_tick_cannot_commit(self):
        def wrong_time(*args):
            deliveries = route_frontiers(*args)
            next(iter(deliveries.values()))[0]["tick"] += 1
            return deliveries

        with patch("gnn_orchestrate.store.route_frontiers", side_effect=wrong_time):
            result = self.store.run(self.human(), "wrong-time")
        self.assertEqual(result["state"], "failed")
        self.assertFalse(self.store.replay("wrong-time")["deliveries"])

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

    def test_process_receipts_fail_before_any_frontier_commits(self):
        nodes = [node("seed", outgoing=["x"]), node("a", ["x"]), node("b", ["x"])]
        wf = self.fixture(
            nodes,
            [edge("seed.x", "a.x"), edge("seed.x", "b.x")],
            {"a": {"kind": "human"}, "b": {"kind": "human"}},
        )

        def break_receipt(output, mode):
            row = output["frontiers"][-1]
            d = row["deliveries"][0]
            if mode == "digest":
                output["topology_digest"] = "some other topology"
            elif mode == "plugin":
                output["runtime"]["reducers"]["extra"] = {"version": "1"}
            elif mode == "duplicate":
                output["frontiers"].append(row)
            elif mode == "omitted":
                output["frontiers"].pop()
            elif mode == "empty":
                row["deliveries"].clear()
            elif mode == "checksum":
                d["id"] = "sha256:" + "a" * 64
            else:
                if mode == "lineage":
                    d["parents"] = ["other"]
                elif mode == "evidence":
                    d["evidence_ids"] = ["other"]
                elif mode == "payload":
                    d["payload"] = "not a number"
                else:
                    d["provenance"][mode] = [False]
                d["id"] = "sha256:" + digest({k: v for k, v in d.items() if k != "id"})

        for mode in (
            "digest",
            "plugin",
            "duplicate",
            "omitted",
            "empty",
            "checksum",
            "lineage",
            "evidence",
            "routes",
            "input_digests",
            "payload",
        ):

            def corrupt(command, *args, mode=mode):
                response = isolated_router(command, *args)
                if command == "route-batch":
                    break_receipt(response, mode)
                return response

            with (
                self.subTest(mode=mode),
                patch("gnn_orchestrate.workflow._router", side_effect=corrupt),
            ):
                result = self.store.run(wf, mode)
                self.assertEqual(result["state"], "failed")
                self.assertEqual(self.store.replay(mode)["deliveries"], [])

    def test_incompatible_reply_router_does_not_retry_idempotent_call(self):
        for identity in ("version", "reducers"):
            def corrupt(command, *args, _identity=identity):
                receipt = isolated_router(command, *args)
                if command == "validate-envelopes" and args[2][0]["source"] == "service.y":
                    receipt["runtime"][_identity] = (
                        "different" if _identity == "version" else {"extra": {"version": "1"}}
                    )
                return receipt

            with (
                self.subTest(identity=identity),
                recovery_worker() as (base, requests, _),
                patch.dict(os.environ, no_proxy="127.0.0.1"),
                patch("gnn_orchestrate.workflow._router", side_effect=corrupt),
            ):
                service = node("service", ["x"], ["y"])
                service["ports"]["y"]["schema"] = "string"
                file = self.fixture(
                    [node("seed", outgoing=["x"]), service],
                    [edge("seed.x", "service.x")],
                    {
                        "service": {
                            "kind": "http",
                            "url": f"{base}/first",
                            "timeout": 2,
                            "idempotent": True,
                        }
                    },
                )
                result = self.store.run(file, identity)
                call, = result["calls"]
                self.assertEqual((result["state"], call["state"]), ("failed", "failed"))
                self.assertIn("incompatible envelope validation receipt", call["error"])
                restarted = Store(self.store.path)
                self.assertEqual(restarted.resume(identity), result)
                self.assertEqual(restarted.replay(identity)["recorded_outputs"], {})
                self.assertEqual(requests, [("/first", call["id"], call["id"])])

    def test_incorrect_rank_or_validation_rejected_at_admission(self):
        for mode in ("rank", "topology", "count", "runtime"):

            def corrupt(command, *args, mode=mode):
                result = isolated_router(command, *args)
                if command == "validate" and mode == "rank":
                    result["schedule"]["ranks"]["review"] = 0
                elif command == "validate" and mode == "topology":
                    result["schedule"]["topology_digest"] = "wrong"
                elif command == "validate-envelopes" and mode == "count":
                    result["count"] = True
                elif command == "validate-envelopes" and mode == "runtime":
                    result["runtime"]["version"] = "different"
                return result

            with (
                self.subTest(mode=mode),
                patch("gnn_orchestrate.workflow._router", side_effect=corrupt),
                self.assertRaises(ValueError),
            ):
                self.store.run(self.human(), "wrong")
        self.assertEqual(self.store.active(), [])

    def test_each_output_inherits_its_declared_inputs(self):
        wf = self.fixture(
            [
                node("seed", outgoing=["x", "y"]),
                node("a", ["x", "y"], ["left", "right", "joint"]),
            ],
            [edge("seed.x", "a.x"), edge("seed.y", "a.y")],
            {"a": {"kind": "human", "output_lineage": {"left": ["x"], "right": ["y"]}}},
            [
                {"id": "L", "source": "seed.x", "payload": 1},
                {"id": "R", "source": "seed.y", "payload": 2},
            ],
        )
        task = self.store.run(wf, "attribution")["calls"][0]["id"]
        self.store.claim(task, "human", "reader")
        self.store.respond(task, "human", "reader", {"left": 1, "right": 2, "joint": 3})
        actual = {
            m["source"]: m["evidence_ids"]
            for m in self.store.replay("attribution")["emissions"]
            if "parents" in m
        }
        self.assertEqual(
            actual, {"a.left": ["L"], "a.right": ["R"], "a.joint": ["L", "R"]}
        )
        data = loads(wf.read_text())
        for bad in ([], ["unknown"], ["x", "x"]):
            data["adapters"]["a"]["output_lineage"]["left"] = bad
            wf.write_text(json.dumps(data))
            with self.assertRaisesRegex(ValueError, "lineage"):
                snapshot(wf)

    def test_blocked_run_never_prevents_next_run_sweep(self):
        from gnn_orchestrate.cli import sweep

        first, advanced, release, done = Event(), Event(), Event(), Event()

        class Runs:
            def active(self):
                return ["alpha", "bravo", "charlie"]

            def step(self, run_id):
                if run_id == "alpha":
                    first.set()
                    release.wait(5)
                if run_id == "charlie":
                    advanced.set()

        runs = Runs()
        sweeper = Thread(
            target=sweep, args=(runs, done), kwargs={"interval": 0.005, "workers": 2}
        )
        sweeper.start()
        try:
            self.assertTrue(first.wait(2))
            self.assertTrue(advanced.wait(2))
        finally:
            done.set()
            release.set()
            sweeper.join(2)
        self.assertFalse(sweeper.is_alive())

    def test_disjoint_attributed_beliefs_recombine_with_actual_router(self):
        if not shutil.which(os.environ.get("GNN_ROUTER_BIN", "gnn-router")):
            self.skipTest("install the router to exercise the scientific reducer")
        self.router.stop()
        participants = [
            node("seed", outgoing=["x", "y"]),
            node("pair", ["x", "y"], ["a", "b"]),
            node("join", ["posterior"]),
        ]
        for part in participants:
            for port in part["ports"].values():
                port.update(schema="array", labels=["off", "on"])
        participants[-1]["ports"]["posterior"]["reducer"] = "mixture"
        wf = self.fixture(
            participants,
            [
                edge("seed.x", "pair.x"),
                edge("seed.y", "pair.y"),
                edge("pair.a", "join.posterior"),
                edge("pair.b", "join.posterior"),
            ],
            {
                "pair": {
                    "kind": "exec",
                    "argv": ["fixture-worker"],
                    "output_lineage": {"a": ["x"], "b": ["y"]},
                },
                "join": {"kind": "human"},
            },
            [
                {"id": "first", "source": "seed.x", "payload": [0.2, 0.8]},
                {"id": "second", "source": "seed.y", "payload": [0.4, 0.6]},
            ],
        )
        with patch.object(
            adapters,
            "invoke",
            side_effect=lambda spec, inputs, *, call_id: {
                "a": inputs["x"],
                "b": inputs["y"],
            },
        ):
            result = self.store.run(wf, "independent")
        self.assertEqual(result["state"], "waiting")
        vector = self.store.tasks("human")[0]["inputs"]["posterior"]
        self.assertAlmostEqual(vector[0], 0.3)
        self.assertAlmostEqual(vector[1], 0.7)
        self.assertEqual(result["deliveries"][-1]["evidence_ids"], ["first", "second"])


@contextmanager
def recovery_worker(*, retry_status=200):
    requests, effects, receipts = [], [], {}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            key = self.headers["Idempotency-Key"]
            requests.append((self.path, key, request["call_id"]))
            retry = self.path == "/retry"
            repeated = retry and key in receipts
            if repeated:
                outputs = receipts[key]
            else:
                outputs = {"y": f"fixture-private-receipt{self.path}"}
                effects.append((self.path, request["call_id"], outputs))
                if retry:
                    receipts[key] = outputs

            status = retry_status if repeated else 200
            if status != 200:
                outputs = {"error": "receipt unavailable"}
            elif self.path == "/unconfirmed":
                outputs = {"fixture-private-port": outputs["y"]}
            data = json.dumps(outputs).encode()
            self.send_response(status)
            # Close early after recording the effect, even though the bytes
            # sent make up a valid JSON object.
            lost = retry and not repeated
            self.send_header("Content-Length", str(len(data) + int(lost)))
            self.end_headers()
            self.wfile.write(data)

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, args=(0.05,), daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", requests, effects
        finally:
            server.shutdown()
            thread.join()


class DeliveryRecoveryTests(WorkflowTestCase):
    def setUp(self):
        super().setUp()
        self.router_bin = shutil.which(os.environ.get("GNN_ROUTER_BIN", "gnn-router"))
        if not self.router_bin:
            self.skipTest("install gnn-router for delivery restart coverage")
        self.dbfile = self.root / "runs.sqlite"

    def cli(self, *args, expected=0, offline=False):
        router = str(self.root / "offline-router") if offline else self.router_bin
        with subprocess.Popen(
            [sys.executable, "-m", "gnn_orchestrate.cli", "--db", self.dbfile, *args],
            env={
                **os.environ,
                "GNN_ROUTER_BIN": router,
                "TMPDIR": str(self.root),
                "no_proxy": "127.0.0.1",
            },
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=True,
        ) as process:
            try:
                stdout, stderr = process.communicate(timeout=15)
            except subprocess.TimeoutExpired:
                # The router inherits this test's group and can outlive the CLI.
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                raise
        self.assertEqual(process.returncode, expected, stderr or stdout)
        return loads(stdout)

    def start(self, base):
        downstream = ("retry", "unconfirmed")
        participants = [
            node("seed", outgoing=["x"]),
            *(node(name, ["x"], ["y"]) for name in ("first", *downstream)),
        ]
        for participant in participants:
            for port in participant["ports"].values():
                port["schema"] = "string"
        bindings = {
            name: {"kind": "http", "url": f"{base}/{name}", "timeout": 2}
            for name in ("first", *downstream)
        }
        bindings["retry"].update(idempotent=True, max_attempts=2, expires_after=300)
        workflow = self.fixture(
            participants,
            [edge("seed.x", "first.x"), *(edge("first.y", f"{n}.x") for n in downstream)],
            bindings,
            [
                {
                    "id": "fixture-private-evidence",
                    "source": "seed.x",
                    "payload": "fixture-private-input",
                }
            ],
        )
        first = self.cli("run", workflow, "--id", "recovery", expected=1)
        workflow.unlink()
        calls = {call["participant"]: call for call in first["calls"]}
        self.assertEqual(
            {name: (call["state"], call["attempt"]) for name, call in calls.items()},
            {"first": ("done", 1), "retry": ("ready", 1), "unconfirmed": ("uncertain", 1)},
        )
        return first, calls

    def reconcile_accepted(self, calls, effects):
        ident = calls["unconfirmed"]["id"]
        verified = next(outputs for _, call, outputs in effects if call == ident)
        return self.cli("reconcile", ident, "--outputs", json.dumps(verified))

    def test_restart_retries_only_confirmed_idempotent_effect(self):
        with recovery_worker() as (base, requests, effects):
            first, calls = self.start(base)
            initial_requests = [
                (f"/{name}", call["id"], call["id"]) for name, call in calls.items()
            ]
            self.assertCountEqual(requests, initial_requests)
            self.assertCountEqual(
                [(d["source"], d["target"]) for d in first["deliveries"]],
                [
                    ("seed.x", "first.x"),
                    ("first.y", "retry.x"),
                    ("first.y", "unconfirmed.x"),
                ],
            )

            pending = self.cli("replay", "recovery", offline=True)
            self.assertEqual(pending["integrity"], "verified")
            self.assertEqual(set(pending["recorded_outputs"]), {calls["first"]["id"]})
            self.assertEqual(self.cli("resume", "recovery", expected=1), first)
            self.assertEqual(self.cli("replay", "recovery", offline=True), pending)
            self.assertCountEqual(requests, initial_requests)

            recovered = self.reconcile_accepted(calls, effects)
            self.assertEqual(recovered["state"], "completed")
            self.assertEqual(recovered["deliveries"], first["deliveries"])
            recovered_calls = {call["participant"]: call for call in recovered["calls"]}
            self.assertEqual(recovered_calls["first"], calls["first"])
            retry_id = calls["retry"]["id"]
            self.assertEqual(recovered_calls["retry"]["attempt"], 2)
            self.assertEqual(self.cli("resume", "recovery"), recovered)

            replay = self.cli("replay", "recovery", offline=True)
            trace = self.cli("trace", "recovery", offline=True)
            self.assertEqual(replay["calls"], recovered["calls"])
            self.assertEqual(replay["deliveries"], first["deliveries"])
            self.assertEqual(replay["workflow_sha256"], pending["workflow_sha256"])
            self.assertEqual(
                replay["recorded_outputs"],
                {ident: outputs for _, ident, outputs in effects},
            )
            self.assertCountEqual(
                [(path, ident, ident) for path, ident, _ in effects], initial_requests
            )
            self.assertCountEqual(
                requests, [*initial_requests, ("/retry", retry_id, retry_id)]
            )

        self.assertEqual(self.cli("replay", "recovery", offline=True), replay)
        self.assertEqual(self.cli("trace", "recovery", offline=True), trace)
        self.assertEqual(trace["journal_sha256"], replay["journal_sha256"])
        self.assertEqual(
            [delivery["id"] for delivery in trace["deliveries"]],
            [delivery["id"] for delivery in first["deliveries"]],
        )
        self.assertEqual(
            [
                event["data"]["attempt"]
                for event in trace["events"]
                if event["kind"] == "call.dispatched"
                and event["data"]["call"] == retry_id
            ],
            [1, 2],
        )
        public = json.dumps(trace)
        for private in ("fixture-private", '"payload"', '"inputs"', '"outputs"', '"error"'):
            self.assertNotIn(private, public)

    def test_expired_retry_does_not_erase_uncertainty(self):
        with recovery_worker() as (base, requests, _):
            _, calls = self.start(base)
            ident = calls["retry"]["id"]
            # Make the stored deadline elapse between coordinator processes.
            with closing(sqlite3.connect(self.dbfile)) as db, db:
                db.execute("UPDATE calls SET expires=0 WHERE id=?", (ident,))
            resumed = self.cli("resume", "recovery", expected=1)
            call = next(c for c in resumed["calls"] if c["id"] == ident)
            self.assertEqual((resumed["state"], call["state"]), ("uncertain", "uncertain"))
            self.assertEqual(requests.count(("/retry", ident, ident)), 1)

    def test_rejected_retry_does_not_confirm_prior_effect(self):
        self.assert_unconfirmed_after_retry(400)

    def test_unconfirmed_retry_stops_at_attempt_limit(self):
        self.assert_unconfirmed_after_retry(503)

    def assert_unconfirmed_after_retry(self, status):
        with recovery_worker(retry_status=status) as (base, requests, effects):
            _, calls = self.start(base)
            resumed = self.reconcile_accepted(calls, effects)
            ident = calls["retry"]["id"]
            call = next(c for c in resumed["calls"] if c["id"] == ident)
            self.assertEqual((resumed["state"], call["state"]), ("uncertain", "uncertain"))
            self.assertEqual(call["attempt"], 2)
            self.assertEqual(self.cli("resume", "recovery", expected=1), resumed)
            self.assertEqual(requests.count(("/retry", ident, ident)), 2)
