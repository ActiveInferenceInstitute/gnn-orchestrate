"""Round-2 regressions for max_ticks admission and regeneration pins."""

import importlib.util
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from gnn_orchestrate.jsonio import digest
from gnn_orchestrate.workflow import snapshot

EXAMPLES = Path(__file__).resolve().parents[1] / "examples" / "acceptance"
HISTORICAL = "574a43ed25670d52e1e6c0a8418ab25cb2f47041"
CURRENT = "fe5f9cc0d717e71e3855e0029843da4cc98ef3d4"
MISSING = object()


def fake_router(command, topology, assets, messages=None, options=()):
    runtime = {
        "package": "gnn-router",
        "version": "fixture",
        "reducers": {},
        "transforms": {},
    }
    topo_hash = "sha256:" + digest(
        {"topology": topology, "model_sources": {}, "model_records": {}}
    )
    if command == "validate-envelopes":
        return {
            "valid": True,
            "count": len(messages),
            "topology_digest": topo_hash,
            "runtime": runtime,
        }
    assert command == "validate"
    ranks = {p["id"]: 0 for p in topology["participants"]}
    for _ in ranks:
        for edge in topology["routes"]:
            if not edge.get("delay"):
                src, dst = (edge[key].split(".")[0] for key in ("from", "to"))
                ranks[dst] = max(ranks[dst], ranks[src] + 1)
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


def load_regenerate():
    path = EXAMPLES / "regenerate.py"
    spec = importlib.util.spec_from_file_location("acceptance_regenerate_round2", path)
    module = importlib.util.module_from_spec(spec)
    directory = str(EXAMPLES)
    inserted = directory not in sys.path
    if inserted:
        sys.path.insert(0, directory)
    try:
        spec.loader.exec_module(module)
    finally:
        if inserted:
            sys.path.remove(directory)
    return module


def regeneration_record(commit, extraction=1, version="6.0.0"):
    return {
        "gnn": {"version": version, "commit": commit},
        "compliant": True,
        "extraction_errors": [],
        "source": {"sha256": "sha256:" + "0" * 64},
        "model": {"extraction": {"value": extraction}},
    }


class MaxTicksTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        router = patch(
            "gnn_orchestrate.workflow._router", side_effect=fake_router
        )
        router.start()
        self.addCleanup(router.stop)

    def workflow(self, top=MISSING, topo=MISSING, tick=0):
        data = {
            "schema": "gnn-workflow/v1",
            "topology": {
                "schema": "gnn-topology/v1",
                "participants": [
                    {
                        "id": "seed",
                        "ports": {
                            "x": {"direction": "out", "schema": "integer"}
                        },
                    },
                    {
                        "id": "sink",
                        "ports": {"x": {"direction": "in", "schema": "integer"}},
                    },
                ],
                "routes": [{"from": "seed.x", "to": "sink.x"}],
            },
            "adapters": {"sink": {"kind": "exec", "argv": ["true"]}},
            "initial": [{"source": "seed.x", "payload": 1, "tick": tick}],
        }
        if top is not MISSING:
            data["max_ticks"] = top
        if topo is not MISSING:
            data["topology"]["max_ticks"] = topo
        path = self.root / "workflow.json"
        path.write_text(json.dumps(data))
        return path

    def test_topology_bound_restricts_admission_and_is_stored(self):
        with self.assertRaisesRegex(ValueError, "initial tick exceeds max_ticks"):
            snapshot(self.workflow(top=10, topo=2, tick=5))
        accepted = snapshot(self.workflow(top=10, topo=2, tick=2))
        self.assertEqual(accepted["max_ticks"], 2)

    def test_lower_top_level_bound_restricts_admission_and_is_stored(self):
        with self.assertRaisesRegex(ValueError, "initial tick exceeds max_ticks"):
            snapshot(self.workflow(top=2, topo=10, tick=3))
        accepted = snapshot(self.workflow(top=2, topo=10, tick=2))
        self.assertEqual(accepted["max_ticks"], 2)

    def test_default_bound_is_hundred(self):
        with self.assertRaisesRegex(ValueError, "initial tick exceeds max_ticks"):
            snapshot(self.workflow(tick=101))
        accepted = snapshot(self.workflow(tick=100))
        self.assertEqual(accepted["max_ticks"], 100)

    def test_every_present_bound_must_be_valid(self):
        invalid = (-1, 1000001, True, 1.5, "2", None)
        for value in invalid:
            for key in ("top", "topo"):
                kwargs = {"top": 1, "topo": 1, key: value, "tick": 0}
                with self.subTest(key=key, value=value):
                    with self.assertRaisesRegex(
                        ValueError, "max_ticks must be a nonnegative integer"
                    ):
                        snapshot(self.workflow(**kwargs))


class RegenerateTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.regenerate = load_regenerate()

    def run_main(self, fresh, stored, *extra):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "beacon.gnn.md").write_text("model\n")
            target = root / "beacon.record.json"
            target.write_text(json.dumps(stored))
            result = SimpleNamespace(stdout=json.dumps(fresh))
            fake_subprocess = SimpleNamespace(
                run=lambda *a, **k: result, PIPE=subprocess.PIPE
            )
            with (
                patch.object(self.regenerate, "MODELS", root),
                patch.object(
                    self.regenerate, "READINGS", {"beacon": ["clear", "detected"]}
                ),
                patch.object(self.regenerate, "subprocess", fake_subprocess),
            ):
                self.regenerate.main(["/usr/bin/python", *extra])
            return json.loads(target.read_text())

    def test_accepts_historical_and_current_twin_commits(self):
        stored = regeneration_record(HISTORICAL)
        self.run_main(regeneration_record(HISTORICAL), stored)
        self.run_main(regeneration_record(CURRENT), stored)

    def test_write_preserves_fresh_reader_commit(self):
        stored = regeneration_record(HISTORICAL)
        written = self.run_main(
            regeneration_record(CURRENT), stored, "--write"
        )
        self.assertEqual(written, regeneration_record(CURRENT))

    def test_rejects_wrong_commit_naming_both_allowed(self):
        with self.assertRaises(ValueError) as caught:
            self.run_main(
                regeneration_record("0" * 40), regeneration_record(HISTORICAL)
            )
        message = str(caught.exception)
        self.assertIn(HISTORICAL, message)
        self.assertIn(CURRENT, message)

    def test_rejects_wrong_version_and_compliance(self):
        stored = regeneration_record(HISTORICAL)
        with self.assertRaisesRegex(ValueError, "parser pin or compliance"):
            self.run_main(
                regeneration_record(HISTORICAL, version="5.9.9"), stored
            )
        for field in ("compliant", "extraction_errors"):
            fresh = regeneration_record(CURRENT)
            fresh[field] = False if field == "compliant" else ["bad"]
            with self.subTest(field=field):
                with self.assertRaisesRegex(ValueError, "parser pin or compliance"):
                    self.run_main(fresh, stored)

    def test_rejects_differing_extraction_for_either_twin_commit(self):
        stored = regeneration_record(HISTORICAL, extraction=1)
        for commit in (HISTORICAL, CURRENT):
            with self.subTest(commit=commit):
                with self.assertRaisesRegex(
                    ValueError, "differs from fresh GNN output"
                ):
                    self.run_main(
                        regeneration_record(commit, extraction=2), stored
                    )


if __name__ == "__main__":
    unittest.main()
