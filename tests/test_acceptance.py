"""Cross-wheel acceptance. Install both CLIs to enable the three integration cases."""

import hashlib
import json
import os
import shutil
import subprocess
import sys
import unittest
from pathlib import Path

EXAMPLES = Path(__file__).resolve().parents[1] / "examples" / "acceptance"


class AcceptanceTests(unittest.TestCase):
    def test_original_models_match_pinned_v6_records(self):
        paths = sorted((EXAMPLES / "models").glob("*.gnn.md"))
        self.assertEqual(
            [path.name for path in paths], ["beacon.gnn.md", "relay.gnn.md"]
        )
        for path in paths:
            record = json.loads(
                path.with_name(path.name.replace(".gnn.md", ".record.json")).read_text()
            )
            with self.subTest(name=path.name):
                self.assertTrue(record["compliant"])
                self.assertEqual(
                    record["gnn"]["commit"], "574a43ed25670d52e1e6c0a8418ab25cb2f47041"
                )
                self.assertEqual(
                    record["source"]["sha256"],
                    "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest(),
                )
                self.assertEqual(record["extraction_errors"], [])

    def scenario(self, name):
        if not all(
            shutil.which(os.environ.get(key, exe))
            for key, exe in (
                ("GNN_ROUTER_BIN", "gnn-router"),
                ("GNN_ORCHESTRATE_BIN", "gnn-orchestrate"),
            )
        ):
            self.skipTest(
                "requires the installed gnn-router and gnn-orchestrate executables"
            )
        run = subprocess.run(
            [sys.executable, str(EXAMPLES / "demonstrate.py"), name],
            check=False,
            capture_output=True,
            text=True,
            timeout=60,
        )
        self.assertEqual(run.returncode, 0, run.stderr)
        return json.loads(run.stdout)[name]

    def test_feedback_and_model_record_replay(self):
        self.assertEqual(self.scenario("models")["terminal_tick"], 2)

    def test_composable_evidence(self):
        self.assertAlmostEqual(self.scenario("evidence")["bayes"][1], 8 / 9)

    def test_durable_human_and_worker_calls(self):
        self.assertEqual(self.scenario("collaboration")["provider_requests"], 1)

    def test_selected_publisher_export_uses_verified_simultaneous_samples(self):
        import sqlite3
        import tempfile
        from unittest.mock import patch

        from gnn_orchestrate.store import Store

        if not shutil.which(os.environ.get("GNN_ROUTER_BIN", "gnn-router")):
            self.skipTest("requires the installed router")
        with patch.object(sys, "path", [str(EXAMPLES), *sys.path]):
            from fixtures import beacon_experiment
        workflow = beacon_experiment()
        # Both real model participants receive an observation at the same tick.
        workflow["topology"]["routes"][1]["delay"] = 0
        del workflow["topology"]["participants"][2]["ports"]["prior"]["shape"]
        workflow["initial"][0]["evidence_ids"] = ["sensitive evidence"]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            path = root / "workflow.json"
            path.write_text(json.dumps(workflow))
            from gnn_orchestrate.workflow import snapshot

            self.assertEqual(
                snapshot(path)["router_contract"]["model_shapes"]["relay.prior"], [2]
            )
            store = Store(root / "run.db")
            self.assertEqual(store.run(path, "export")["state"], "completed")
            ports = ["relay.belief", "beacon.belief"]
            plain = store.export_beliefs("export", ports)
            selected = store.export_beliefs("export", ports, include_inputs=True)
            self.assertEqual(selected["ports"], sorted(ports))
            self.assertEqual(
                [(s["tick"], s["source"]) for s in selected["samples"]][:2],
                [(0, "beacon.belief"), (0, "relay.belief")],
            )
            self.assertEqual(
                [s["observation"] for s in selected["samples"] if "observation" in s],
                [1, 1],
            )
            self.assertTrue(
                all(
                    "observation" not in s and "action" not in s
                    for s in plain["samples"]
                )
            )
            self.assertNotIn("sensitive evidence", json.dumps(selected))
            self.assertNotIn("payload", json.dumps(selected))
            for names in (["beacon.belief", "beacon.belief"], ["experiment.lamp"]):
                with self.assertRaises(ValueError):
                    store.export_beliefs("export", names)
            with sqlite3.connect(store.path) as db:
                db.execute("update events set checksum='tampered' where seq=1")
            with self.assertRaisesRegex(ValueError, "checksum"):
                store.export_beliefs("export", ports)
