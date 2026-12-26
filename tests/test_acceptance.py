"""Cross-wheel acceptance. Install both CLIs to enable the three integration cases."""

import hashlib
import json
import os
import shutil
import subprocess
import sys
import unittest
from contextlib import closing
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

    def test_gnn_pin_docs_explain_historical_record_commit(self):
        root = EXAMPLES.parents[1]
        pin = json.loads((root / ".github" / "gnn-pin.json").read_text())
        self.assertEqual(pin["tag"], "v6.0.0")
        self.assertEqual(pin["commit"], "fe5f9cc0d717e71e3855e0029843da4cc98ef3d4")
        docs = "\n".join(
            (root / path).read_text()
            for path in (".github/GNN.md", "examples/acceptance/README.md")
        )
        for token in (
            pin["commit"],
            "574a43ed25670d52e1e6c0a8418ab25cb2f47041",
            "8002c19e6672d933bc0dd0cedc7ea41077b86c10",
        ):
            self.assertIn(token, docs)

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
            # Change only a disposable projection input after checking the journal.
            from gnn_orchestrate.beliefs import project

            replay, frozen = store._verified_snapshot("export")
            sample = next(m for m in replay["emissions"] if m["source"] == "beacon.belief")
            for row in ([10**400, 0], [1 + 5e-10, 0], [0.5, 0.500000005], [True, 0]):
                sample["payload"] = row
                with self.subTest(row=row), self.assertRaisesRegex(ValueError, "invalid"):
                    project(replay, frozen, ports)
            sample["payload"] = [0.5, 0.5000000005]
            exported = project(replay, frozen, ports)
            self.assertEqual(exported["samples"][0]["probabilities"], sample["payload"])
            self.assertEqual(store.export_beliefs("export", ports), plain)
            for names in (["beacon.belief", "beacon.belief"], ["experiment.lamp"]):
                with self.assertRaises(ValueError):
                    store.export_beliefs("export", names)
            with closing(sqlite3.connect(store.path)) as db, db:
                db.execute("update events set checksum='tampered' where seq=1")
            with self.assertRaisesRegex(ValueError, "checksum"):
                store.export_beliefs("export", ports)

    def test_standalone_models_use_router_profile_at_admission_and_dispatch(self):
        import tempfile
        from unittest.mock import patch

        from gnn_orchestrate.store import Store

        if not shutil.which(os.environ.get("GNN_ROUTER_BIN", "gnn-router")):
            self.skipTest("requires the installed router")
        with patch.object(sys, "path", [str(EXAMPLES), *sys.path]):
            from fixtures import beacon_experiment
        wf = beacon_experiment()
        for participant in wf["topology"]["participants"]:
            participant.pop("model", None)
            for port in participant["ports"].values():
                port.pop("variable", None)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "workflow.json"
            store = Store(Path(tmp) / "run.sqlite")
            path.write_text(json.dumps(wf))
            self.assertEqual(store.run(path, "valid")["state"], "completed")
            wf["adapters"]["beacon"]["model"]["gnn"] = {
                "version": "2026.12.12",
                "commit": None,
            }
            path.write_text(json.dumps(wf))
            with self.assertRaisesRegex(ValueError, "router describe-model"):
                store.run(path, "unsupported")
            with self.assertRaisesRegex(ValueError, "unknown run"):
                store.status("unsupported")

            # An older coordinator may already have admitted this record.
            with (
                patch("gnn_orchestrate.workflow.qualify_standalone_model"),
                patch.object(store, "resume"),
            ):
                store.run(path, "historical")
            with patch("gnn_orchestrate.adapters.invoke") as invoke:
                result = store.resume("historical")
            self.assertEqual(result["state"], "failed")
            invoke.assert_not_called()
            self.assertEqual(store.replay("historical")["recorded_outputs"], {})
