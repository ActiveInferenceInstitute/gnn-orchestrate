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
