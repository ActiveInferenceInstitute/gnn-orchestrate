"""Check the feedback calculation against both retained GNN models and the run."""

import json
import re
import unittest
from fractions import Fraction as F
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class FeedbackEvidence(unittest.TestCase):
    def test_condition_once_per_reading(self):
        record = json.loads(
            (ROOT / "docs/manuscript/evidence/acceptance.json").read_text()
        )
        odds = F(1)
        probabilities = record["models"]["ringing_probabilities"]
        for i, name in enumerate(("beacon", "relay")):
            text = (ROOT / f"examples/acceptance/models/{name}.gnn.md").read_text()
            rows = (
                text.split("## InitialParameterization")[1]
                .split("A={")[1]
                .split("}")[0]
            )
            _, _, quiet, ring = map(F, re.findall(r"[0-9]+[.][0-9]+", rows))
            odds *= ring / quiet
            self.assertAlmostEqual(probabilities[i], float(odds / (1 + odds)))
        self.assertEqual(odds, F(8))
        self.assertEqual(probabilities[1], probabilities[2])
        self.assertEqual(odds**2 / (1 + odds**2), F(64, 65))
        self.assertNotAlmostEqual(probabilities[2], 64 / 65)
