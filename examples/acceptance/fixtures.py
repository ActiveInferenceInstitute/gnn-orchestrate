"""Scientific inputs and expected results for the routed beacon experiment."""

import hashlib
import json
import math
from pathlib import Path

MODELS = Path(__file__).resolve().parent / "models"
GNN_COMMIT = "574a43ed25670d52e1e6c0a8418ab25cb2f47041"
STATES = ["quiet", "ringing"]
READINGS = {"beacon": ["clear", "detected"], "relay": ["dark", "lit"]}


def model(instance):
    source = MODELS / f"{instance}.gnn.md"
    record_path = MODELS / f"{instance}.record.json"
    digest = "sha256:" + hashlib.sha256(source.read_bytes()).hexdigest()
    record = json.loads(record_path.read_text())
    if not (
        record["gnn"]["commit"] == GNN_COMMIT
        and record["source"]["sha256"] == digest
        and record["compliant"]
        and not record["extraction_errors"]
    ):
        raise ValueError(f"{instance} does not match its v6.0.0 qualification")
    return {"source": str(source), "record": str(record_path), "sha256": digest}, record


def categorical(direction, labels, variable=None):
    port = {
        "direction": direction,
        "schema": "integer",
        "labels": labels,
        "clock": "step",
    }
    if variable:
        port["variable"] = variable
    return port


def belief(direction, variable):
    return {
        "direction": direction,
        "schema": "array",
        "shape": [2],
        "axes": ["state"],
        "labels": STATES.copy(),
        "clock": "step",
        "variable": variable,
    }


def scientific_model(name):
    binding, record = model(name)
    participant = {
        "id": name,
        "model": binding,
        "ports": {
            "observation": categorical("in", READINGS[name], "o"),
            "prior": belief("in", "D"),
            "belief": belief("out", "s"),
        },
    }
    adapter = {
        "kind": "gnn",
        "model": record,
        "source_sha256": binding["sha256"],
        "observation_port": "observation",
        "prior_port": "prior",
        "output_port": "belief",
    }
    return participant, adapter


def beacon_experiment():
    beacon, microphone = scientific_model("beacon")
    relay, lamp = scientific_model("relay")
    source = {
        "id": "experiment",
        "ports": {
            "microphone": categorical("out", READINGS["beacon"]),
            "lamp": categorical("out", READINGS["relay"]),
        },
    }
    topology = {
        "schema": "gnn-topology/v1",
        "max_ticks": 2,
        "participants": [source, beacon, relay],
        "routes": [
            {"from": "experiment.microphone", "to": "beacon.observation"},
            {"from": "experiment.lamp", "to": "relay.observation", "delay": 1},
            {"from": "beacon.belief", "to": "relay.prior", "delay": 1},
            {"from": "relay.belief", "to": "beacon.prior", "delay": 1},
        ],
    }
    return {
        "schema": "gnn-workflow/v1",
        "topology": topology,
        "adapters": {"beacon": microphone, "relay": lamp},
        "max_ticks": 2,
        "initial": [
            {"source": "experiment.microphone", "payload": 1, "tick": 0},
            {"source": "experiment.lamp", "payload": 1, "tick": 0},
        ],
    }


def equal_probabilities(actual, expected):
    return len(actual) == len(expected) and all(
        math.isclose(left, right, rel_tol=1e-12, abs_tol=1e-12)
        for left, right in zip(actual, expected, strict=True)
    )
