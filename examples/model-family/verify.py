"""Audit an exported eight-project study using only Python's standard library."""
import argparse
import csv
import hashlib
import json
from pathlib import Path


def audit(root):
    root = root.resolve()

    def fetch(name):
        return json.loads((root / name).read_bytes())

    def rows(name):
        with (root / name).open(newline="", encoding="utf-8") as stream:
            return list(csv.DictReader(stream))

    study = fetch("study.json")
    if study["schema"] != "gnn-family-study/v1":
        raise ValueError("Unknown study schema")
    inputs = study["artifacts"]
    required = {"execution.json", "trace.json", "composition.json", "loss.json",
                "belief-view/beliefs.csv", "trace-view/deliveries.csv", "trace-view/calls.csv"}
    if not required.issubset(inputs):
        raise ValueError("Study is missing a scientific or visual evidence file")
    for name, expected in inputs.items():
        path = (root / name).resolve()
        if not path.is_relative_to(root):
            raise ValueError(f"Artifact outside the study directory: {name}")
        with path.open("rb") as stream:
            if hashlib.file_digest(stream, "sha256").hexdigest() != expected:
                raise ValueError(f"Digest mismatch for {name}")

    execution = fetch("execution.json")
    curve = rows("belief-view/beliefs.csv")
    observed = [(r["State"], float(r["Probability"]), r["Model SHA-256"]) for r in curve]
    expected = [(f"state[{i}]", p, execution["source_sha256"]) for i, p in enumerate(execution["posterior"])]
    if observed != expected or execution["posterior"] != study["native_posterior"]:
        raise ValueError("Rendered belief table differs from the native receipt")
    trace = fetch("trace.json")
    deliveries = rows("trace-view/deliveries.csv")
    if {r["Delivery"] for r in deliveries} != {row["id"] for row in trace["deliveries"]}:
        raise ValueError("Rendered delivery IDs differ from the trace")
    calls = rows("trace-view/calls.csv")
    if len(calls) != len(trace["calls"]) or len(calls) != study["calls"] or len(deliveries) != study["deliveries"]:
        raise ValueError("Recorded and rendered counts differ")
    composition = fetch("composition.json")
    if composition["direct"] != composition["staged"] or composition["direct"] != study["composed_prediction"]:
        raise ValueError("Composed predictions differ")
    if (execution["source_sha256"] != "sha256:" + study["source_sha256"]
            or composition["models"][-1]["sha256"] != study["source_sha256"]):
        raise ValueError("Scientific experiments used different sources")
    return {"artifacts_checked": len(inputs), "calls": len(calls), "deliveries": len(deliveries),
            "native_probabilities": [r[1] for r in observed],
            "conversion_loss": [item["code"] for item in fetch("loss.json")["items"]]}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    print(json.dumps(audit(parser.parse_args().directory), indent=2))
