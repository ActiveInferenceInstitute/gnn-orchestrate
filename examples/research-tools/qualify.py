"""Collect a Connector admission and a separate categorical model-chain check in one run."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile


def read_command(argv: list[str], codes: tuple[int, ...] = (0,)) -> dict:
    response = subprocess.run(argv, text=True, capture_output=True, timeout=60)
    if response.returncode not in codes:
        raise ValueError(f"{Path(argv[0]).name} exited with status {response.returncode}")
    result = json.loads(response.stdout)
    if not isinstance(result, dict):
        raise ValueError("expected an object from the research tool")
    return result


def worker(args: argparse.Namespace) -> dict:
    inputs = json.load(sys.stdin)["inputs"]
    if args.mode == "assemble":
        return {"report": {"capability": inputs["capability"], "composition": inputs["composition"]}}
    if args.mode == "composition":
        result = read_command([args.executable, "compose-likelihoods", str(args.chain)])
        return {"evidence": result}
    name = inputs["request"]["connector"]
    catalog = read_command([args.executable, "catalog"])
    row = next((item for item in catalog["connectors"] if item["manifest"]["id"] == name), None)
    if row is None:
        raise ValueError(f"unknown connector {name}")
    admission = read_command([args.executable, "admit", name, "--direction", "import"], (0, 1, 2))
    outcomes = {"ok", "ok_with_warnings", "unsupported", "unavailable", "refused", "failed"}
    if admission.get("outcome") not in outcomes:
        raise ValueError("the tool returned an unrecognized admission result")
    return {"evidence": {"catalog_hash": catalog["catalog_hash"], "manifest_hash": row["manifest_hash"],
                         "connector": name, "admission": admission}}


def port(direction: str) -> dict:
    return {"direction": direction, "schema": "object"}


def participant(name: str, *, inputs=(), outputs=()) -> dict:
    ports = {key: port("in") for key in inputs}
    ports.update({key: port("out") for key in outputs})
    return {"id": name, "ports": ports}


def installed(name: str) -> str:
    found = shutil.which(name)
    if not found:
        raise ValueError(f"missing executable {name}")
    return str(Path(found).absolute())


def qualify(args: argparse.Namespace) -> dict:
    script = str(Path(__file__).resolve())
    topology = {
        "schema": "gnn-topology/v1",
        "participants": [
            participant("study", outputs=["request"]),
            participant("catalog", inputs=["request"], outputs=["evidence"]),
            participant("category", inputs=["request"], outputs=["evidence"]),
            participant("archive", inputs=["capability", "composition"], outputs=["report"]),
        ],
        "routes": [
            {"from": "study.request", "to": "catalog.request"},
            {"from": "study.request", "to": "category.request"},
            {"from": "catalog.evidence", "to": "archive.capability"},
            {"from": "category.evidence", "to": "archive.composition"},
        ],
    }

    def adapter(*arguments: str) -> dict:
        return {"kind": "exec", "argv": [sys.executable, script, *arguments], "timeout": 120,
                "idempotent": True}

    workflow = {
        "schema": "gnn-workflow/v1", "topology": topology,
        "adapters": {
            "catalog": adapter("catalog", installed(args.connector_cli)),
            "category": adapter("composition", installed(args.categorical_cli), str(args.chain.resolve(strict=True))),
            "archive": adapter("assemble"),
        },
        "initial": [{"source": "study.request", "payload": {"connector": args.connector}}],
    }
    exe = installed(args.coordinator)
    with tempfile.TemporaryDirectory() as tmp:
        file = Path(tmp) / "workflow.json"
        file.write_text(json.dumps(workflow), encoding="utf-8")
        status = read_command([exe, "--db", str(args.db), "run", str(file)])
    if status["state"] != "completed":
        raise ValueError(f"run {status['id']} reached {status['state']}")
    replay = read_command([exe, "--db", str(args.db), "replay", status["id"]])
    call = next(c for c in replay["calls"] if c["participant"] == "archive")
    return {"run_id": status["id"], "workflow_sha256": status["workflow_sha256"],
            "calls": len(replay["calls"]), "report": call["outputs"]["report"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    run = modes.add_parser("run")
    run.add_argument("--chain", required=True, type=Path)
    run.add_argument("--db", required=True, type=Path)
    run.add_argument("--connector", default="gambit.efg")
    run.add_argument("--connector-cli", default="gnn-connector")
    run.add_argument("--categorical-cli", default="categorical-gnn")
    run.add_argument("--coordinator", default="gnn-orchestrate")
    modes.add_parser("catalog").add_argument("executable")
    comp = modes.add_parser("composition")
    comp.add_argument("executable")
    comp.add_argument("chain", type=Path)
    modes.add_parser("assemble")
    args = parser.parse_args()
    print(json.dumps(qualify(args) if args.mode == "run" else worker(args), indent=2))


if __name__ == "__main__":
    main()
