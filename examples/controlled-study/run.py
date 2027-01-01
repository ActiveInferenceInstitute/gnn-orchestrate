"""Reproduce a controlled filtering study through the eight GNN projects' public interfaces."""

import argparse
import hashlib
import json
import math
import os
import shutil
import subprocess
import sys
from fractions import Fraction
from pathlib import Path


def encode(path, value):
    path.write_text(
        json.dumps(value, indent=2, ensure_ascii=False, allow_nan=False) + "\n"
    )


def sha(path):
    return "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()


def invoke(*argv, env=None):
    result = subprocess.run(
        argv, capture_output=True, timeout=600, env=env, check=False
    )
    if result.returncode:
        raise ValueError(
            f"{Path(argv[0]).name} failed: {result.stderr.decode(errors='replace')[-1500:]}"
        )
    return json.loads(result.stdout)


def require(condition, message):
    if not condition:
        raise ValueError(message)


def equal_posterior(actual, reference):
    expected = [float(Fraction(x)) for x in reference]
    require(
        len(actual) == len(expected)
        and all(
            math.isclose(p, q, abs_tol=1e-8, rel_tol=0)
            for p, q in zip(actual, expected, strict=True)
        ),
        "posterior differs from the rational reference",
    )


def make_workflow(source, record, ref):
    states = ["state[0]", "state[1]"]
    observations = ["reading[0]", "reading[1]", "reading[2]"]
    actions = ["control[0]", "control[1]"]

    def port(direction, labels, variable=None, belief=False):
        value = {
            "direction": direction,
            "schema": "array" if belief else "integer",
            "labels": labels,
            "clock": "step",
        }
        if variable:
            value["variable"] = variable
        if belief:
            value.update(shape=[len(labels)], axes=["state"])
        return value

    inputs = {
        "first": port("out", observations),
        "second": port("out", observations),
        "control0": port("out", actions),
        "control1": port("out", actions),
    }
    nodes = [{"id": "experiment", "ports": inputs}]
    routes = [{"from": "experiment.first", "to": "observe.observation"}]
    adapters = {}
    for name in ("observe", "control0", "control1"):
        ports = {
            "observation": port("in", observations, "o"),
            "belief": port("out", states, "s", belief=True),
        }
        if name != "observe":
            ports.update(
                prior=port("in", states, "D", belief=True),
                action=port("in", actions, "u"),
            )
            routes.extend(
                [
                    {"from": "observe.belief", "to": name + ".prior", "delay": 1},
                    {"from": "experiment.second", "to": name + ".observation"},
                    {"from": "experiment." + name, "to": name + ".action"},
                ]
            )
        nodes.append(
            {
                "id": name,
                "model": {
                    "source": source.name,
                    "record": record.name,
                    "sha256": ref["source_sha256"],
                },
                "ports": ports,
            }
        )
        adapters[name] = {
            "kind": "gnn",
            "model": record.name,
            "source_sha256": ref["source_sha256"],
        }
    return {
        "schema": "gnn-workflow/v1",
        "topology": {
            "schema": "gnn-topology/v1",
            "participants": nodes,
            "routes": routes,
            "max_ticks": 1,
        },
        "adapters": adapters,
        "max_ticks": 1,
        "initial": [
            {"source": "experiment.first", "payload": 0, "tick": 0},
            {"source": "experiment.second", "payload": 2, "tick": 1},
            {"source": "experiment.control0", "payload": 0, "tick": 1},
            {"source": "experiment.control1", "payload": 1, "tick": 1},
        ],
    }


def study(args):
    folder = args.output.resolve()
    folder.mkdir(parents=True, exist_ok=False)
    for tool in (
        "gnn-models",
        "categorical-gnn",
        "gnn-connector",
        "gnn-execute",
        "gnn-router",
        "gnn-orchestrate",
        "gnn-viz",
    ):
        require(shutil.which(tool), f"missing installed command: {tool}")
    source, record, reference = [
        folder / name
        for name in (
            "controlled_observation.gnn.md",
            "model-record.json",
            "reference.json",
        )
    ]
    for mode, path in (
        ("source", source),
        ("record", record),
        ("reference", reference),
    ):
        path.write_bytes(subprocess.check_output(["gnn-models", "controlled", mode]))
    ref, bundled = json.loads(reference.read_bytes()), json.loads(record.read_bytes())
    require(
        sha(source) == ref["source_sha256"] and sha(record) == ref["record_sha256"],
        "catalog assets differ from the curated reference",
    )
    fresh = invoke(args.core_python, "-m", "gnn.model_record", source)
    live_record = folder / "live-core-record.json"
    encode(live_record, fresh)
    if args.expected_core_commit:
        require(
            fresh["gnn"]["commit"] == args.expected_core_commit,
            "live core revision differs from the requested release",
        )
    if args.expected_core_version:
        require(
            fresh["gnn"]["version"] == args.expected_core_version,
            "live core version differs from the requested release",
        )
    require(
        fresh["source"]["sha256"] == sha(source)
        and fresh["compliant"]
        and fresh["extraction_errors"] == [],
        "core reader rejected the model",
    )
    for key in ("A_matrix", "B_matrix", "D_vector", "num_actions"):
        require(
            fresh["extraction"][key] == bundled["extraction"][key],
            f"reader mismatch: {key}",
        )
    categorical = invoke("categorical-gnn", "analyze", source, "--json")
    require(
        len(categorical) == 1
        and categorical[0]["sha256"].removeprefix("sha256:")
        == sha(source).removeprefix("sha256:"),
        "categorical report source mismatch",
    )
    encode(folder / "categorical.json", categorical)
    bridge_env = dict(os.environ, GNN_CONNECTOR_GNN_PYTHON=str(args.core_python))
    converted = invoke(
        "gnn-connector",
        "export",
        "mermaid.stateDiagram",
        source,
        "--out",
        folder / "diagram",
        "--loss",
        folder / "loss.json",
        env=bridge_env,
    )
    require(
        converted["outcome"] in {"ok", "ok_with_warnings"} and converted["artifacts"],
        "connector produced no diagram",
    )
    reader_tools = [
        tool for tool in converted.get("tools", []) if tool["name"] == "gnn"
    ]
    require(
        len(reader_tools) == 1
        and reader_tools[0]["version"] == fresh["gnn"]["version"]
        and reader_tools[0].get("commit") == fresh["gnn"].get("commit"),
        "connector used a different GNN reader",
    )
    for artifact in converted["artifacts"]:
        path = folder / "diagram" / artifact["name"]
        require(sha(path) == artifact["hash"], "diagram artifact checksum differs")
    encode(folder / "conversion.json", converted)

    workflow = make_workflow(source, live_record, ref)
    encode(folder / "workflow.json", workflow)
    coordinator = ("gnn-orchestrate", "--db", folder / "study.sqlite")
    run = invoke(*coordinator, "run", folder / "workflow.json")
    require(run["state"] == "completed", f"workflow ended in {run['state']}")
    run_id = run["id"]
    ports = ("observe.belief", "control0.belief", "control1.belief")
    selection = [flag for port in ports for flag in ("--port", port)]
    series = invoke(
        *coordinator, "export-beliefs", run_id, *selection, "--include-inputs"
    )
    samples = {(row["source"], row["tick"]): row for row in series["samples"]}
    require(
        set(samples) == {(ports[0], 0), (ports[1], 1), (ports[2], 1)},
        "incomplete belief trace",
    )
    encode(folder / "beliefs.json", series)
    trace = invoke(*coordinator, "trace", run_id)
    require(
        trace["workflow_sha256"].removeprefix("sha256:")
        == series["provenance"]["workflow_sha256"].removeprefix("sha256:"),
        "trace workflow mismatch",
    )
    encode(folder / "trace.json", trace)
    for kind, file in (("beliefs", "beliefs.json"), ("trace", "trace.json")):
        invoke("gnn-viz", kind, folder / file, "--out", folder / (kind + "-view"))

    require(
        sorted((case["observations"], case["actions"]) for case in ref["cases"])
        == [([0, 2], [0]), ([0, 2], [1])],
        "unexpected experiment design",
    )
    findings = []
    for case in ref["cases"]:
        (action,) = case["actions"]
        expected = case["posteriors"]
        first = samples[("observe.belief", 0)]
        second = samples[(f"control{action}.belief", 1)]
        require(
            first["observation"] == 0
            and second["observation"] == 2
            and second["action"] == action,
            "recorded input context differs",
        )
        equal_posterior(first["probabilities"], expected[0])
        equal_posterior(second["probabilities"], expected[1])
        for backend, runtime in (("pymdp", args.pymdp_python), ("rxinfer", args.julia)):
            dest = folder / f"{backend}-action-{action}.json"
            options = [
                record,
                "--source",
                source,
                "--catalog",
                reference,
                "--backend",
                backend,
                "--observations",
                "0",
                "2",
                "--actions",
                str(action),
                "--receipt",
                dest,
            ]
            if backend == "rxinfer" and args.julia_project:
                options.extend(["--julia-project", args.julia_project])
            subprocess.run(
                ["gnn-execute", "run", *options, "--runtime", runtime],
                check=True,
                stdout=subprocess.DEVNULL,
                timeout=600,
            )
            subprocess.run(
                ["gnn-execute", "verify", *options],
                check=True,
                stdout=subprocess.DEVNULL,
                timeout=120,
            )
            receipt = json.loads(dest.read_bytes())
            require(
                receipt["schema"] == "gnn-execution-receipt/v2"
                and receipt["status"] == "passed"
                and receipt["source_sha256"] == sha(source)
                and receipt["record_sha256"] == sha(record),
                "native receipt differs from the selected model",
            )
            require(
                len(receipt["posteriors"]) == 2, "native trajectory length mismatch"
            )
            for actual, target in zip(receipt["posteriors"], expected, strict=True):
                equal_posterior(actual, target)
            findings.append(
                {
                    "backend": backend,
                    "action": action,
                    "receipt": dest.name,
                    "sha256": sha(dest),
                    "max_abs_error": receipt["max_abs_error"],
                }
            )
    require(len(findings) == 4, "expected two actions and two backends")
    encode(
        folder / "result.json",
        {
            "model": ref["model_id"],
            "source_sha256": sha(source),
            "reference_sha256": sha(reference),
            "core": fresh["gnn"],
            "run_id": run_id,
            "workflow_sha256": series["provenance"]["workflow_sha256"],
            "journal_sha256": series["provenance"]["journal_sha256"],
            "native": findings,
        },
    )
    print(folder / "result.json")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output", required=True, type=Path, help="new evidence directory"
    )
    parser.add_argument(
        "--core-python",
        required=True,
        type=Path,
        help="absolute installed GNN reader interpreter",
    )
    parser.add_argument(
        "--expected-core-commit",
        help="require the installed reader to report this Git commit",
    )
    parser.add_argument(
        "--expected-core-version",
        help="require the installed reader to report this package version",
    )
    parser.add_argument("--pymdp-python", required=True, type=Path)
    parser.add_argument("--julia", required=True, type=Path)
    parser.add_argument(
        "--julia-project", type=Path, help="verified RxInfer project and manifest"
    )
    try:
        study(parser.parse_args())
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        sys.exit(str(error))
