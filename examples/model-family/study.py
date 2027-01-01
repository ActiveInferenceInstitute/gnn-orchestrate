"""Run an eight-repository GNN study through the installed command-line interfaces."""
import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
from fractions import Fraction
from pathlib import Path


def write(path, value):
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False, allow_nan=False) + "\n", encoding="utf-8")


def run_json(*argv):
    result = subprocess.run(argv, capture_output=True, timeout=280)
    if result.returncode:
        error = (result.stderr or result.stdout).decode(errors="replace")
        raise ValueError(f"{Path(argv[0]).name} exited {result.returncode}: {error[-1800:]}")
    return json.loads(result.stdout)


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def worker(args):
    folder = args.artifacts
    spec = json.loads((folder / "tools.json").read_bytes())
    request = json.load(sys.stdin)["inputs"]
    if args.role == "collect":
        return {"result": request}
    binding = request["model"]
    source = folder / "two_state_bistable.md"
    record = folder / "model-record.json"
    if (binding["source"] != digest(source) or binding["record"] != digest(record)):
        raise ValueError("Input identity changed after the workflow started")
    if args.role == "convert":
        os.environ["GNN_CONNECTOR_GNN_PYTHON"] = spec["reader_python"]
        report = run_json(spec["gnn-connector"], "export", "mermaid.stateDiagram", str(source),
                          "--out", str(folder / "conversion"), "--loss", str(folder / "loss.json"))
        if report["outcome"] not in ("ok", "ok_with_warnings") or not report["artifacts"]:
            raise ValueError(f"Conversion returned {report['outcome']}")
        write(folder / "conversion.json", report)
        result = {"outcome": report["outcome"], "source_sha256": binding["source"],
                  "report_sha256": digest(folder / "conversion.json")}
    elif args.role == "compose":
        result = run_json(spec["categorical-gnn"], "compose-likelihoods", str(folder / "chain.json"))
        if (result["models"][-1]["sha256"] != binding["source"]
                or result["direct"] != result["staged"] or result["direct"] != ["53/100", "47/100"]):
            raise ValueError("Categorical evidence differs from the source-bound reference")
        write(folder / "composition.json", result)
    else:
        result = run_json(spec["gnn-execute"], "run", str(record), "--source", str(source),
                          "--catalog", str(folder / "catalog.json"), "--backend", "pymdp",
                          "--observation", "0", "--runtime", spec["native_python"])
        if (result["status"] != "passed" or result["source_sha256"] != "sha256:" + binding["source"]
                or len(result["posterior"]) != len(binding["reference"])
                or any(abs(a - float(Fraction(b))) > result["tolerance"]
                       for a, b in zip(result["posterior"], binding["reference"], strict=True))):
            raise ValueError("Native posterior differs from the selected catalog reference")
        write(folder / "execution.json", result)
    return {"evidence": result}


def participant(name, inputs=(), outputs=()):
    ports = {key: {"direction": "in", "schema": "object"} for key in inputs}
    ports.update({key: {"direction": "out", "schema": "object"} for key in outputs})
    return {"id": name, "ports": ports}


def study(args):
    folder = args.out.resolve()
    folder.mkdir(parents=True, exist_ok=False)
    tools = {}
    for name in ("gnn-models", "gnn-connector", "categorical-gnn", "gnn-router",
                 "gnn-orchestrate", "gnn-execute", "gnn-viz"):
        exe = shutil.which(name)
        if not exe:
            raise ValueError(f"Install {name} or expose its environment on PATH")
        tools[name] = os.path.abspath(exe)
    tools["native_python"] = str(args.native_python.absolute())
    tools["reader_python"] = str(args.core_python.absolute())
    write(folder / "tools.json", tools)
    model_id = "two_state_bistable"
    catalog = run_json(tools["gnn-models"], "list")
    write(folder / "catalog.json", catalog)
    selected = next(item for item in catalog["models"] if item["id"] == model_id)
    source = folder / f"{model_id}.md"
    record = folder / "model-record.json"
    for command, file in (("source", source), ("record", record)):
        file.write_bytes(subprocess.check_output([tools["gnn-models"], command, model_id]))
    fresh = run_json(str(args.core_python), "-m", "gnn.model_record", str(source))
    bundled = json.loads(record.read_bytes())
    write(folder / "live-record.json", fresh)
    if fresh["gnn"]["version"] != bundled["gnn"]["version"]:
        raise ValueError("Public reader version differs from the corpus")
    for comparison in (fresh, bundled):
        version = comparison["extraction"].pop("gnn_version")
        if version not in ("unknown", comparison["gnn"]["version"]):
            raise ValueError("Unexpected extractor version")
    for key in ("source", "model", "extraction", "model_kinds", "compliant", "compliance", "typecheck"):
        if fresh[key] != bundled[key]:
            raise ValueError(f"Live public reader disagrees for {key}")
    chain = json.loads(args.chain.read_bytes())
    for model in chain["models"]:
        original = (args.chain.resolve().parent / model["path"]).resolve(strict=True)
        asset = source if model["sha256"] == digest(source) else folder / original.name
        if asset != source:
            shutil.copyfile(original, asset)
        if digest(asset) != model["sha256"]:
            raise ValueError(f"Chain file differs for {model['id']}")
        model["path"] = asset.name
    if chain["models"][-1]["path"] != source.name:
        raise ValueError("Select the Categorical likelihood chain ending with the catalog model")
    write(folder / "chain.json", chain)
    roles = ("convert", "compose", "evaluate")
    stages = [participant("catalog", outputs=["model"])]
    stages += [participant(role, ["model"], ["evidence"]) for role in roles]
    stages.append(participant("collect", roles, ["result"]))
    routes = [{"from": "catalog.model", "to": f"{role}.model"} for role in roles]
    routes += [{"from": f"{role}.evidence", "to": f"collect.{role}"} for role in roles]
    topology = {"schema": "gnn-topology/v1", "participants": stages, "routes": routes}
    write(folder / "topology.json", topology)
    script = str(Path(__file__).resolve())
    adapters = {role: {"kind": "exec", "argv": [sys.executable, script, "worker", role, str(folder)],
                       "timeout": 300, "idempotent": True} for role in (*roles, "collect")}
    source_id = digest(source)
    binding = {"source": source_id, "record": digest(record), "reference": selected["reference"]["posterior"]}
    workflow = {"schema": "gnn-workflow/v1", "topology": topology, "adapters": adapters,
                "initial": [{"source": "catalog.model", "payload": binding}]}
    write(folder / "workflow.json", workflow)
    coordinator = (tools["gnn-orchestrate"], "--db", str(folder / "study.sqlite"))
    result = run_json(*coordinator, "run", str(folder / "workflow.json"))
    if result["state"] != "completed":
        raise ValueError(f"Workflow ended in {result['state']}; inspect {folder / 'study.sqlite'}")
    replay = run_json(*coordinator, "replay", result["id"])
    final = next(c for c in replay["calls"] if c["participant"] == "collect")
    if set(final["outputs"]["result"]) != set(roles):
        raise ValueError("Fan-in omitted evidence")
    trace = run_json(*coordinator, "trace", result["id"])
    write(folder / "trace.json", trace)
    for kind in ("topology", "trace"):
        run_json(tools["gnn-viz"], kind, str(folder / f"{kind}.json"), "--out", str(folder / f"{kind}-view"))
    run_json(tools["gnn-viz"], "beliefs", str(folder / "execution.json"), "--out", str(folder / "belief-view"))
    result = {"schema": "gnn-family-study/v1", "catalog_revision": catalog["revision"], "model": model_id,
              "source_sha256": source_id, "run_id": result["id"], "calls": len(trace["calls"]),
              "deliveries": len(trace["deliveries"]), "workflow_sha256": trace["workflow_sha256"],
              "native_posterior": final["outputs"]["result"]["evaluate"]["posterior"],
              "composed_prediction": final["outputs"]["result"]["compose"]["direct"],
              "conversion_outcome": final["outputs"]["result"]["convert"]["outcome"],
              "artifacts": {str(p.relative_to(folder)): digest(p) for p in sorted(folder.rglob("*"))
                            if p.is_file() and p.suffix != ".sqlite" and p.name != "tools.json"}}
    write(folder / "study.json", result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    run = modes.add_parser("run")
    run.add_argument("--out", type=Path, required=True, help="new directory for all study artifacts")
    run.add_argument("--chain", type=Path, required=True, help="Categorical likelihood-chain.json")
    run.add_argument("--core-python", type=Path, required=True, help="Python with pinned public GNN installed")
    run.add_argument("--native-python", type=Path, required=True, help="Python with inferactively-pymdp installed")
    part = modes.add_parser("worker")
    part.add_argument("role", choices=["convert", "compose", "evaluate", "collect"])
    part.add_argument("artifacts", type=Path)
    args = parser.parse_args()
    if args.mode == "run":
        result = study(args)
    else:
        try:
            result = worker(args)
        except (OSError, ValueError, subprocess.SubprocessError) as exc:
            write(args.artifacts / f"{args.role}-failure.json", {"role": args.role, "error": str(exc)})
            raise
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
