"""Immutable workflow snapshots and the gnn-router process boundary."""

from __future__ import annotations

import base64
import hashlib
import os
import subprocess
import tempfile
from pathlib import Path

from .contracts import check_batch, check_lineage, check_validation
from .jsonio import digest, encode
from .jsonio import loads as strict_loads


def _router(command, topology, assets, messages=None, options=()):
    executable = os.environ.get("GNN_ROUTER_BIN", "gnn-router")
    with tempfile.TemporaryDirectory(prefix="gnn-run-") as tmp:
        root = Path(tmp)
        for name, data in assets.items():
            dest = root / name
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(base64.b64decode(data, validate=True))
        file = root / "topology.json"
        file.write_text(encode(topology), encoding="utf-8")
        try:
            call = subprocess.run(
                [executable, command, str(file), *options],
                input=encode(messages) if messages is not None else "",
                text=True,
                capture_output=True,
                timeout=90,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise ValueError(f"could not run gnn-router {command}: {exc}") from exc
        if call.returncode:
            raise ValueError(
                f"router {command}: {(call.stderr or call.stdout).strip()[:1800]}"
            )
        try:
            return strict_loads(call.stdout)
        except ValueError as exc:
            raise ValueError(f"router {command} returned invalid JSON") from exc


def _describe_model(path):
    try:
        result = subprocess.run(
            [
                os.environ.get("GNN_ROUTER_BIN", "gnn-router"),
                "describe-model",
                str(path),
            ],
            check=False,
            capture_output=True,
            text=True,
            timeout=90,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise ValueError(f"could not run router describe-model: {exc}") from exc
    if result.returncode:
        raise ValueError(
            f"router describe-model: {(result.stderr or result.stdout).strip()[:1800]}"
        )
    return strict_loads(result.stdout)


def qualify_standalone_model(spec):
    record = spec.get("model")
    if not isinstance(record, dict):
        raise ValueError("a standalone GNN adapter requires a model record")
    with tempfile.TemporaryDirectory(prefix="gnn-model-") as tmp:
        path = Path(tmp) / "record.json"
        path.write_text(encode(record), encoding="utf-8")
        checked = _describe_model(path)
    if digest(checked) != digest(record):
        raise ValueError("router validated a different standalone model record")


def snapshot(file):
    path = Path(file).resolve()
    data = strict_loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict) or data.get("schema") != "gnn-workflow/v1":
        raise ValueError("expected gnn-workflow/v1")
    topo = data.get("topology")
    topodir = path.parent
    if isinstance(topo, str):
        topofile = topodir / topo
        topo = strict_loads(topofile.read_text(encoding="utf-8"))
        topodir = topofile.parent
    if not isinstance(topo, dict):
        raise ValueError("topology must be an object or JSON file path")
    assets = {}
    bindings = {}
    for participant in topo.get("participants", []):
        model = participant.get("model", {})
        if not isinstance(model, dict):
            raise ValueError("topology participant model must be an object")
        binding = {}
        for key in ("source", "record"):
            ref = model.get(key)
            if not isinstance(ref, str):
                continue
            dep = topodir / ref
            content = dep.read_bytes()
            asset = f"assets/{hashlib.sha256(content).hexdigest()}/{dep.name}"
            assets[asset] = base64.b64encode(content).decode("ascii")
            model[key] = asset
            binding[key] = (
                strict_loads(content)
                if key == "record"
                else "sha256:" + hashlib.sha256(content).hexdigest()
            )
        if "source" in binding and "record" not in binding:
            # Freeze the real reader output once so future resumes can use the same extraction.
            with tempfile.TemporaryDirectory() as directory:
                source = Path(directory) / Path(model["source"]).name
                source.write_bytes(base64.b64decode(assets[model["source"]]))
                binding["record"] = _describe_model(source)
            raw = encode(binding["record"]).encode()
            asset = f"assets/{hashlib.sha256(raw).hexdigest()}/record.json"
            assets[asset] = base64.b64encode(raw).decode("ascii")
            model["record"] = asset
        bindings[participant["id"]] = binding
    adapters = data.get("adapters")
    if not isinstance(adapters, dict):
        raise ValueError("adapters must be a participant-to-adapter map")
    participants = {p["id"]: p for p in topo.get("participants", [])}
    ids = set(participants)
    if set(adapters) - ids:
        raise ValueError("adapter assigned to an unknown participant")
    targets = {r["to"].split(".", 1)[0] for r in topo.get("routes", [])}
    if targets - adapters.keys():
        raise ValueError(f"missing adapters: {sorted(targets - adapters.keys())}")
    for node, spec in adapters.items():
        if not isinstance(spec, dict) or not isinstance(spec.get("kind"), str):
            raise ValueError("each adapter must declare a kind")
        check_lineage(spec.get("output_lineage", {}), participants[node]["ports"])
        kind = spec["kind"]
        if kind not in {"human", "worker", "gnn", "exec", "http", "ollama", "openai"}:
            raise ValueError(f"unrecognized adapter kind for {node}: {kind}")
        if kind == "exec" and not (
            isinstance(spec.get("argv"), list)
            and spec["argv"]
            and all(isinstance(arg, str) for arg in spec["argv"])
        ):
            raise ValueError(f"exec participant {node} requires an argv array")
        if kind in {"http", "ollama", "openai"} and not isinstance(
            spec.get("url"), str
        ):
            raise ValueError(f"{kind} participant {node} requires a URL")
        if any(key in spec for key in ("token", "api_key", "password")):
            raise ValueError("supply token_env to reference participant credentials")
        if "idempotent" in spec and type(spec["idempotent"]) is not bool:
            raise ValueError("idempotent must be a boolean")
        if spec["kind"] in {"human", "worker"} and "response_schema" not in spec:
            spec["response_schema"] = {
                "type": "object",
                "properties": {
                    name: (
                        {}
                        if port.get("schema") == "any"
                        else {"type": port.get("schema")}
                    )
                    for name, port in participants[node]["ports"].items()
                    if port.get("direction") == "out"
                },
                "additionalProperties": False,
            }
        if spec["kind"] == "gnn":
            for key in ("record", "model"):
                if isinstance(spec.get(key), str):
                    spec[key] = strict_loads(
                        (path.parent / spec[key]).read_text(encoding="utf-8")
                    )
            binding = bindings.get(node, {})
            record = spec.get("model")
            if not binding:
                qualify_standalone_model(spec)
            if binding and not isinstance(record, dict):
                raise ValueError(
                    f"model adapter for {node} needs its bound model record"
                )
            if "record" in binding and digest(record) != digest(binding["record"]):
                raise ValueError(
                    f"adapter record differs from the topology record on {node}"
                )
            if (
                "source" in binding
                and record.get("source", {}).get("sha256") != binding["source"]
            ):
                raise ValueError(
                    f"adapter record differs from the topology source on {node}"
                )
        if "timeout" in spec and (
            type(spec["timeout"]) not in (float, int) or not 0 < spec["timeout"] <= 300
        ):
            raise ValueError("timeout must be a positive number up to 300 seconds")
        for key in ("max_attempts", "lease_seconds", "expires_after"):
            if key in spec and (type(spec[key]) is not int or spec[key] < 1):
                raise ValueError(f"{key} must be a positive integer")
    initial = data.get("initial", [])
    if not isinstance(initial, list) or not initial:
        raise ValueError("initial must contain at least one outbound envelope")
    ports = {
        f"{p['id']}.{name}"
        for p in topo["participants"]
        for name, port in p["ports"].items()
        if port["direction"] == "out"
    }
    for item in initial:
        if (
            not isinstance(item, dict)
            or item.get("source") not in ports
            or "payload" not in item
        ):
            raise ValueError("initial message must bind a declared output and payload")
        if type(item.get("tick", 0)) is not int or item.get("tick", 0) < 0:
            raise ValueError("initial tick must be a nonnegative integer")
    bounds = []
    for source in (data, topo):
        if "max_ticks" in source:
            bound = source["max_ticks"]
            if type(bound) is not int or not 0 <= bound <= 1000000:
                raise ValueError(
                    "max_ticks must be a nonnegative integer up to 1000000"
                )
            bounds.append(bound)
    limit = min(bounds) if bounds else 100
    if any(m.get("tick", 0) > limit for m in initial):
        raise ValueError("initial tick exceeds max_ticks")
    parallel = data.get("max_parallel", 4)
    if type(parallel) is not int or not 1 <= parallel <= 32:
        raise ValueError("max_parallel must be between 1 and 32")
    result = dict(
        schema="gnn-workflow/v1",
        topology=topo,
        adapters=adapters,
        initial=initial,
        max_ticks=limit,
        max_parallel=parallel,
        assets=assets,
    )
    result["router_contract"] = router_contract(result)
    seeds = [
        {
            **item,
            "id": item.get("id", f"initial-{i}"),
            "run_id": "validation",
            "tick": item.get("tick", 0),
        }
        for i, item in enumerate(initial)
    ]
    validate_envelopes(result, seeds)
    encode(result)
    return result


def router_contract(workflow):
    if "router_contract" in workflow:
        return workflow["router_contract"]
    receipt = _router("validate", workflow["topology"], workflow["assets"])
    return check_validation(workflow, receipt)


def validate_envelopes(workflow, messages):
    contract = router_contract(workflow)
    result = _router(
        "validate-envelopes", workflow["topology"], workflow["assets"], messages
    )
    if (
        not isinstance(result, dict)
        or result.get("valid") is not True
        or type(result.get("count")) is not int
        or result["count"] != len(messages)
        or any(
            result.get(key) != contract[key] for key in ("runtime", "topology_digest")
        )
    ):
        raise ValueError("router returned an incompatible envelope validation receipt")
    return result


def route_frontiers(workflow, contract, batches):
    request = {
        "schema": "gnn-route-batch/v1",
        "runtime": contract["runtime"],
        "topology_digest": contract["topology_digest"],
        "frontiers": [
            {"participant": node, "tick": tick, "messages": messages}
            for (tick, node), messages in batches.items()
        ],
    }
    result = _router("route-batch", workflow["topology"], workflow["assets"], request)
    return check_batch(workflow["topology"], contract, batches, result)
