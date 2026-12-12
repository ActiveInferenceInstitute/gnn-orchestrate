"""An explicit, source-bound export of selected model posteriors from verified replay."""

import base64
import hashlib
import math

from .contracts import check
from .jsonio import digest, loads


def project(replay, workflow, ports, *, include_inputs=False):
    check(
        isinstance(ports, (list, tuple))
        and bool(ports)
        and all(isinstance(p, str) for p in ports)
        and len(set(ports)) == len(ports),
        "select one or more distinct participant output ports",
    )
    chosen = set(ports)
    publishers = {}
    for part in workflow["topology"]["participants"]:
        node = part["id"]
        spec = workflow["adapters"].get(node, {})
        if spec.get("kind") != "gnn":
            continue
        name = spec.get("output_port", "belief")
        source = node + "." + name
        if source not in chosen:
            continue
        port = part["ports"].get(name, {})
        labels = port.get("labels")
        check(
            port.get("direction") == "out"
            and port.get("schema") == "array"
            and isinstance(labels, list)
            and bool(labels)
            and all(isinstance(x, str) and x for x in labels)
            and len(set(labels)) == len(labels),
            "belief output requires an ordered state alphabet",
        )
        # Require a retained topology record. Snapshot validated it against this
        # adapter before execution, and replay verified the frozen bytes.
        record = spec.get("model", {})
        ref = part.get("model", {}).get("record")
        check(
            ref in workflow["assets"]
            and loads(base64.b64decode(workflow["assets"][ref], validate=True))
            == record,
            "belief publisher has no matching frozen topology record",
        )
        source_hash = record.get("source", {}).get("sha256")
        source_asset = part["model"].get("source")
        check(
            source_asset in workflow["assets"]
            and "sha256:"
            + hashlib.sha256(
                base64.b64decode(workflow["assets"][source_asset], validate=True)
            ).hexdigest()
            == source_hash,
            "belief export requires source bytes matching the frozen model record",
        )
        publishers[source] = (spec, labels, source_hash)
    check(set(publishers) == chosen, "selected port is not a bound model belief output")
    calls = {
        (c["participant"], c["tick"]): c
        for c in replay["calls"]
        if c["state"] == "done"
    }
    samples = []
    seen = set()
    for msg in replay["emissions"]:
        source = msg["source"]
        if source not in chosen:
            continue
        spec, labels, source_hash = publishers[source]
        node, _, name = source.partition(".")
        tick = msg["tick"]
        call = calls.get((node, tick))
        # Seed messages on declared output ports are not model publications.
        if call is None or msg["id"] != digest([call["id"], name]):
            continue
        probs = msg["payload"]
        check(
            (tick, source) not in seen
            and isinstance(probs, list)
            and len(probs) == len(labels)
            and all(
                type(p) in (int, float) and math.isfinite(p) and 0 <= p <= 1
                for p in probs
            )
            and abs(math.fsum(probs) - 1) <= 1e-9,
            "invalid or duplicate belief sample",
        )
        seen.add((tick, source))
        sample = {
            "tick": tick,
            "source": source,
            "source_sha256": source_hash,
            "labels": labels,
            "probabilities": probs,
        }
        if include_inputs:
            for field in ("action", "observation"):
                key = spec.get(field + "_port", field)
                if key in call["inputs"]:
                    value = call["inputs"][key]
                    check(
                        type(value) is int and value >= 0,
                        "invalid belief context index",
                    )
                    sample[field] = value
        samples.append(sample)
    check(
        {s["source"] for s in samples} == chosen,
        "selected port has no verified publications",
    )
    return {
        "schema": "gnn-belief-series/v2",
        "ports": sorted(chosen),
        "provenance": {
            "run_id": replay["id"],
            "workflow_sha256": "sha256:" + replay["workflow_sha256"],
            "journal_sha256": "sha256:" + replay["journal_sha256"],
        },
        "samples": sorted(samples, key=lambda s: (s["tick"], s["source"])),
    }
