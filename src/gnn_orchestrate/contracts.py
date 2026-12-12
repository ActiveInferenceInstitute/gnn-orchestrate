"""Verify router process receipts against the frozen topology and indexed inputs."""

import base64
import hashlib
import re
from collections import defaultdict

from .jsonio import digest, encode, loads


def check(ok, message):
    if not ok:
        raise ValueError(message)


def sha(value):
    return "sha256:" + digest(value)


def check_lineage(lineage, ports):
    check(isinstance(lineage, dict), "output_lineage must be a map")
    for output, inputs in lineage.items():
        check(ports.get(output, {}).get("direction") == "out", "unknown lineage output")
        check(
            isinstance(inputs, list)
            and inputs
            and all(
                isinstance(p, str) and ports.get(p, {}).get("direction") == "in"
                for p in inputs
            )
            and len(set(inputs)) == len(inputs),
            "lineage requires distinct declared inputs",
        )


def check_validation(workflow, receipt):
    topology, assets = workflow["topology"], workflow["assets"]
    sources, records, inferred_shapes = {}, {}, {}
    for participant in topology["participants"]:
        model = participant.get("model")
        if model is None:
            continue
        record = loads(base64.b64decode(assets[model["record"]], validate=True))
        node = participant["id"]
        sources[node] = record["source"]["sha256"]
        if "source" in model:
            data = base64.b64decode(assets[model["source"]], validate=True)
            check(
                "sha256:" + hashlib.sha256(data).hexdigest() == sources[node],
                "source binding mismatch",
            )
        records[node] = {"sha256": sha(record), "gnn": record["gnn"]}
        variables = {
            v["name"]: v.get("dimensions") for v in record["model"]["variables"]
        }
        for name, port in participant["ports"].items():
            dims = variables.get(port.get("variable"))
            if (
                port["schema"] == "array"
                and "shape" not in port
                and isinstance(dims, list)
                and dims
                and all(type(n) is int and n > 0 for n in dims)
            ):
                inferred_shapes[node + "." + name] = dims
    topo_hash = sha(
        {"topology": topology, "model_sources": sources, "model_records": records}
    )
    check(
        isinstance(receipt, dict)
        and receipt.get("valid") is True
        and receipt.get("models") == sources
        and receipt.get("model_records") == records
        and receipt.get("topology_digest") == topo_hash,
        "invalid router topology receipt",
    )
    runtime, schedule = receipt.get("runtime"), receipt.get("schedule")
    check(
        isinstance(runtime, dict)
        and runtime.get("package") == "gnn-router"
        and isinstance(runtime.get("version"), str)
        and runtime["version"]
        and all(
            isinstance(runtime.get(key), dict) for key in ("reducers", "transforms")
        ),
        "router or plugin identity is missing",
    )
    for group in ("reducers", "transforms"):
        for name, plugin in runtime[group].items():
            check(
                isinstance(name, str)
                and name
                and isinstance(plugin, dict)
                and all(
                    isinstance(plugin.get(k), str) and plugin[k]
                    for k in ("distribution", "version", "entry_point")
                )
                and "record_sha256" in plugin
                and (
                    plugin["record_sha256"] is None
                    or isinstance(plugin["record_sha256"], str)
                    and re.fullmatch(r"sha256:[0-9a-f]{64}", plugin["record_sha256"])
                ),
                "invalid router plugin identity",
            )
    check(
        isinstance(schedule, dict)
        and schedule.get("schema") == "gnn-route-schedule/v1"
        and schedule.get("topology_digest") == topo_hash,
        "invalid router schedule binding",
    )
    ranks = schedule.get("ranks")
    nodes = {p["id"] for p in topology["participants"]}
    check(
        isinstance(ranks, dict)
        and set(ranks) == nodes
        and all(type(rank) is int and rank >= 0 for rank in ranks.values()),
        "invalid schedule ranks",
    )
    expected = dict.fromkeys(nodes, 0)
    for edge in topology["routes"]:
        if edge.get("delay", 0) == 0:
            src, dst = (edge[key].partition(".")[0] for key in ("from", "to"))
            expected[dst] = max(expected[dst], ranks[src] + 1)
    check(ranks == expected, "inconsistent zero-delay schedule ranks")
    contract = {"topology_digest": topo_hash, "runtime": runtime, "schedule": schedule}
    if inferred_shapes:
        contract["model_shapes"] = inferred_shapes
    return contract


def enabled(payload, condition):
    if condition is None:
        return True
    for key in condition["path"]:
        if (
            isinstance(payload, dict)
            and isinstance(key, str)
            and key in payload
            or isinstance(payload, list)
            and type(key) is int
            and 0 <= key < len(payload)
        ):
            payload = payload[key]
        else:
            return False
    return encode(payload) == encode(condition["equals"])


def matches(value, kind):
    return {
        "any": True,
        "string": isinstance(value, str),
        "number": type(value) in (int, float),
        "integer": type(value) is int,
        "boolean": type(value) is bool,
        "object": isinstance(value, dict),
        "array": isinstance(value, list),
    }.get(kind, False)


def shape_matches(value, shape):
    if not shape:
        return not isinstance(value, list)
    return (
        isinstance(value, list)
        and len(value) == shape[0]
        and all(shape_matches(item, shape[1:]) for item in value)
    )


def verify_payload(port, value):
    check(
        matches(value, port["schema"])
        and ("shape" not in port or shape_matches(value, port["shape"])),
        "delivery payload type or shape mismatch",
    )
    if "items" in port:
        check(
            isinstance(value, list) and all(matches(v, port["items"]) for v in value),
            "delivery payload item type mismatch",
        )
    if labels := port.get("labels"):
        if isinstance(value, list):
            check(
                len(value) == len(labels), "delivery payload length differs from labels"
            )
        if type(value) is int:
            check(0 <= value < len(labels), "delivery category outside alphabet")


def verify_frontier(routes, ports, topo_hash, tick, inputs, outputs):
    expected = defaultdict(list)
    for m in inputs:
        for index, route in routes.get(m["source"], ()):
            if m["tick"] + route.get("delay", 0) == tick and enabled(
                m["payload"], route.get("when")
            ):
                expected[route["to"]].append((index, m["id"], m))
    groups = []
    for target, entries in sorted(expected.items()):
        entries.sort(key=lambda item: item[:2])
        reducer = ports[target].get("reducer", "single")
        kind = reducer if isinstance(reducer, str) else reducer["kind"]
        check(
            kind != "single" or len(entries) == 1, "single input has multiple parents"
        )
        for chunk in [[e] for e in entries] if kind == "passthrough" else [entries]:
            groups.append((target, kind, chunk))
    check(
        isinstance(outputs, list) and len(outputs) == len(groups),
        "incomplete frontier deliveries",
    )
    for delivery, (target, kind, chunk) in zip(outputs, groups, strict=True):
        check(
            isinstance(delivery, dict)
            and "payload" in delivery
            and delivery.get("schema") == "gnn-delivery/v1"
            and type(delivery.get("tick")) is int
            and delivery["tick"] == tick
            and delivery.get("target") == target,
            "invalid frontier delivery",
        )
        verify_payload(ports[target], delivery["payload"])
        messages = [m for _, _, m in chunk]
        provenance = {
            "sources": [m["source"] for m in messages],
            "routes": [i for i, _, _ in chunk],
            "input_digests": [sha(m) for m in messages],
            "topology_digest": topo_hash,
            "reducer": kind,
        }
        evidence = list(
            dict.fromkeys(e for m in messages for e in m.get("evidence_ids", [m["id"]]))
        )
        check(
            delivery.get("source") == messages[0]["source"]
            and all(m["run_id"] == delivery.get("run_id") for m in messages)
            and delivery.get("parents") == [m["id"] for m in messages]
            and delivery.get("evidence_ids") == evidence
            and encode(delivery.get("provenance")) == encode(provenance),
            "invalid delivery lineage or provenance",
        )
        check(
            delivery.get("id") == sha({k: v for k, v in delivery.items() if k != "id"}),
            "delivery checksum mismatch",
        )


def check_batch(topology, contract, batches, result):
    check(
        isinstance(result, dict)
        and result.get("schema") == "gnn-route-batch-result/v1"
        and all(
            result.get(key) == contract[key] for key in ("runtime", "topology_digest")
        )
        and isinstance(result.get("frontiers"), list),
        "incompatible router batch receipt",
    )
    ports = {
        p["id"] + "." + name: port
        for p in topology["participants"]
        for name, port in p["ports"].items()
    }
    for name, shape in contract.get("model_shapes", {}).items():
        ports[name] = {**ports[name], "shape": shape}
    routes = defaultdict(lambda: defaultdict(list))
    for index, route in enumerate(topology["routes"]):
        routes[route["to"].partition(".")[0]][route["from"]].append((index, route))
    deliveries = {}
    for item in result["frontiers"]:
        check(
            isinstance(item, dict)
            and type(item.get("tick")) is int
            and isinstance(item.get("participant"), str),
            "invalid batch destination",
        )
        key = (item["tick"], item["participant"])
        check(
            key in batches and key not in deliveries,
            "unexpected or duplicate batch destination",
        )
        verify_frontier(
            routes[key[1]],
            ports,
            contract["topology_digest"],
            key[0],
            batches[key],
            item.get("deliveries"),
        )
        deliveries[key] = item["deliveries"]
    check(set(deliveries) == set(batches), "omitted batch destination")
    return {key: deliveries[key] for key in batches}
