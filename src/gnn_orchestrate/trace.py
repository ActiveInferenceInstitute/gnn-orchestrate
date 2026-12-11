"""Produce the payload-free interchange view of a verified operator replay."""

from .workflow import digest


def project(replay):
    calls = [
        {k: c[k] for k in ("id", "participant", "tick", "role", "state")}
        for c in replay["calls"]
    ]

    def opaque(value):
        return "sha256:" + digest(["gnn-run-trace/v1", replay["id"], value])

    deliveries = []
    for m in replay["deliveries"]:
        row = {k: m[k] for k in ("id", "source", "target", "tick")}
        row["sources"] = m.get("provenance", {}).get("sources", [m["source"]])
        row["parents"] = [opaque(i) for i in m["parents"]]
        row["evidence_ids"] = [opaque(i) for i in m.get("evidence_ids", [])]
        deliveries.append(row)
    events = []
    for event in replay["events"]:
        fields = {
            key: event["data"][key]
            for key in ("call", "participant", "tick", "attempt")
            if key in event["data"]
        }
        events.append(
            {**{k: event[k] for k in ("seq", "created", "kind")}, "data": fields}
        )
    return {
        "schema": "gnn-run-trace/v1",
        "run_id": replay["id"],
        "state": replay["state"],
        "workflow_sha256": replay["workflow_sha256"],
        "journal_sha256": replay["journal_sha256"],
        "calls": calls,
        "events": events,
        "deliveries": deliveries,
    }
