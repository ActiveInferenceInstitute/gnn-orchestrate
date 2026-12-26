"""Single-coordinator scheduling with SQLite transactions and deterministic call identities."""

from __future__ import annotations

import sqlite3
import time
import uuid
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager

from . import adapters
from .contracts import verify_payload
from .frontier import next_inputs
from .jsonio import loads as strict_loads
from .workflow import (
    digest,
    encode,
    qualify_standalone_model,
    route_frontiers,
    router_contract,
    snapshot,
    validate_envelopes,
)

DDL = """
CREATE TABLE IF NOT EXISTS runs(
 id TEXT PRIMARY KEY, hash TEXT NOT NULL, workflow TEXT NOT NULL, state TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS events(
 seq INTEGER PRIMARY KEY, run_id TEXT NOT NULL, kind TEXT NOT NULL, data TEXT NOT NULL, created REAL NOT NULL, checksum TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS emissions(
 run_id TEXT NOT NULL, id TEXT NOT NULL, data TEXT NOT NULL, PRIMARY KEY(run_id,id));
CREATE TABLE IF NOT EXISTS deliveries(
 run_id TEXT NOT NULL, id TEXT NOT NULL, data TEXT NOT NULL, PRIMARY KEY(run_id,id));
CREATE TABLE IF NOT EXISTS stages(
 run_id TEXT NOT NULL,tick INTEGER NOT NULL,node TEXT NOT NULL,PRIMARY KEY(run_id,tick,node));
CREATE TABLE IF NOT EXISTS calls(
 id TEXT PRIMARY KEY,run_id TEXT NOT NULL,node TEXT NOT NULL,tick INTEGER NOT NULL,role TEXT NOT NULL,
 state TEXT NOT NULL,inputs TEXT NOT NULL,spec TEXT NOT NULL,outputs TEXT,actor TEXT,
 attempt INTEGER NOT NULL DEFAULT 0,lease REAL,expires REAL,error TEXT,token TEXT);
CREATE TABLE IF NOT EXISTS revisions(run_id TEXT PRIMARY KEY, revision INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS schedules(run_id TEXT PRIMARY KEY, data TEXT NOT NULL);
CREATE TRIGGER IF NOT EXISTS gnn_event_revision AFTER INSERT ON events BEGIN
 INSERT INTO revisions(run_id,revision) VALUES(NEW.run_id,1) ON CONFLICT(run_id) DO UPDATE SET revision=revision+1;
END;
CREATE TRIGGER IF NOT EXISTS gnn_stage_revision AFTER INSERT ON stages BEGIN
 INSERT INTO revisions(run_id,revision) VALUES(NEW.run_id,1) ON CONFLICT(run_id) DO UPDATE SET revision=revision+1;
END;
CREATE INDEX IF NOT EXISTS stages_node_tick ON stages(run_id,node,tick);
CREATE INDEX IF NOT EXISTS emission_source_tick ON emissions(run_id,json_extract(data,'$.source'),json_extract(data,'$.tick'));
CREATE INDEX IF NOT EXISTS delivery_tick ON deliveries(run_id,json_extract(data,'$.tick'),json_extract(data,'$.target'));
CREATE INDEX IF NOT EXISTS calls_run ON calls(run_id,state);
CREATE INDEX IF NOT EXISTS events_run ON events(run_id,seq);
"""


class _InvalidOutputs(ValueError):
    """The reply itself violates the frozen output contract."""


class Store:
    def __init__(self, path):
        self.path = str(path)
        if self.path == ":memory:":
            raise ValueError("a SQLite file is required for durable runs")
        db = self._connect()
        try:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript("BEGIN IMMEDIATE;\n" + DDL + "\nCOMMIT;")
        finally:
            db.close()

    def _connect(self):
        db = sqlite3.connect(self.path, timeout=120, isolation_level=None)
        db.row_factory = sqlite3.Row
        return db

    @contextmanager
    def _tx(self, write=False):
        db = self._connect()
        try:
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield db
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()

    @staticmethod
    def _run(db, run_id):
        row = db.execute("SELECT * FROM runs WHERE id=?", (run_id,)).fetchone()
        if row is None:
            raise ValueError("unknown run")
        return row

    @staticmethod
    def _event(db, run_id, kind, data):
        created = float(time.time())
        prior = db.execute(
            "SELECT checksum FROM events WHERE run_id=? ORDER BY seq DESC LIMIT 1",
            (run_id,),
        ).fetchone()
        checksum = digest([prior[0] if prior else None, run_id, kind, data, created])
        db.execute(
            "INSERT INTO events(run_id,kind,data,created,checksum) VALUES(?,?,?,?,?)",
            (run_id, kind, encode(data), created, checksum),
        )

    @staticmethod
    def _message(db, table, run_id, message):
        # The table name is supplied exclusively by this module.
        db.execute(
            f"INSERT INTO {table}(run_id,id,data) VALUES(?,?,?)",
            (run_id, message["id"], encode(message)),
        )

    def run(self, file, run_id=None):
        wf = snapshot(file)
        identity = digest(wf)
        run_id = run_id or str(uuid.uuid4())
        if not isinstance(run_id, str) or not 1 <= len(run_id) <= 200:
            raise ValueError("invalid run ID")
        with self._tx(True) as db:
            old = db.execute(
                "SELECT hash,workflow FROM runs WHERE id=?", (run_id,)
            ).fetchone()
            if old and old["hash"] != identity:
                # Historical snapshots predate admission receipts. Reopening one must
                # preserve its original hash, call IDs, and event chain.
                legacy = {k: v for k, v in wf.items() if k != "router_contract"}
                if (
                    "router_contract" in strict_loads(old["workflow"])
                    or digest(legacy) != old["hash"]
                ):
                    raise ValueError("run ID already bound to a different workflow")
            if old is None:
                db.execute(
                    "INSERT INTO runs VALUES(?,?,?,'running')",
                    (run_id, identity, encode(wf)),
                )
                self._event(db, run_id, "run.created", {"workflow_sha256": identity})
                seen = set()
                for i, original in enumerate(wf["initial"]):
                    msg = dict(original, run_id=run_id, tick=original.get("tick", 0))
                    msg.setdefault("id", digest([run_id, "initial", i]))
                    if (
                        not isinstance(msg["id"], str)
                        or not msg["id"]
                        or msg["id"] in seen
                    ):
                        raise ValueError("initial message IDs must be unique strings")
                    seen.add(msg["id"])
                    self._message(db, "emissions", run_id, msg)
                    self._event(
                        db,
                        run_id,
                        "message.seeded",
                        {"id": msg["id"], "digest": digest(msg)},
                    )
        return self.resume(run_id)

    @staticmethod
    def _revision(db, run_id):
        row = db.execute(
            "SELECT revision FROM revisions WHERE run_id=?", (run_id,)
        ).fetchone()
        return row[0] if row else 0

    def _route_frontier(self, run_id, revision, wf):
        # Only the original rank schedule and matching logical-time slices are needed.
        with self._tx() as db:
            row = db.execute(
                "SELECT data FROM schedules WHERE run_id=?", (run_id,)
            ).fetchone()
        contract = router_contract(wf)
        ranks = contract["schedule"]["ranks"]
        if row and encode(strict_loads(row[0])) != encode(ranks):
            raise ValueError("stored ranks differ from the verified schedule")
        with self._tx() as db:
            if self._revision(db, run_id) != revision:
                return
            batches = next_inputs(db, run_id, wf, ranks)
        routed = route_frontiers(wf, contract, batches) if batches else {}
        with self._tx(True) as db:
            if self._revision(db, run_id) != revision:
                return
            db.execute(
                "INSERT OR IGNORE INTO schedules VALUES(?,?)", (run_id, encode(ranks))
            )
            if not routed:
                self._set_state(db, run_id, "completed")
                return
            self._store_frontier(db, run_id, wf, routed)

    def _store_frontier(self, db, run_id, wf, routed):
        for (tick, node), messages in routed.items():
            db.execute("INSERT INTO stages VALUES(?,?,?)", (run_id, tick, node))
            if not messages:
                continue
            grouped = defaultdict(list)
            for msg in messages:
                if (
                    not isinstance(msg, dict)
                    or type(msg.get("tick")) is not int
                    or msg["tick"] != tick
                    or not isinstance(msg.get("target"), str)
                    or "." not in msg["target"]
                ):
                    raise ValueError(
                        "router returned an invalid delivery for the frontier"
                    )
                target, port = msg["target"].split(".", 1)
                if target != node or msg["run_id"] != run_id:
                    raise ValueError("mismatched router delivery")
                self._message(db, "deliveries", run_id, msg)
                grouped[port].append(msg["payload"])
            inputs = {
                port: vals[0] if len(vals) == 1 else vals
                for port, vals in grouped.items()
            }
            call = digest([run_id, tick, node])
            spec = wf["adapters"][node]
            kind = spec["kind"]
            role = kind if kind in {"human", "worker"} else "adapter"
            expiry = (
                time.time() + spec["expires_after"] if "expires_after" in spec else None
            )
            db.execute(
                """INSERT INTO calls(id,run_id,node,tick,role,state,inputs,spec,expires)
                       VALUES(?,?,?,?,?,?,?,?,?)""",
                (
                    call,
                    run_id,
                    node,
                    tick,
                    role,
                    "ready" if role == "adapter" else "pending",
                    encode(inputs),
                    encode(spec),
                    expiry,
                ),
            )
            self._event(
                db,
                run_id,
                "call.created",
                {
                    "call": call,
                    "participant": node,
                    "tick": tick,
                    "inputs": inputs,
                    "input_messages": {m["id"]: digest(m) for m in messages},
                },
            )

    @staticmethod
    def _safe_retry(row):
        spec = strict_loads(row["spec"])
        return spec.get("idempotent") is True or spec["kind"] in {
            "gnn",
            "gnn-discrete",
            "discrete",
        }

    def _expire(self, db, run_id):
        now = time.time()
        calls = db.execute(
            """SELECT * FROM calls WHERE run_id=? AND state IN
                           ('pending','claimed','running','ready','uncertain')""",
            (run_id,),
        ).fetchall()
        for row in calls:
            state = None
            if row["state"] == "uncertain":
                continue
            if row["expires"] is not None and row["expires"] <= now:
                # A ready or pending retry does not settle the earlier attempt.
                issued = row["attempt"] > 0 and (
                    row["role"] == "worker"
                    or (
                        row["role"] == "adapter"
                        and strict_loads(row["spec"])["kind"] != "gnn"
                    )
                )
                state = "uncertain" if issued else "expired"
            elif row["lease"] is not None and row["lease"] <= now:
                if row["state"] == "claimed" and row["role"] == "human":
                    state = "pending"
                elif row["state"] in ("running", "claimed"):
                    spec = strict_loads(row["spec"])
                    if self._safe_retry(row) and row["attempt"] < spec.get(
                        "max_attempts", 2
                    ):
                        state = "ready" if row["role"] == "adapter" else "pending"
                    else:
                        state = "uncertain"
            if state:
                db.execute(
                    "UPDATE calls SET state=?,lease=NULL,actor=NULL,token=NULL WHERE id=?",
                    (state, row["id"]),
                )
                self._event(
                    db,
                    run_id,
                    f"call.{state}",
                    {"call": row["id"], "reason": "deadline or lease elapsed"},
                )

    def _advance(self, db, run_id):
        run = self._run(db, run_id)
        if run["state"] in {"completed", "cancelled", "failed"}:
            return []
        wf = strict_loads(run["workflow"])
        self._expire(db, run_id)
        rows = db.execute(
            "SELECT * FROM calls WHERE run_id=? AND state!='done' ORDER BY id",
            (run_id,),
        ).fetchall()
        if not rows:
            return {"revision": self._revision(db, run_id), "workflow": wf}
        if any(r["state"] in {"failed", "rejected", "expired"} for r in rows):
            self._set_state(db, run_id, "failed")
            return []
        if any(r["state"] == "uncertain" for r in rows):
            self._set_state(db, run_id, "uncertain")
            return []
        slots = wf["max_parallel"] - sum(r["state"] == "running" for r in rows)
        ready = [r for r in rows if r["state"] == "ready"][: max(0, slots)]
        if not ready:
            self._set_state(
                db,
                run_id,
                "running" if any(r["state"] == "running" for r in rows) else "waiting",
            )
            return []
        self._set_state(db, run_id, "running")
        work = []
        bound = {p["id"] for p in wf["topology"]["participants"] if p.get("model")}
        for row in ready:
            token = str(uuid.uuid4())
            spec = strict_loads(row["spec"])
            lease = max(spec.get("lease_seconds", 120), spec.get("timeout", 30) + 5)
            db.execute(
                "UPDATE calls SET state='running',lease=?,attempt=attempt+1,token=? WHERE id=?",
                (time.time() + lease, token, row["id"]),
            )
            self._event(
                db,
                run_id,
                "call.dispatched",
                {"call": row["id"], "attempt": row["attempt"] + 1},
            )
            standalone = spec["kind"] == "gnn" and row["node"] not in bound
            work.append(
                (row["id"], token, spec, strict_loads(row["inputs"]), standalone)
            )
        return work

    def _set_state(self, db, run_id, state):
        if self._run(db, run_id)["state"] != state:
            db.execute("UPDATE runs SET state=? WHERE id=?", (state, run_id))
            self._event(db, run_id, f"run.{state}", {})

    def resume(self, run_id):
        while self.step(run_id):
            pass
        return self.status(run_id)

    def step(self, run_id):
        """Attempt one scheduling or dispatch step, without loading full retained history."""
        with self._tx(True) as db:
            work = self._advance(db, run_id)
        if isinstance(work, dict):
            try:
                self._route_frontier(run_id, work["revision"], work["workflow"])
            except (ValueError, OSError, KeyError) as exc:
                with self._tx(True) as db:
                    if self._revision(db, run_id) == work["revision"]:
                        self._event(db, run_id, "routing.failed", {"error": str(exc)})
                        self._set_state(db, run_id, "failed")
            return True
        if not work:
            return False
        with ThreadPoolExecutor(max_workers=len(work)) as pool:
            list(pool.map(self._invoke, work))
        return True

    def _invoke(self, item):
        call, token, spec, inputs, standalone = item
        external = spec["kind"] != "gnn"
        try:
            # Previously persisted runs may predate admission checks for standalone models.
            if standalone:
                qualify_standalone_model(spec)
            outputs = adapters.invoke(spec, inputs, call_id=call)
            try:
                prepared = self._prepare_outputs(call, outputs)
            except _InvalidOutputs as exc:
                if not external:
                    raise
                raise adapters.AmbiguousCall(
                    f"unusable external response: {exc}"
                ) from exc
            error = None
        except Exception as exc:
            outputs = None
            error = exc
        with self._tx(True) as db:
            row = db.execute("SELECT * FROM calls WHERE id=?", (call,)).fetchone()
            if (
                row["expires"] is not None
                and row["expires"] <= time.time()
                and row["state"] == "running"
            ):
                self._expire(db, row["run_id"])
                row = db.execute("SELECT * FROM calls WHERE id=?", (call,)).fetchone()
            if row["token"] != token or row["state"] != "running":
                if row["state"] == "uncertain":
                    self._event(
                        db,
                        row["run_id"],
                        "call.late_response",
                        {
                            "call": call,
                            "outputs": outputs,
                            "error": str(error) if error else None,
                        },
                    )
                return
            if error is None:
                try:
                    self._complete(db, row, outputs, prepared)
                    return
                except (ValueError, TypeError) as exc:
                    error = exc
            ambiguous = isinstance(error, adapters.AmbiguousCall)
            retry = (
                ambiguous
                and self._safe_retry(row)
                and row["attempt"] < spec.get("max_attempts", 2)
            )
            if retry:
                state = "ready"
            elif ambiguous or (external and row["attempt"] > 1):
                # A rejected retry cannot confirm what happened on an earlier attempt.
                state = "uncertain"
            else:
                state = "failed"
            db.execute(
                "UPDATE calls SET state=?,error=?,lease=NULL,token=NULL WHERE id=?",
                (state, str(error), call),
            )
            self._event(
                db, row["run_id"], f"call.{state}", {"call": call, "error": str(error)}
            )

    def _prepare_outputs(self, call, outputs):
        with self._tx() as db:
            row = db.execute("SELECT * FROM calls WHERE id=?", (call,)).fetchone()
            if row is None:
                raise ValueError("unknown call")
            wf = strict_loads(self._run(db, row["run_id"])["workflow"])
            parents = [
                strict_loads(r[0])
                for r in db.execute(
                    """SELECT data FROM deliveries WHERE run_id=? AND json_extract(data,'$.tick')=?
                   AND substr(json_extract(data,'$.target'),1,instr(json_extract(data,'$.target'),'.')-1)=?
                   ORDER BY rowid""",
                    (row["run_id"], row["tick"], row["node"]),
                )
            ]

        if not isinstance(outputs, dict):
            raise _InvalidOutputs("outputs must be an object keyed by output port")
        ports = next(
            p["ports"] for p in wf["topology"]["participants"] if p["id"] == row["node"]
        )
        shapes = wf.get("router_contract", {}).get("model_shapes", {})
        for key, value in outputs.items():
            name = f"{row['node']}.{key}"
            port = ports.get(key)
            if port is None or port["direction"] != "out":
                raise _InvalidOutputs(f"unknown output {name}")
            if name in shapes:
                port = {**port, "shape": shapes[name]}
            try:
                verify_payload(port, value)
            except ValueError as exc:
                raise _InvalidOutputs(f"invalid output {name}: {exc}") from exc
        # Validate serializability for every port before writing the first emission.
        try:
            encoded = encode(outputs)
        except (ValueError, TypeError) as exc:
            raise _InvalidOutputs(str(exc)) from exc
        lineage = wf["adapters"][row["node"]].get("output_lineage", {})
        emitted = {}
        outbound = []
        for port, value in outputs.items():
            relevant = parents
            if port in lineage:
                required = set(lineage[port])
                relevant = [
                    m for m in parents if m["target"].partition(".")[2] in required
                ]
                if {m["target"].partition(".")[2] for m in relevant} != required:
                    raise ValueError(f"missing attributed input for output {port}")
            evidence = sorted(
                {e for m in relevant for e in m.get("evidence_ids", [m["id"]])}
            )
            message = {
                "id": digest([row["id"], port]),
                "run_id": row["run_id"],
                "source": f"{row['node']}.{port}",
                "tick": row["tick"],
                "payload": value,
                "parents": [m["id"] for m in relevant],
                "evidence_ids": evidence,
            }
            emitted[message["id"]] = digest(message)
            outbound.append(message)
        if outbound:
            validate_envelopes(wf, outbound)
        return encoded, outbound, emitted

    def _complete(self, db, row, outputs, prepared):
        encoded, outbound, emitted = prepared
        for message in outbound:
            self._message(db, "emissions", row["run_id"], message)
        db.execute(
            "UPDATE calls SET state='done',outputs=?,lease=NULL,token=NULL,error=NULL WHERE id=?",
            (encoded, row["id"]),
        )
        self._event(
            db,
            row["run_id"],
            "call.completed",
            {"call": row["id"], "outputs": outputs, "emissions": emitted},
        )

    def cancel(self, run_id):
        with self._tx(True) as db:
            run = self._run(db, run_id)
            if run["state"] not in {"cancelled", "completed", "failed"}:
                db.execute(
                    """UPDATE calls SET state='cancelled',token=NULL,lease=NULL WHERE run_id=?
                           AND state NOT IN ('done','failed','expired','rejected')""",
                    (run_id,),
                )
                self._set_state(db, run_id, "cancelled")
        return self.status(run_id)

    def _public_call(self, row):
        spec = strict_loads(row["spec"])
        return dict(
            id=row["id"],
            run_id=row["run_id"],
            participant=row["node"],
            tick=row["tick"],
            role=row["role"],
            state=row["state"],
            inputs=strict_loads(row["inputs"]),
            spec=spec,
            outputs=strict_loads(row["outputs"])
            if row["outputs"] is not None
            else None,
            assigned_to=spec.get("assigned_to"),
            actor=row["actor"],
            attempt=row["attempt"],
            lease=row["lease"],
            expires=row["expires"],
            error=row["error"],
        )

    def _view(self, db, run_id):
        run = self._run(db, run_id)
        return {
            "id": run_id,
            "state": run["state"],
            "workflow_sha256": run["hash"],
            "calls": [
                self._public_call(r)
                for r in db.execute(
                    "SELECT * FROM calls WHERE run_id=? ORDER BY tick,node", (run_id,)
                )
            ],
            "deliveries": [
                strict_loads(r[0])
                for r in db.execute(
                    "SELECT data FROM deliveries WHERE run_id=? ORDER BY rowid",
                    (run_id,),
                )
            ],
        }

    def status(self, run_id):
        with self._tx() as db:
            return self._view(db, run_id)

    def replay(self, run_id):
        replay, _ = self._verified_snapshot(run_id)
        return replay

    def export_beliefs(self, run_id, ports, *, include_inputs=False):
        from .beliefs import project

        replay, workflow = self._verified_snapshot(run_id)
        return project(replay, workflow, ports, include_inputs=include_inputs)

    def _verified_snapshot(self, run_id):
        with self._tx() as db:
            result = self._view(db, run_id)
            result["events"] = [
                dict(
                    seq=r["seq"],
                    kind=r["kind"],
                    data=strict_loads(r["data"]),
                    created=r["created"],
                )
                for r in db.execute(
                    "SELECT * FROM events WHERE run_id=? ORDER BY seq", (run_id,)
                )
            ]
            result["emissions"] = [
                strict_loads(r[0])
                for r in db.execute(
                    "SELECT data FROM emissions WHERE run_id=? ORDER BY rowid",
                    (run_id,),
                )
            ]
            # Check retained responses and routed artifacts against the run journal.
            run = self._run(db, run_id)
            workflow = strict_loads(run["workflow"])
            if digest(workflow) != run["hash"]:
                raise ValueError("workflow snapshot checksum mismatch")
            prev = None
            expected_inputs, expected_outputs, deliveries, emissions = {}, {}, {}, {}
            replay_state = "running"
            expected_calls = {}
            transitions = {
                "task.claimed": "claimed",
                "call.dispatched": "running",
                "task.rejected": "rejected",
                "call.ready": "ready",
                "call.pending": "pending",
                "call.expired": "expired",
                "call.failed": "failed",
                "call.uncertain": "uncertain",
            }
            for event in db.execute(
                "SELECT * FROM events WHERE run_id=? ORDER BY seq", (run_id,)
            ):
                kind, value = event["kind"], strict_loads(event["data"])
                prev = digest([prev, run_id, kind, value, event["created"]])
                if prev != event["checksum"]:
                    raise ValueError("journal checksum mismatch")
                if kind == "run.created":
                    if value["workflow_sha256"] != run["hash"]:
                        raise ValueError("journal workflow digest mismatch")
                elif kind.startswith("run."):
                    replay_state = kind.partition(".")[2]
                    if replay_state == "cancelled":
                        for entry in expected_calls.values():
                            if entry["state"] not in {
                                "done",
                                "failed",
                                "expired",
                                "rejected",
                            }:
                                entry["state"] = "cancelled"
                elif kind == "call.created":
                    spec = workflow["adapters"][value["participant"]]
                    role = (
                        spec["kind"]
                        if spec["kind"] in {"human", "worker"}
                        else "adapter"
                    )
                    expected_calls[value["call"]] = dict(
                        participant=value["participant"],
                        tick=value["tick"],
                        role=role,
                        spec=spec,
                        state="ready" if role == "adapter" else "pending",
                    )
                    expected_inputs[value["call"]] = value["inputs"]
                    deliveries.update(value["input_messages"])
                elif kind == "call.completed":
                    expected_calls[value["call"]]["state"] = "done"
                    expected_outputs[value["call"]] = value["outputs"]
                    emissions.update(value["emissions"])
                elif kind in transitions:
                    expected_calls[value["call"]]["state"] = transitions[kind]
                elif kind == "call.reconciled" and value["retry"]:
                    call = expected_calls[value["call"]]
                    call["state"] = "ready" if call["role"] == "adapter" else "pending"
                elif kind == "message.seeded":
                    emissions[value["id"]] = value["digest"]
            actual_calls = {
                c["id"]: {
                    key: c[key]
                    for key in ("participant", "tick", "role", "spec", "state")
                }
                for c in result["calls"]
            }
            if not prev or actual_calls != expected_calls:
                raise ValueError("recorded call state disagrees with journal replay")
            recorded_inputs = {c["id"]: c["inputs"] for c in result["calls"]}
            recorded_outputs = {
                c["id"]: c["outputs"] for c in result["calls"] if c["state"] == "done"
            }
            actual_deliveries = {m["id"]: digest(m) for m in result["deliveries"]}
            actual_emissions = {m["id"]: digest(m) for m in result["emissions"]}
            if (
                replay_state,
                expected_inputs,
                expected_outputs,
                deliveries,
                emissions,
            ) != (
                run["state"],
                recorded_inputs,
                recorded_outputs,
                actual_deliveries,
                actual_emissions,
            ):
                raise ValueError("recorded state disagrees with journal replay")
            result.update(
                integrity="verified",
                journal_sha256=prev,
                recorded_outputs=expected_outputs,
            )
            return result, workflow

    def tasks(self, role, actor=None):
        if role not in {"human", "worker"}:
            raise ValueError("unknown participant role")
        with self._tx(True) as db:
            for run in db.execute(
                """SELECT DISTINCT c.run_id FROM calls c JOIN runs r ON c.run_id=r.id
                                WHERE c.role=? AND r.state IN ('running','waiting','uncertain')""",
                (role,),
            ).fetchall():
                self._expire(db, run[0])
            rows = db.execute(
                """SELECT c.* FROM calls c JOIN runs r ON c.run_id=r.id WHERE c.role=?
                              AND r.state IN ('running','waiting') AND c.state IN ('pending','claimed')
                              ORDER BY c.tick,c.id""",
                (role,),
            )
            return [
                self._public_call(r)
                for r in rows
                if actor is None
                or (
                    strict_loads(r["spec"]).get("assigned_to") in (None, actor)
                    and r["actor"] in (None, actor)
                )
            ]

    def _task(self, db, call, role, actor):
        if role not in {"human", "worker"} or not isinstance(actor, str) or not actor:
            raise ValueError("participant role and actor are required")
        row = db.execute(
            "SELECT * FROM calls WHERE id=? AND role=?", (call, role)
        ).fetchone()
        if row is None or strict_loads(row["spec"]).get("assigned_to") not in (
            None,
            actor,
        ):
            raise ValueError("unknown task for actor")
        return row

    def claim(self, call_id, role, actor, lease_seconds=60):
        if type(lease_seconds) is not int or not 1 <= lease_seconds <= 86400:
            raise ValueError("lease_seconds must be between 1 and 86400")
        with self._tx(True) as db:
            row = self._task(db, call_id, role, actor)
            now = time.time()
            if self._run(db, row["run_id"])["state"] not in {"running", "waiting"}:
                raise ValueError("run is not accepting claims")
            if row["expires"] is not None and row["expires"] <= now:
                raise ValueError("task expired")
            if (
                row["state"] == "claimed"
                and row["actor"] == actor
                and row["lease"] > now
            ):
                db.execute(
                    "UPDATE calls SET lease=? WHERE id=?",
                    (now + lease_seconds, call_id),
                )
                return self._public_call(self._task(db, call_id, role, actor))
            if row["state"] != "pending":
                raise ValueError("task is not available; refresh task list")
            db.execute(
                "UPDATE calls SET state='claimed',actor=?,lease=?,attempt=attempt+1 WHERE id=?",
                (actor, now + lease_seconds, call_id),
            )
            self._event(
                db, row["run_id"], "task.claimed", {"call": call_id, "actor": actor}
            )
            return self._public_call(self._task(db, call_id, role, actor))

    def _decide(self, call_id, role, actor, outputs, reason, resume=True):
        prepared = None
        if reason is None:
            with self._tx() as db:
                row = self._task(db, call_id, role, actor)
                if not (row["state"] in {"claimed", "done"} and row["actor"] == actor):
                    raise ValueError("an active claim by this actor is required")
                completed = row["state"] == "done"
            if not completed:
                prepared = self._prepare_outputs(call_id, outputs)
        with self._tx(True) as db:
            row = self._task(db, call_id, role, actor)
            run_id = row["run_id"]
            finalized = "done" if reason is None else "rejected"
            same = (
                row["outputs"] == encode(outputs)
                if reason is None
                else row["error"] == reason
            )
            previously_accepted = (
                row["state"] == finalized and row["actor"] == actor and same
            )
            if not previously_accepted:
                if self._run(db, run_id)["state"] not in {"waiting", "running"}:
                    raise ValueError("run is not accepting responses")
                if row["expires"] is not None and row["expires"] <= time.time():
                    raise ValueError("task expired")
                if (
                    row["state"] != "claimed"
                    or row["actor"] != actor
                    or row["lease"] <= time.time()
                ):
                    raise ValueError("an active claim by this actor is required")
                if reason is None:
                    self._complete(db, row, outputs, prepared)
                else:
                    db.execute(
                        "UPDATE calls SET state='rejected',error=?,lease=NULL WHERE id=?",
                        (reason, call_id),
                    )
                self._event(
                    db, run_id, f"task.{finalized}", {"call": call_id, "actor": actor}
                )
        if resume:
            return self.resume(run_id)
        return self.status(run_id)

    def respond(self, call_id, role, actor, outputs, *, resume=True):
        return self._decide(call_id, role, actor, outputs, None, resume=resume)

    def reject(self, call_id, role, actor, reason, *, resume=True):
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError("a rejection reason is required")
        return self._decide(call_id, role, actor, None, reason, resume=resume)

    def reconcile(self, call_id, outputs=None, retry=False):
        prepared = None
        if not retry:
            with self._tx() as db:
                row = db.execute(
                    "SELECT state FROM calls WHERE id=?", (call_id,)
                ).fetchone()
                if row is None or row["state"] != "uncertain":
                    raise ValueError("call must be uncertain")
            prepared = self._prepare_outputs(call_id, outputs)
        with self._tx(True) as db:
            row = db.execute("SELECT * FROM calls WHERE id=?", (call_id,)).fetchone()
            if row is None or row["state"] != "uncertain":
                raise ValueError("call must be uncertain")
            if retry:
                ttl = strict_loads(row["spec"]).get("expires_after")
                db.execute(
                    "UPDATE calls SET state=?,error=NULL,actor=NULL,expires=? WHERE id=?",
                    (
                        "ready" if row["role"] == "adapter" else "pending",
                        time.time() + ttl if ttl else None,
                        call_id,
                    ),
                )
            else:
                self._complete(db, row, outputs, prepared)
            self._event(
                db, row["run_id"], "call.reconciled", {"call": call_id, "retry": retry}
            )
            run_id = row["run_id"]
        return self.resume(run_id)

    def active(self):
        with self._tx() as db:
            return [
                r[0]
                for r in db.execute("""SELECT id FROM runs WHERE state IN
                    ('running','waiting','uncertain') ORDER BY id""")
            ]
