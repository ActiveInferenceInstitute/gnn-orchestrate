"""Command line interface for one durable coordinator."""

import argparse
import json
import os
import sqlite3
import sys
from concurrent.futures import ThreadPoolExecutor
from threading import Event, Thread

from . import __version__
from .jsonio import loads as strict_loads
from .store import Store
from .trace import project
from .workflow import digest, snapshot


def parser():
    app = argparse.ArgumentParser(prog="gnn-orchestrate")
    app.add_argument("--version", action="version", version=__version__)
    app.add_argument(
        "--db", default=os.environ.get("GNN_ORCHESTRATE_DB", "gnn-orchestrate.sqlite")
    )
    sub = app.add_subparsers(dest="command", required=True)
    sub.add_parser("validate").add_argument("workflow")
    run = sub.add_parser("run")
    run.add_argument("workflow")
    run.add_argument("--id", dest="run_id")
    for name in ("status", "resume", "cancel", "replay", "trace"):
        sub.add_parser(name).add_argument("run_id")
    export = sub.add_parser("export-beliefs")
    export.add_argument("run_id")
    export.add_argument("--port", action="append", dest="ports", required=True)
    export.add_argument("--include-inputs", action="store_true")
    tasks = sub.add_parser("tasks")
    tasks.add_argument("--role", choices=("worker", "human"), required=True)
    tasks.add_argument("--actor")
    for name in ("claim", "respond", "reject"):
        cmd = sub.add_parser(name)
        cmd.add_argument("call_id")
        cmd.add_argument("--role", choices=("worker", "human"), required=True)
        cmd.add_argument("--actor", required=True)
        if name == "claim":
            cmd.add_argument("--lease-seconds", type=int, default=60)
        elif name == "respond":
            cmd.add_argument("--outputs", type=strict_loads, required=True)
        else:
            cmd.add_argument("--reason", required=True)
    cmd = sub.add_parser("reconcile")
    cmd.add_argument("call_id")
    options = cmd.add_mutually_exclusive_group(required=True)
    options.add_argument("--outputs", type=strict_loads)
    options.add_argument("--retry", action="store_true")
    server = sub.add_parser("serve")
    server.add_argument("--host", default="127.0.0.1")
    server.add_argument("--port", type=int, default=8080)
    return app


def sweep(store, done, *, interval=1, workers=4):
    # A sweep grants each active run a single coordinator step. Slow provider calls
    # occupy at most one sweep slot per run. Rotate after the last dispatched ID.
    pending = {}
    cursor = ""
    with ThreadPoolExecutor(
        max_workers=workers, thread_name_prefix="run-sweep"
    ) as pool:
        while not done.is_set():
            for run_id, future in list(pending.items()):
                if future.done():
                    del pending[run_id]
                    error = future.exception()
                    if error is not None:
                        print(
                            f"run sweep failed for {run_id}: {error}", file=sys.stderr
                        )
            try:
                ready = sorted(set(store.active()) - pending.keys())
                sequence = [r for r in ready if r > cursor] + [
                    r for r in ready if r <= cursor
                ]
                for run_id in sequence[: workers - len(pending)]:
                    pending[run_id] = pool.submit(store.step, run_id)
                    cursor = run_id
            except (ValueError, sqlite3.Error, OSError) as exc:
                print(f"coordinator sweep failed: {exc}", file=sys.stderr)
            done.wait(interval)


def serve(store, host, port):
    from . import web

    done = Event()
    thread = Thread(
        target=sweep, args=(store, done), daemon=True, name="coordinator-sweeper"
    )
    thread.start()
    try:
        web.serve(store, host=host, port=port)
    finally:
        done.set()
        thread.join(timeout=1)


def main(argv=None):
    args = parser().parse_args(argv)
    try:
        if args.command == "validate":
            wf = snapshot(args.workflow)
            result = {"valid": True, "workflow_sha256": digest(wf)}
        else:
            store = Store(args.db)
            if args.command == "run":
                result = store.run(args.workflow, args.run_id)
            elif args.command == "serve":
                serve(store, args.host, args.port)
                return 0
            elif args.command == "export-beliefs":
                result = store.export_beliefs(
                    args.run_id, args.ports, include_inputs=args.include_inputs
                )
            elif args.command == "trace":
                result = project(store.replay(args.run_id))
            elif args.command in {"replay", "resume", "status", "cancel"}:
                result = getattr(store, args.command)(args.run_id)
            elif args.command == "tasks":
                result = store.tasks(args.role, args.actor)
            elif args.command == "claim":
                result = store.claim(
                    args.call_id, args.role, args.actor, args.lease_seconds
                )
            elif args.command == "respond":
                result = store.respond(
                    args.call_id, args.role, args.actor, args.outputs
                )
            elif args.command == "reject":
                result = store.reject(args.call_id, args.role, args.actor, args.reason)
            else:
                result = store.reconcile(args.call_id, args.outputs, args.retry)
        print(json.dumps(result, ensure_ascii=False, allow_nan=False, sort_keys=True))
        if args.command in {"run", "resume"} and result["state"] in {
            "failed",
            "uncertain",
        }:
            return 1
        return 0
    except (ValueError, KeyError, TypeError, OSError, sqlite3.Error) as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
