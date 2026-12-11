"""Command line interface for one durable coordinator."""

import argparse
import json
import os
import sqlite3
import sys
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


def serve(store, host, port):
    from . import web

    done = Event()

    def poll():
        while not done.is_set():
            try:
                for run_id in store.active():
                    store.resume(run_id)
            except (ValueError, sqlite3.Error, OSError) as exc:
                print(f"coordinator sweep failed: {exc}", file=sys.stderr)
            done.wait(1)

    thread = Thread(target=poll, daemon=True, name="coordinator-sweeper")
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
