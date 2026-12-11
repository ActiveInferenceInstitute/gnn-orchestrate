"""Measure historical full-ledger selection versus indexed frontier input selection."""

import argparse
import json
import platform
import sqlite3
import statistics
import tempfile
import time
from pathlib import Path

from gnn_orchestrate.frontier import next_inputs
from gnn_orchestrate.store import Store


def measure(count, repeats):
    # One source and one recipient, the last emitted tick awaits processing.
    wf = {"max_ticks": count, "topology": {"routes": [{"from": "a.out", "to": "b.in"}]}}
    with tempfile.TemporaryDirectory() as directory:
        store = Store(Path(directory) / "bench.sqlite")
        with store._tx(True) as db:
            rows = (
                (
                    str(t),
                    json.dumps(
                        {"id": str(t), "source": "a.out", "tick": t, "payload": t}
                    ),
                )
                for t in range(count)
            )
            db.executemany(
                "INSERT INTO emissions(run_id,id,data) VALUES('bench',?,?)", rows
            )
            db.executemany(
                "INSERT INTO stages VALUES('bench',?,'b')",
                ((i,) for i in range(count - 1)),
            )
        with store._tx() as db:

            def full_scan():
                messages = [
                    json.loads(row[0])
                    for row in db.execute(
                        "SELECT data FROM emissions WHERE run_id='bench' ORDER BY id"
                    )
                ]
                visited = {
                    row[0]
                    for row in db.execute(
                        "SELECT tick FROM stages WHERE run_id='bench'"
                    )
                }
                return [
                    m["id"]
                    for m in messages
                    if m["source"] == "a.out" and m["tick"] not in visited
                ]

            def indexed():
                selected = next_inputs(db, "bench", wf, {"a": 0, "b": 1})
                return [m["id"] for m in selected[count - 1, "b"]]

            stats = {"full_scan_ms": [], "indexed_ms": []}
            for i in range(repeats + 1):
                for name, func in (
                    [("full_scan_ms", full_scan), ("indexed_ms", indexed)]
                    if i % 2
                    else [("indexed_ms", indexed), ("full_scan_ms", full_scan)]
                ):
                    start = time.perf_counter_ns()
                    answer = func()
                    elapsed = (time.perf_counter_ns() - start) / 1e6
                    if answer != [str(count - 1)]:
                        raise RuntimeError("mismatched selection")
                    if i:
                        stats[name].append(elapsed)
            plan = [
                r[3]
                for r in db.execute(
                    """EXPLAIN QUERY PLAN SELECT data FROM emissions
                 WHERE run_id='bench' AND json_extract(data,'$.source')='a.out' AND json_extract(data,'$.tick')=?""",
                    (count - 1,),
                )
            ]
            return {
                "emissions": count,
                "repeats": repeats,
                "selected": 1,
                "median_ms": {
                    k: round(statistics.median(v), 5) for k, v in stats.items()
                },
                "query_plan": plan,
            }


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--repeats", type=int, default=15)
    cli.add_argument("--counts", nargs="+", type=int, default=[64, 1024, 8192])
    cli.add_argument("--output", type=Path)
    args = cli.parse_args()
    if args.repeats < 1 or min(args.counts) < 1:
        cli.error("counts and repeats must be positive")
    data = dict(
        python=platform.python_version(),
        system=platform.system(),
        sqlite=sqlite3.sqlite_version,
        experiments=[measure(n, args.repeats) for n in args.counts],
    )
    text = json.dumps(data, indent=2) + "\n"
    if args.output:
        args.output.write_text(text)
    else:
        print(text, end="")


if __name__ == "__main__":
    main()
