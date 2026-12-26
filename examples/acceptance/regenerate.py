"""Regenerate or verify model records using the VCS-installed upstream GNN v6.0.0 interpreter."""

import argparse
import json
import subprocess
from pathlib import Path

from fixtures import GNN_COMMIT, MODELS, READINGS

GNN_VERSION = "6.0.0"
GNN_COMMITS = (
    GNN_COMMIT,
    "fe5f9cc0d717e71e3855e0029843da4cc98ef3d4",
)


def check_parser_pin(name, record):
    if not isinstance(record, dict):
        raise ValueError(f"{name} failed its parser pin or compliance check")
    gnn = record.get("gnn")
    if (
        not isinstance(gnn, dict)
        or set(gnn) != {"version", "commit"}
        or gnn["version"] != GNN_VERSION
        or gnn["commit"] not in GNN_COMMITS
        or not record.get("compliant")
        or record.get("extraction_errors") != []
    ):
        raise ValueError(
            f"{name} failed its parser pin or compliance check "
            f"(requires GNN {GNN_VERSION} at commit {GNN_COMMITS[0]} "
            f"or {GNN_COMMITS[1]})"
        )


def comparable(record):
    return {**record, "gnn": {**record["gnn"], "commit": GNN_COMMITS[0]}}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "python", type=Path, help="Path to a Python with pinned GNN installed"
    )
    parser.add_argument(
        "--write", action="store_true", help="Replace the recorded JSON"
    )
    options = parser.parse_args(argv)
    for name in READINGS:
        path = MODELS / f"{name}.gnn.md"
        run = subprocess.run(
            [options.python, "-m", "gnn.model_record", path, "--compact"],
            check=True,
            stdout=subprocess.PIPE,
            text=True,
        )
        record = json.loads(run.stdout)
        check_parser_pin(name, record)
        target = MODELS / f"{name}.record.json"
        if options.write:
            target.write_text(
                json.dumps(record, indent=2, sort_keys=True, ensure_ascii=False) + "\n"
            )
        else:
            expected = json.loads(target.read_text())
            check_parser_pin(target.name, expected)
            if comparable(record) != comparable(expected):
                raise ValueError(f"{target.name} differs from fresh GNN output")
        print(f"{target.name} {record['source']['sha256']}")


if __name__ == "__main__":
    main()
