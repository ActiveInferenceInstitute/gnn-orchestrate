"""Regenerate or verify model records using the VCS-installed upstream GNN v6.0.0 interpreter."""

import argparse
import json
import subprocess
from pathlib import Path

from fixtures import GNN_COMMIT, MODELS, READINGS


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "python", type=Path, help="Path to a Python with pinned GNN installed"
    )
    parser.add_argument(
        "--write", action="store_true", help="Replace the recorded JSON"
    )
    options = parser.parse_args()
    for name in READINGS:
        path = MODELS / f"{name}.gnn.md"
        run = subprocess.run(
            [options.python, "-m", "gnn.model_record", path, "--compact"],
            check=True,
            stdout=subprocess.PIPE,
            text=True,
        )
        record = json.loads(run.stdout)
        if (
            record["gnn"] != {"version": "6.0.0", "commit": GNN_COMMIT}
            or not record["compliant"]
            or record["extraction_errors"]
        ):
            raise ValueError(f"{name} failed its parser pin or compliance check")
        target = MODELS / f"{name}.record.json"
        if options.write:
            target.write_text(
                json.dumps(record, indent=2, sort_keys=True, ensure_ascii=False) + "\n"
            )
        elif record != json.loads(target.read_text()):
            raise ValueError(f"{target.name} differs from fresh GNN output")
        print(f"{target.name} {record['source']['sha256']}")


if __name__ == "__main__":
    main()
