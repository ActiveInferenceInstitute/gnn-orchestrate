# Development

Use the [beacon walkthrough](README.md#run-the-demonstrations-from-source)
to install matching router and coordinator wheels into a fresh environment.
Keep that environment first on PATH. Check both executable paths before
interpreting cross-package results.

## Test the scheduler and adapters

Run on Linux from the checkout root. Repeat the installation and checks
with Python 3.15 after the 3.14 run.

```sh
command -v gnn-router
command -v gnn-orchestrate
PYTHON=python ./run.sh
python examples/acceptance/demonstrate.py all
```

Check the test summary for missing executables or skipped demonstrations.
The collaboration demonstration uses loopback HTTP and temporary credentials.
Use fresh databases for experiments. Preserve any existing run journal.

- Keep routing decisions in the router's versioned JSON process interface.
  The coordinator owns the [logical clock, snapshots, retries and persistence](docs/runtime.md).
- For scheduler changes, test a resumed delivery and replay against the frozen
  inputs. For adapter changes, cover repeat calls and uncertain external
  outcomes. An issued call can take effect before the journal records its
  result. Preserve operator reconciliation.
- For exports, check [structural traces and selected beliefs](docs/traces.md)
  separately. Keep raw journal data, tokens and reviewer details out of
  shareable fixtures.
- For model or reader changes, follow [GNN conformance](.github/GNN.md)
  and [compare regenerated records](examples/acceptance/README.md) against
  their pinned originals.
