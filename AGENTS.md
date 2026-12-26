# Development

Use the [beacon walkthrough](README.md#run-the-demonstrations-from-source)
to install matching router and coordinator wheels into a fresh environment.
Keep that environment first on PATH. Check both executable paths before
interpreting cross-package results.

## Qualify changes locally

Ordinary pull requests use the local gate on the exact candidate commit.
Include the commit SHA, Python versions, command results and any skips in
the pull request. Run from the Linux checkout root with Python 3.14, then
repeat the installation and checks with Python 3.15.

```sh
command -v gnn-router
command -v gnn-orchestrate
PYTHON=python ./run.sh
python examples/acceptance/demonstrate.py all
```

Check the test summary for missing executables or skipped demonstrations.
For changes to cross-package delivery, install both packages and require the
affected demonstrations to pass. The hosted `routed` CI job builds the
matching `gnn-router` v2026.12.16 tag, installs both wheels into a clean
environment, and runs `./run.sh` plus the acceptance demonstrations. The
demonstrations need no additional sibling package. Hosted checks can add
platform coverage.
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

## Read the Institute readiness results

The coordinator runs as a local command that calls external workers. A successful coordinator test leaves the external services subject to their own review.

The [readiness manifest](.aii/readiness.json) declares the Python library
tier because the package does not operate a persistent HTTP service.
Its baseline identifies the default commit examined before adoption.
Keep the local commands above as the project checks. Record the candidate
commit, interpreter, command, exit status, executed tests and skips together.
A missing hosted check stays missing in the Institute report. The manifest
grants no waivers and publishes no status.
