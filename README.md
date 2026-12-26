# gnn-orchestrate

**Cite v2026.12.16** · [Version DOI 10.5281/zenodo.25308249](https://doi.org/10.5281/zenodo.25308249) · [All versions](https://doi.org/10.5281/zenodo.25308248) · [Source and Python packages](https://github.com/ActiveInferenceInstitute/gnn-orchestrate/releases/tag/v2026.12.16)
**Preprint** · [DOI 10.5281/zenodo.25662397](https://doi.org/10.5281/zenodo.25662397) · [Methods manuscript](docs/manuscript/README.md)

Run a network of Generalized Notation Notation models, local programs, HTTP workers, LLMs, and human reviewers from one Linux coordinator. SQLite retains the workflow, model artifacts, calls, deliveries and evidence journal between processes. The coordinator calls the separately installed `gnn-router` executable to validate and route typed messages.

[Run the beacon experiment](#run-the-demonstrations-from-source) · [Inspect a retained run](#inspect-a-retained-run) · [Recover a waiting task](#operate-the-coordinator)

The smallest experiment follows one belief through two sensors and back
to the first sensor. It runs locally without a hosted model or API token.
The [router](https://github.com/ActiveInferenceInstitute/gnn-router)
handles each delivery. This package schedules calls and preserves the journal.

## Install a release

Use Python 3.14 or 3.15 on Linux and an authenticated GitHub CLI with
access to [Orchestrate releases](https://github.com/ActiveInferenceInstitute/gnn-orchestrate/releases)
and [Router releases](https://github.com/ActiveInferenceInstitute/gnn-router/releases).
Select an Orchestrate release tag with a matching Router release. Put the
same environment's executables on PATH so Orchestrate can find Router.
The source walkthrough below is available before the first release.

```sh
repo=ActiveInferenceInstitute/gnn-orchestrate
tag="$(gh release view --repo "$repo" --json tagName --jq .tagName)"
downloads="$(mktemp -d)"
gh release download "$tag" --repo "$repo" --pattern 'gnn_orchestrate-*-py3-none-any.whl' --dir "$downloads"
gh release download "$tag" --repo ActiveInferenceInstitute/gnn-router \
  --pattern 'gnn_router-*-py3-none-any.whl' --dir "$downloads"
uv venv --python 3.14 .venv
uv pip install --no-index --python .venv/bin/python "$downloads"/*.whl
export PATH="$PWD/.venv/bin:$PATH"
```

## Run the demonstrations from source

Build this project and the matching `gnn-router` 2026.12.16 checkout on Linux using Python 3.14 or 3.15. Install the wheels together into a clean virtual environment. Point `GNN_ROUTER_BIN` to the installed router if its executable is outside your PATH. The coordinator package itself uses the Python standard library.

```sh
study=$(mktemp -d)
uv build --wheel ../gnn-router --out-dir "$study/wheels"
uv build --wheel . --out-dir "$study/wheels"
uv venv --python 3.14 "$study/env"
uv pip install --no-index --python "$study/env/bin/python" "$study"/wheels/*.whl
export PATH="$study/env/bin:$PATH"
python examples/acceptance/demonstrate.py models --output "$study/beacon"
```

This walkthrough builds both distributions from source checkouts and installs the local wheels. See the [documentation guide](docs/README.md) for runtime architecture, human and machine adapters, the methods paper and operational traces.

To exercise all three demonstrations, replace `models` with `all` and supply a new output directory. This adds evidence aggregation, a loopback LLM protocol fixture, human review and an authenticated worker. See the [acceptance demonstrations](examples/acceptance/) and [Connector and Categorical research-tool adapters](examples/research-tools/README.md).

For a two-observation experiment reproduced by both PyMDP and RxInfer, run the [controlled filtering study](examples/controlled-study/README.md). It includes the categorical analysis, diagram and loss report, journal-verified beliefs, and an offline figure.

## Inspect a retained run

Continue in the same shell. The microphone first reports probabilities
`[0.2, 0.8]` for quiet and ringing. Combining the lamp reading with that
posterior gives `[1/9, 8/9]` at the relay. The microphone receives it one
tick later without a new observation.

```sh
db="$study/beacon/runs.sqlite"
gnn-orchestrate --db "$db" replay beacon-run
gnn-orchestrate --db "$db" trace beacon-run > "$study/trace.json"
gnn-orchestrate --db "$db" export-beliefs beacon-run \
  --port beacon.belief --port relay.belief > "$study/beliefs.json"
```

Count three calls and four deliveries in the trace. Two deliveries reach
the relay at tick one. Only the separate belief export discloses the
selected probabilities. Use [gnn-viz](https://github.com/ActiveInferenceInstitute/gnn-viz)
to render either artifact. Review [what the trace contains](docs/traces.md)
before sharing it. Keep the SQLite database under operator control.

## Describe and run a workflow

For your own experiment, replace `workflow.json` below with a trusted workflow file. A workflow uses `gnn-workflow/v1`. Supply an inline topology or its path, a map of destination participant IDs to adapter configurations, and initial outbound messages. An initial source needs only a declared output port. Relative topology model paths resolve against the topology file. GNN adapter model paths resolve against the workflow file. The coordinator freezes their contents and verifies that a model-bound adapter uses the matching record. Operator-managed programs, model services and extensions are separate deployment inputs.

```sh
gnn-orchestrate validate workflow.json
gnn-orchestrate --db runs.sqlite run workflow.json --id experiment-001
gnn-orchestrate --db runs.sqlite status experiment-001
gnn-orchestrate --db runs.sqlite replay experiment-001
gnn-orchestrate --db runs.sqlite trace experiment-001 > trace.json
```

Independent calls at the same logical tick and dependency level may run concurrently. The default concurrency is four. Set workflow `max_parallel` between 1 and 32. All paths to one participant at a tick are collected before it runs. Delayed edges support feedback, and `max_ticks` bounds a run. A port that intentionally receives several pass-through messages supplies their ordered payloads to the participant. Every delivery retains its envelope and route provenance.

## Operate the coordinator

`serve` exposes an authenticated participant inbox and API and periodically advances active runs. The CLI can operate the same database on the coordinator host. The browser inbox and worker API require configured role-specific tokens. See [participant setup](docs/participants.md).

```sh
gnn-orchestrate --db runs.sqlite serve --host 127.0.0.1 --port 8080
gnn-orchestrate --db runs.sqlite tasks --role human --actor reviewer
gnn-orchestrate --db runs.sqlite claim CALL_ID --role human --actor reviewer
gnn-orchestrate --db runs.sqlite respond CALL_ID --role human --actor reviewer --outputs '{"decision":"approved"}'
gnn-orchestrate --db runs.sqlite resume experiment-001
```

A task can carry `assigned_to`, an `expires_after` duration in seconds, a question, and a consequence. A claim grants the actor a lease. Repeating an active claim extends it. The coordinator accepts one result per claimed task. Repeating the same completed response is idempotent. `reject` and expiration record a failed run. `cancel RUN_ID` cancels future deliveries and ignores late responses to dispatched calls. An already issued external request may still have taken effect.

Calls use stable IDs across retries. For a worker or service whose operation is idempotent, declare `idempotent: true` and optionally set `max_attempts`. An external call whose outcome is uncertain waits for operator reconciliation. Use retained provider evidence with `reconcile CALL_ID --outputs JSON`, or deliberately retry with `reconcile CALL_ID --retry`. While the service is offline, elapsed deadlines and leases are applied when the run next resumes.

`replay` verifies the frozen workflow digest, chained journal checksums, call inputs, recorded outputs, deliveries and emitted envelopes. It reconstructs results without contacting any participant. The checksums detect storage inconsistencies. Keep a separately retained journal digest or backup when an independently attested record is needed.

## Qualify a change

Use the [local qualification procedure](AGENTS.md#qualify-changes-locally)
before merging ordinary changes. The gate runs process-boundary tests,
loopback HTTP checks and the human-task lifecycle. Install the router and
coordinator to exercise the cross-package demonstrations.

The software is licensed under Apache-2.0.

See [trace and belief exports](docs/traces.md) to publish labeled probabilities from selected model outputs. [Changes](CHANGELOG.md) and [citation metadata](CITATION.cff) accompany the calendar-versioned distributions.

[Contributing](https://github.com/ActiveInferenceInstitute/.github/blob/main/CONTRIBUTING.md) · [Security policy](https://github.com/ActiveInferenceInstitute/.github/blob/main/SECURITY.md)

## Active Inference Skills

See the [repository skill bundle](skills/README.md) for portable procedures, their source revisions, and installation instructions.
