# Running the routed beacon experiments

These three experiments exercise the installed router and coordinator on Linux. Each run uses a fresh SQLite database. The collaboration experiment starts two loopback HTTP servers and generates ephemeral human and worker tokens.

Install both local checkouts in one environment. These commands start in `gnn-orchestrate` and use a sibling checkout of `gnn-router`.

```sh
study=$(mktemp -d)
uv venv --python 3.14 "$study/env"
uv pip install --python "$study/env/bin/python" ../gnn-router .
export PATH="$study/env/bin:$PATH"
python examples/acceptance/demonstrate.py all --output "$study/beacon"
```

Choose a new output directory for each run. It contains the original model sources and records, workflows with relative model paths, the committed call journal in `runs.sqlite`, and `report.json`. Omit `--output` to discard the run after its checks. Use `models`, `evidence`, or `collaboration` in place of `all` to run one experiment.

For a replay and two independent exports from this same directory, follow
[Inspect a retained run](../../README.md#inspect-a-retained-run) in the
checkout guide. Keep the same shell so `study` points to this experiment.

## Two GNN models exchange state estimates

The microphone and lamp model the same binary hidden state. Both specify their own observation model. The microphone reports detection and the optical reader reports a lit lamp. Conditional on the hidden state, the two readings are independent.

| Stage | Inputs | Posterior over quiet, ringing |
| --- | --- | --- |
| Microphone, tick 0 | Prior `[0.5, 0.5]`, detection likelihood `[0.2, 0.8]` | `[0.2, 0.8]` |
| Optical reader, tick 1 | Microphone posterior, lit-lamp likelihood `[0.3, 0.6]` | `[0.06, 0.48] / 0.54 = [1/9, 8/9]` |
| Microphone, tick 2 | Returned optical posterior, no new reading | `[1/9, 8/9]` |

One delayed route sends the updated belief back to the microphone. The explicit two-tick limit ends the loop. The program also reverses the order of the states on one input and requires the router to reject that equal-sized but incompatible port.

The two source Markdown models and their complete model records live in `models/`. The records were produced with Generalized Notation Notation v6.0.0 at historical commit `574a43ed25670d52e1e6c0a8418ab25cb2f47041`, retained after the December 24 upstream history rewrite. The current `v6.0.0` tag and checkout commit is `fe5f9cc0d717e71e3855e0029843da4cc98ef3d4`, which has the same tree `8002c19e6672d933bc0dd0cedc7ea41077b86c10`; the records remain unchanged and tree-identical. Either the historical commit or the current tag checkout works, because the reader reports whichever tree-identical commit is installed. The upstream VCS-installed reader can independently verify both records.

```sh
python examples/acceptance/regenerate.py /path/to/pinned-gnn/bin/python
```

The command compares each complete JSON record with fresh parser output, including the source digest, tensor extraction, compliance, typecheck, and version, while accepting either tree-identical v6.0.0 commit. An intentional fixture update uses `--write`.

## Several messages reach one input

The evidence experiment routes separate likelihood and belief outputs. It checks pass-through delivery, ordered collection, a 3:1 mixture of beliefs, a Bayesian update under the declared conditional independence assumption, and an operator-supplied reducer selecting the more confident belief. It repeats the entire input batch in reverse arrival order and checks that its receipts match. Reusing the same evidence ID for both likelihoods must fail before delivery.

## A model, an LLM protocol, a reviewer, and a worker

A finite-discrete GNN update supplies the posterior to an OpenAI-compatible HTTP endpoint on loopback. The endpoint verifies the call shape and gives the reviewer a repeatable response. The coordinator exits while review is pending. After restart, a human bearer credential claims the task and responds over HTTP. A duplicate response yields one downstream delivery. A worker uses its own credential to claim and finish the approved task. Journal replay runs with the model service offline and retains exactly one provider request. Separate human tasks exercise cancellation and deadline expiry. This experiment qualifies the HTTP protocol and recovery behavior using a test endpoint.
