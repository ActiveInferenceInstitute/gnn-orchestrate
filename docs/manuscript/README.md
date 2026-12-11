# Durable orchestration of routed GNN agents

The manuscript describes coordination of finite-discrete GNN models, human decisions and external participants. Its sources include two original notation files, a legacy waiting-run fixture and instrumented measurements.

Use the public Generalized Notation Notation research-paper toolchain to check the bibliography, figures and evidence manifest, then build HTML and PDF editions. From this checkout with a local copy of the toolchain:

```sh
python "$GNN_CORE/scripts/research_paper.py" check --repo .
python "$GNN_CORE/scripts/research_paper.py" build --repo . --out /tmp/gnn-orchestrate-paper
```

## Reproduce the evidence

Follow the [installed-wheel setup](../../README.md) first. Run the three acceptance demonstrations to a new directory. The report records the two-model posterior sequence, evidence reducer outputs, and the number of provider and worker calls. The reviewer is authenticated and exercised by a scripted client. Its provider is a loopback HTTP fixture.

```sh
python examples/acceptance/demonstrate.py all --output /tmp/gnn-coordinator-run
python scripts/benchmark_frontier.py --output /tmp/frontier.json
python -m profiling.sampling run -d 1 -r 1000 --mode wall --collapsed -o /tmp/frontier.stacks scripts/benchmark_frontier.py --counts 8192 --repeats 150
```

The optional sampling command requires CPython 3.15. It samples a longer benchmark workload for one second. The retained [measurement](evidence/frontier-measurement.json) uses one warm-up and fifteen unprofiled alternating repetitions for each ledger size. The [profile summary](evidence/profile.json) records the sampled function counts and unresolved samples. Regenerate the figure with `python scripts/plot_frontier.py` in an environment containing Matplotlib. Absolute time varies across systems.
