# Durable orchestration of routed GNN agents

**Preprint** · [DOI 10.5281/zenodo.25644666](https://doi.org/10.5281/zenodo.25644666)

The manuscript describes coordination of finite-discrete GNN models, human decisions and external participants. Its sources include two original notation files, a legacy waiting-run fixture and instrumented measurements.

[Read the five visual pages](../graphical-abstracts.md) · [Configuration](config.yaml) · [References](references.bib)

## Chapters

[Abstract](00_abstract.md) · [Model identity and the semantics of a scheduled call](01_method.md) · [Qualification on model pairs, evidence mixtures and review tasks](02_results.md) · [Recovery, observability and limits of the evidence](03_reproducibility.md)

## Publication

From this repository use a checkout of [GNN core at 2a464a6c](https://github.com/ActiveInferenceInstitute/Generalized_Notation_Notation/tree/2a464a6c794cbd923497dcdfbdb3263a9961ea11) as `CORE`. The [build guide](https://github.com/ActiveInferenceInstitute/Generalized_Notation_Notation/blob/2a464a6c794cbd923497dcdfbdb3263a9961ea11/docs/development/research_papers.md#native-pdf-and-offline-html) covers the required fonts, Pandoc, librsvg, XeLaTeX and the locked [docxology/template checkout](https://github.com/docxology/template/tree/c8f4a979978f103d7ab4631b6fc8a38dee36a34f). Export both `CORE` and `TEMPLATE_ROOT` as absolute paths.

```sh
PY="$TEMPLATE_ROOT/.venv/bin/python"
PYTHONPATH="$CORE/scripts" "$PY" scripts/illustrate.py --check
"$PY" "$CORE/scripts/research_paper.py" check --repo .
"$PY" "$CORE/scripts/research_paper.py" build --repo . --out build/paper
```

Open `build/paper/paper.pdf` and `build/paper/index.html` offline. Verify the cover, the four captioned illustrations, contents and body in sequence in the PDF. The HTML includes the same five images. Compare the recorded inputs, template revision and output digests in `build/paper/manifest.json` when sharing the files.

## Reproduce the evidence

Follow the [installed-wheel setup](../../README.md) first. Run the three acceptance demonstrations to a new directory. The report records the two-model posterior sequence, evidence reducer outputs, and the number of provider and worker calls. The reviewer is authenticated and exercised by a scripted client. Its provider is a loopback HTTP fixture.

```sh
python examples/acceptance/demonstrate.py all --output /tmp/gnn-coordinator-run
python scripts/benchmark_frontier.py --output /tmp/frontier.json
python -m profiling.sampling run -d 1 -r 1000 --mode wall --collapsed -o /tmp/frontier.stacks scripts/benchmark_frontier.py --counts 8192 --repeats 150
```

The optional sampling command requires CPython 3.15. It samples a longer benchmark workload for one second. The retained [measurement](evidence/frontier-measurement.json) uses one warm-up and fifteen unprofiled alternating repetitions for each ledger size. The [profile summary](evidence/profile.json) records the sampled function counts and unresolved samples. Regenerate the figure with `python scripts/plot_frontier.py` in an environment containing Matplotlib. Absolute time varies across systems.
