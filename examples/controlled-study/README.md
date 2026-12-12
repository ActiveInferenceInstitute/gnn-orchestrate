# Reproduce a two-observation filtering experiment

This study compares the response to two different controls in a two-state model with three possible readings. Both branches observe reading 0, apply one control, and observe reading 2. The source and an exact rational reference come from the installed Models package.

The study reads the same model with the public GNN reader, checks its categorical interpretation, and exports a Mermaid diagram with its loss report. Orchestrate runs the first update and sends its posterior to two model participants through Router. The participants publish at the same tick on distinct, explicitly selected ports. Viz renders their observations, controls, and posteriors in an offline figure and CSV. PyMDP and RxInfer run the same two-step filters independently and are checked against the rational reference.

## Run the study

Use Linux and the Python 3.14 installation instructions for the tested release. Put the seven installed commands on PATH: `gnn-models`, `categorical-gnn`, `gnn-connector`, `gnn-router`, `gnn-orchestrate`, `gnn-execute`, and `gnn-viz`. Use the compatible installed core, PyMDP CPU environment, and Julia/RxInfer project specified by those releases. The commands may come from separate environments. Ordinary runs require no GitHub credentials, LLM account, or hosted runner.

```bash
python3 run.py --output study-output \
  --core-python /absolute/path/to/core/bin/python \
  --pymdp-python /absolute/path/to/pymdp/bin/python \
  --julia /absolute/path/to/julia \
  --julia-project /absolute/path/to/qualified-rxinfer-project
```

For exact-source qualification, add `--expected-core-version` and `--expected-core-commit` with the release manifest values and use a VCS installation that records the commit. Choose a fresh output directory for each run. The program stops on a missing component, failed native execution, mismatched model identity, or an unexpected posterior. It retains the available evidence if a component fails.

## Read the result

| Stage | State 0 probability | State 1 probability |
| --- | --- | --- |
| First reading, before control | 2/3 | 1/3 |
| Second reading, after control 0 | 11/39 | 28/39 |
| Second reading, after control 1 | 11/144 | 133/144 |

Open `beliefs-view/index.html` for the figure or read its CSV with a screen reader or data analysis tool. `result.json` identifies the model and reference bytes, the verified coordinator journal, and each of the four native receipts. `trace.json` gives structural events and deliveries. `beliefs.json` discloses the three selected ports and their action and observation indices. `loss.json` records which features the diagram does not retain. The study also checks the reader identity reported by Connector and the digest of each emitted diagram artifact. Native verification uses an absolute probability tolerance of 1e-8.

The catalog record retains its original reader provenance. The fresh core record drives all three routed participants. It is stored separately and compared on the source hash, compliance, extraction status, likelihood, transition, and prior. The paper's filtering experiment concerns this finite model and these two observed readings.
