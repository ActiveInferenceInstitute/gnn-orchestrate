# Follow one catalog model through eight GNN projects

Install the seven satellite console commands in their supported Linux environments and put their executable directories on PATH. Use a separate Python environment for the pinned public GNN reader and another for PyMDP. Connector uses the same explicitly selected public reader for its conversion.

```sh
python study.py run --out ./first-study \
  --chain /path/to/gnn-categorical/docs/examples/likelihood-chain.json \
  --core-python /path/to/gnn-reader/bin/python --native-python /path/to/pymdp/bin/python
```

The program verifies the live reader's extraction against the cataloged bistable model, then routes its identity to three local participants. Connector exports a diagram and records conversion loss. Categorical checks a two-model predictive chain ending in those same source bytes. Execute calls PyMDP to condition the selected model on observation zero. A fourth participant collects the results. The two probability vectors answer different questions. A final replay checks the recorded run before Viz renders the topology and trace as offline views and CSV tables. An explicit third view reads the native posterior receipt and keeps its state indices separate from the metadata-only trace.

Open `trace-view/index.html`, `topology-view/index.html`, and `belief-view/index.html`. The top-level `study.json` identifies the scientific outputs, call and delivery counts, and file digests. The worker tool paths, database and versioned public trace are kept separately. Use a new output directory for each run.

To audit an existing study without installing any of the scientific packages, run `python verify.py ./first-study`. It rehashes the manifest, matches rendered CSV probabilities against the native posterior, and compares delivery IDs and counts with the recorded coordinator trace. The conversion loss codes identify information relegated to the diagram's accompanying sidecar.
