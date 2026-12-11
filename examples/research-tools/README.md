# Collect evidence from all four GNN research tools

This example routes one study request to two installed command-line tools. Connector returns the manifest digest and its complete import admission for a selected format. Categorical evaluates a labeled chain of GNN likelihood models using exact rational arithmetic. A third participant writes both findings into one run receipt. The admission applies to the named format and direction. The numerical claim applies to the particular model bytes in the supplied chain.

Install Router and Orchestrate into a Linux environment. Install Connector and Categorical in their supported environments and expose their console scripts on PATH, or pass absolute paths with `--connector-cli` and `--categorical-cli`. Use Categorical's checked-in sample chain, which resolves its models relative to its own directory.

```sh
python examples/research-tools/qualify.py run --db study.sqlite \
  --chain ../gnn-categorical/docs/examples/likelihood-chain.json
```

Read `report.capability.admission` for the outcome and its checks, reasons and resource estimate. Read `report.composition` for the model hashes, label order, direct and staged predictions, and claim status. The orchestrator records the workflow, routed messages and calls in the specified database. Run `gnn-orchestrate --db study.sqlite replay RUN_ID` to read the retained evidence without calling either tool again.
