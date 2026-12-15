# Review a GNN structural trace with a pinned fixture

For an authorized local journal, export its selected run from the pinned
coordinator.

```sh
gnn-orchestrate --db runs.sqlite trace experiment-001 > trace.json
```

For a shareable validation, use the synthetic fixture from the pinned
visualizer checkout.

```sh
gnn-viz trace examples/beacon-trace.json --out build/beacon
```

Independently count four deliveries across three delivery ticks and discover
the contributor IDs from the raw delivery rows. Compare the offline table
and its reported input identity with the fixture bytes. A valid copy with
different content can yield a different input digest while keeping the same
tick and delivery counts. Save it in a separate directory. Try an invalid
trace schema in a third directory, check the CLI rejection, and exclude any
partial output from evidence.

## Inspect one delivery as an auditable record

Select a delivery from the original JSON by run and tick, then compare its destination and contributor IDs with the offline view. Include the source digest and delivery identity in the audit. If an alternative input preserves counts but changes one contributor, verify that the viewed row and input digest change as appropriate. Equal tick and delivery totals measure structure at coarse resolution. They cannot localize an attribution difference.
