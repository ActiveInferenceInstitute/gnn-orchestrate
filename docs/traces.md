# Sharing a structural trace

Verify and export a finished or pending run on the coordinator host.

```sh
gnn-orchestrate --db runs.sqlite trace experiment-001 > trace.json
```

The `gnn-run-trace/v1` object includes the state, journal and workflow digests, each call's participant and tick, delivery endpoints, contributing sources and structural event sequence. Multiple sources appear in `deliveries[].sources`. A consumer can display feedback by grouping calls and deliveries at each tick.

Provider request bodies, prompts, model values, raw evidence IDs, actor identities, credentials and failure messages are omitted. Evidence and parent references are deterministic per-run hashes. Declared port names, participant names, run IDs and timestamps are visible. Share or alias these names with the intended audience in mind.

Use `replay` on the operator host for full retained evidence and responses. The exporter first verifies replay integrity, including compatibility with baseline journal receipts, then produces the reduced trace. See the [versioned schema](../src/gnn_orchestrate/schemas/trace.schema.json).

## Exporting selected model beliefs for visualization

Use explicit source ports to export labeled probabilities from a verified journal. Each publisher must be a completed GNN model call with matching frozen source bytes and model record. At least one publication is required for every selected port.

```sh
gnn-orchestrate --db runs.sqlite export-beliefs beacon-run \
  --port beacon.belief --port relay.belief > selected-beliefs.json
```

The producer checks every probability is a number in [0, 1] before it
sums the vector. Booleans, nonfinite values and out-of-range integers fail
the same validation. The absolute error in the sum may be at most `1e-9`.
Export preserves the accepted coordinates without rounding or repair.

The `gnn-belief-series/v2` document records the selected ports, run ID, workflow and journal digests, then samples ordered by logical tick and source. Every sample carries its publisher, source digest, state labels and probabilities. Concurrent publishers may share a tick and may declare different state alphabets. The optional `--include-inputs` flag also exports the action or observation index actually supplied to the model. Omitted inputs remain absent. Select only ports suitable for the intended audience. The separate `trace` command continues to return a payload-free view.
