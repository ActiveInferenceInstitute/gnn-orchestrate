# Sharing a structural trace

Verify and export a finished or pending run on the coordinator host.

```sh
gnn-orchestrate --db runs.sqlite trace experiment-001 > trace.json
```

The `gnn-run-trace/v1` object includes the state, journal and workflow digests, each call's participant and tick, delivery endpoints, contributing sources and structural event sequence. Multiple sources appear in `deliveries[].sources`. A consumer can display feedback by grouping calls and deliveries at each tick.

Provider request bodies, prompts, model values, raw evidence IDs, actor identities, credentials and failure messages are omitted. Evidence and parent references are deterministic per-run hashes. Declared port names, participant names, run IDs and timestamps are visible. Share or alias these names with the intended audience in mind.

Use `replay` on the operator host for full retained evidence and responses. The exporter first verifies replay integrity, including compatibility with baseline journal receipts, then produces the reduced trace. See the [versioned schema](../src/gnn_orchestrate/schemas/trace.schema.json).
