# Documentation

- [Runtime and upgrades](runtime.md) explains logical time, fault handling and the SQLite transaction boundary.
- [Participants](participants.md) shows GNN, program, HTTP, LLM and authenticated review configurations.
- [Trace interchange](traces.md) describes the payload-free view for visualization and sharing.
- [Methods paper and retained measurements](manuscript/README.md) links the experiments to their scientific and engineering claims.
- [Runnable demonstrations](../examples/acceptance/README.md) reproduce filtering, fusion, review and replay.

[Graphical abstracts and source data](graphical-abstracts.md) · [Rebuild the paper](manuscript/README.md#publication)

## Did resuming the run change a delivery?

Use the [orchestration method](manuscript/01_method.md) to distinguish when evidence
was produced from when it was delivered. Compare the uninterrupted and resumed
[execution traces](manuscript/02_results.md) by logical tick, sender and payload. Check
for omitted or repeated deliveries across the pause.
