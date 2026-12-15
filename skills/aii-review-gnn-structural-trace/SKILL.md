---
name: aii-review-gnn-structural-trace
description: "Inspect a GNN coordinator's structural trace and cross-check offline delivery lineage and report metadata before sharing scope-limited provenance."
---


# Review a GNN structural trace

Use this when a local coordinator’s structural event sequence or one of its offline reports needs review. Structural exports can expose participant labels, times, or correlation identifiers. Inspect those fields before sharing and default to the public synthetic fixture for distribution.

## Procedure

1. Establish the selected run, workflow revision, and journal identity. Export from an authenticated retained journal or use the checked public fixture; distinguish their origins.
2. Extract delivery ticks, recipients, contributor identifiers and digests directly from the trace. Check totals and chronology independently before using visual summaries.
3. Render the trace in a fresh directory offline. Compare the report with the raw delivery records and verify each available input and artifact digest against actual bytes.
4. Keep the report scoped to the observed structure. Test a changed input with its own reconstructed identity and a schema-rejected copy. Record how both affect the report or its validation.

## Boundary

Missing journal identity or unreadable input leaves that lineage claim unresolved. Structural lineage does not establish that a payload, prediction, or inference result is scientifically correct.

## First check

Use the [beacon fixture](references/structural-deliveries.md). Return the exact input digest, four delivery records and three delivery ticks. If two traces have the same counts, compare the selected event and its contributor IDs before concluding they describe the same lineage. A missing contributor identifier leaves that event's attribution unresolved even if the visual summary renders.

## Inputs

- Pinned coordinator and local journal or public synthetic trace
- Pinned offline trace visualizer and a fresh output directory

## Expected outputs

- Trace summary by tick and delivery plus contributor and digest checks
- Scoped report and sharing decision for exposed metadata

## Sources

- <https://github.com/ActiveInferenceInstitute/gnn-orchestrate/blob/a47a2122231acc94d408333b28c2e6503c7bace2/docs/traces.md>
- <https://github.com/ActiveInferenceInstitute/gnn-viz/blob/e751f89d80c50beb675455053b910375d66f1868/README.md>
