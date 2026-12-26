# Scheduling and persistence

The coordinator accepts a frozen `gnn-workflow/v1` and requests `gnn-route-schedule/v1` from the configured router executable. A model record, its GNN file and the adapter's declared record must agree. JSON inputs reject duplicate fields, NaN, positive or negative infinity and exponents that overflow a finite float. The local database uses canonical JSON for stable call IDs, message IDs, digests and journal checksums.

Each `resume` operation evaluates a bounded logical clock. The next frontier is the earliest unprocessed tick followed by the earliest zero-delay rank. The emission index selects a particular run, model output and tick. Positive delays and acyclic same-tick routes mean that each destination's processed ticks increase monotonically. The coordinator submits all eligible destinations at a tick and rank to one router subprocess. The coordinator does this work outside the SQLite writer transaction. It checks the run revision before committing its staged calls, so cancellation and competing workers can make progress during the calculation.

Opening a baseline database adds indexes, derived schedules, revision bookkeeping and triggers. Existing runs, model snapshots, IDs, events, digests and leases keep their original representation. Back up the database using a consistent SQLite backup before deploying a new build. The test suite opens a saved SQL dump from the baseline commit, checks its prior checksum, and finishes the same outstanding task. Upgrade the coordinator and companion router together before resuming runs. Use one coordinator service per host-local SQLite database.

The package ships [workflow.schema.json](../src/gnn_orchestrate/schemas/workflow.schema.json) as a descriptive JSON Schema for the top-level `gnn-workflow/v1` shape and adapter kinds. It is documentation rather than an enforcement boundary; `snapshot` and the router checks above remain authoritative.

## Recover an unconfirmed delivery

Restart against the same database and use `resume RUN_ID`. Completed calls
and their deliveries are not repeated. `lease_seconds` controls ownership,
`expires_after` limits eligibility, and the adapter `timeout` must be
positive and no greater than 300 seconds for each invocation. Deadlines
and leases still apply after restart.

A reply can be truncated or invalid even after the operation took effect.
Automatic retries for external calls require `idempotent: true` and
remaining time and attempts (`max_attempts` defaults to two, including
the first call).
The retry uses the original call ID as its HTTP `Idempotency-Key`. Enable
this only when the worker actually deduplicates that key and can return
the original result. A local router failure, such as a runtime or plugin
receipt that conflicts with the frozen workflow, does not trigger another
worker request.

An unconfirmed call remains `uncertain` if it cannot be retried safely,
the deadline passes, or a later rejection cannot settle the first
attempt. Use `reconcile CALL_ID --outputs JSON` to record independently
verified outputs, or `reconcile CALL_ID --retry` only after confirming a
repeat is safe. `replay` and `trace` read the retained run without issuing
calls. Use the [structural trace](traces.md), not the operator's replay,
to share the delivery history without private journal payloads.

## Admission, batches and service scheduling

Admission stores the router package and plugin identities and verifies the topology digest from frozen model records and source digests. The schedule must name every participant with its exact longest zero-delay path rank. New snapshots retain this receipt. Running an older snapshot derives a current receipt while preserving its stored workflow and journal.

At each tick and rank the coordinator submits a single `gnn-route-batch/v1` request. It checks the result against the expected destinations, eligible source messages and route indices, original message digests, ordered evidence ancestry, input port type and shape, and each delivery checksum. It commits only after the whole batch passes and the SQLite revision still matches. Changing an admitted run's router or plugin identity prevents further dispatch. Keep the original wheels and enabled plugin set to resume that run.

The service sweeps up to four active runs concurrently in round-robin order, granting one coordinator step per sweep. The per-workflow `max_parallel` setting bounds adapter dispatches within a run. Interactive `resume` still advances the selected run until it waits or reaches a terminal state.

## Preserve field names on retry

Python callers must use string keys at every depth in a participant
specification, its inputs and the outputs sent to the journal. For example,
`{"y": [{"1": 3}]}` is valid JSON data. An integer key inside that list
would otherwise become the same text when the coordinator saves a reply.
The coordinator rejects that input before dispatch or recording. Correct
the key and retry an unexpired claim. A retry of a completed reply still
has to match the recorded JSON. Keep the existing journal when upgrading.
