# Development

The runtime uses Python 3.14 or newer and SQLite. Keep routing semantics in gnn-router. Call its versioned JSON process interface to validate and deliver messages. Run the Linux tests with `./run.sh`, and place the built router and coordinator on PATH for end-to-end qualification. Preserve run snapshots, event integrity, idempotency and operator-visible uncertainty during changes to the scheduler or adapters.

The [GNN conformance guide](.github/GNN.md) identifies the scientific reader, pinned revision and local importer check.
