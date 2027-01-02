# Changes

## 2027.1.1

Calendar version bump aligning `pyproject.toml`, `__version__`, `CITATION.cff`, `uv.lock`, and `.github/calendar-release.json` (`v2027.01.01`).

## 2026.12.16

The coordinator preserves response keys through journal serialization and rejects non-string keys at every depth before computing a digest. The [acceptance examples](examples/acceptance/demonstrate.py) use the matching Router release to check decisions, deliveries and replay.

## 2026.12.12

New runs freeze the router identity and schedule alongside the workflow. Independent destinations share one router process per frontier. The coordinator verifies the returned delivery checksums, route lineage and runtime before committing a batch. Operators can declare input attribution per output and export selected source-bound model beliefs for visualization. The service rotates through active runs. Historical journals retain their original identities. The package now uses calendar versions.
