# Upstream GNN conformance

The two finite-discrete acceptance models come with upstream-generated JSON model records. Run the regeneration check in the acceptance guide when changing a model or the reader.

The canonical pin in `.github/gnn-pin.json` identifies Generalized Notation Notation v6.0.0 at `fe5f9cc0d717e71e3855e0029843da4cc98ef3d4`, the current commit for tag `v6.0.0`. The bundled acceptance records retain the historical commit `574a43ed25670d52e1e6c0a8418ab25cb2f47041` recorded before the upstream history rewrite on December 24. Both commits have tree `8002c19e6672d933bc0dd0cedc7ea41077b86c10`, so the records are unchanged and tree-identical. Use `fe5f9cc0d717e71e3855e0029843da4cc98ef3d4` when checking the current tag or checkout, and keep the historical identifier in the bundled records rather than rewriting them solely to change the commit field.

From this repository, run the following command with the interpreter containing that upstream revision.

```sh
python -m gnn.importers check --repo . --require-pointer --typecheck --expected-tag v6.0.0 --expected-commit fe5f9cc0d717e71e3855e0029843da4cc98ef3d4 --json
```
