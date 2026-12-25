# Upstream GNN conformance

The two finite-discrete acceptance models come with upstream-generated JSON model records. Run the regeneration check in the acceptance guide when changing a model or the reader.

The canonical pin in `.github/gnn-pin.json` identifies Generalized Notation Notation v6.0.0 at `fe5f9cc0d717e71e3855e0029843da4cc98ef3d4`. From this repository, run the following command with the interpreter containing that upstream revision.

```sh
python -m gnn.importers check --repo . --require-pointer --typecheck --expected-tag v6.0.0 --expected-commit fe5f9cc0d717e71e3855e0029843da4cc98ef3d4 --json
```
