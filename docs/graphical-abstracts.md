# From delayed feedback to a durable run

[Cover image](manuscript/figures/cover.svg) · [Manuscript](manuscript/README.md) · [Documentation](README.md)

The three columns on the cover are successive ticks. Ninety equal dots represent both fifths and ninths exactly.

| PDF page | Illustration | How to read it |
| --- | --- | --- |
| 2 | [Delayed feedback](manuscript/figures/time.svg) | A microphone updates uniform odds to 4 to 1. The relay multiplies the odds by two. Feedback carries this posterior forward without another observation. |
| 3 | [Fusion rules](manuscript/figures/fusion.svg) | The linear pool combines normalized beliefs with weights 3 and 1. Joint conditioning multiplies the microphone and lamp likelihoods with a uniform prior. |
| 4 | [Effect boundaries](manuscript/figures/effects.svg) | Four calls include one loopback provider request. The cancellation and expiry controls use separate runs. |
| 5 | [Index selection](manuscript/figures/frontier.svg) | Each line compares two medians in milliseconds for a fixed ledger size. Equal horizontal distances on the logarithmic axis indicate equal ratios. |

## Check the interpretation

Read the [acceptance record](manuscript/evidence/acceptance.json) beside the [executable demonstrations](../examples/acceptance/demonstrate.py). The [benchmark](manuscript/evidence/frontier-measurement.json) measures a single pending emission. The [wall profile](manuscript/evidence/profile.json) sampled a separate run. Unresolved samples have no attribution.

The [runtime contract](runtime.md) defines which calls can be retried, the [participant guide](participants.md) covers claims and adapters and the [trace guide](traces.md) defines the public view. A locally recorded result alone cannot establish whether a remote service handled a request once.

## Rebuild the opening sequence

Use the [publication instructions](manuscript/README.md#publication) to select the renderer. From the repository root, remove the `--check` flag below to regenerate all five SVGs after reviewing a deliberate measurement change.

```sh
PYTHONPATH="$CORE/scripts" python3 scripts/illustrate.py --check
```

The [generator](../scripts/illustrate.py) reads retained inputs. The byte check detects stale art. Reproducing the underlying experiments is a separate step.
