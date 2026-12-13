"""Render the paper figure from the retained frontier measurement with Matplotlib."""

import json
from pathlib import Path

import matplotlib.pyplot as plt

paper = Path(__file__).resolve().parents[1] / "docs" / "manuscript"
data = json.loads((paper / "evidence/frontier-measurement.json").read_text())[
    "experiments"
]
fig, ax = plt.subplots(figsize=(7.2, 3.8), layout="constrained")
for name, label, color, marker in [
    ("full_scan_ms", "Full ledger scan", "#646464", "o"),
    ("indexed_ms", "Indexed selection", "#131313", "s"),
]:
    ax.plot(
        [x["emissions"] for x in data],
        [x["median_ms"][name] for x in data],
        marker=marker,
        color=color,
        linewidth=2,
        label=label,
    )
ax.set(
    xscale="log",
    yscale="log",
    xlabel="Stored emissions",
    ylabel="Median selection time (ms)",
)
ax.set_xticks([x["emissions"] for x in data], [f"{x['emissions']:,}" for x in data])
ax.grid(axis="y", alpha=0.22)
ax.legend(frameon=False)
fig.savefig(paper / "figures/frontier.png", dpi=170)
