"""Derive time, fusion, replay and indexed selection figures from acceptance evidence."""

import argparse
import json
import re
from fractions import Fraction as F
from math import isclose, log10
from pathlib import Path

from research_graphics import (
    GOLD,
    INK,
    MINT,
    MUTED,
    RUST,
    TEAL,
    WHITE,
    publish,
)
from research_graphics import (
    Plate as SourcePlate,
)

PAPER = Path(__file__).resolve().parents[1] / "docs" / "manuscript"


# Match the publisher's named inks without changing the shared graphics module.
# Keep enough contrast for both white bar labels and dark cover backgrounds.
_PRINT = {
    "#506579": "#555555",
    "#10283D": "#141414",
    "#41576B": "#505050",
    "#F1F5F5": "#f8f8f8",
    "#FFFFFF": "#ffffff",
    "#BACCD3": "#bcbcbc",
    "#087564": "#292929",
    "#FFBC62": "#ffffff",
    "#61E1CA": "#bdbdbd",
    "#3962BA": "#333333",
    "#A3411D": "#676767",
}


class Plate(SourcePlate):
    """Use neutral inks and fail on an unreviewed publisher palette."""

    def svg(self):
        return re.sub(
            r"#[a-fA-F0-9]{6}\b",
            lambda mark: _PRINT[mark[0].upper()],
            super().svg(),
        )


def plate(title, n):
    return Plate(
        "GNN Orchestrate    /    Logical time", title, n, accent=RUST, light=GOLD
    )


def draw(run, timings, profile):
    model = run["models"]
    ringing = model["ringing_probabilities"]
    odds = [F(4), F(4) * 2, F(4) * 2]
    if model["terminal_tick"] != 2 or not all(
        isclose(x, y / (1 + y)) for x, y in zip(ringing, odds, strict=True)
    ):
        raise ValueError("Ringing sequence differs from the beacon and relay updates")
    pages = {}
    p = pages["cover"] = plate("A belief returns", 0)
    for i, prob in enumerate(ringing):
        x = 195 + 305 * i
        frac = F(prob).limit_denominator()
        p.text(x, 245, f"TICK  {i}", 26, WHITE, bold=True, center=True)
        for j in range(90):
            # Ninety marks encode fifths and ninths exactly.
            y = 779 - (j // 9) * 51
            p.dot(
                x - 108 + 27 * (j % 9),
                y,
                10,
                GOLD if j < round(prob * 90) else "#506579",
            )
        p.text(x, 880, str(frac), 52, GOLD, bold=True, center=True)
    p.text(
        50,
        975,
        "Each white dot carries 1/90 of the ringing probability scale.",
        27,
        WHITE,
    )
    p.text(50, 1019, "Beacon to relay and back through delayed feedback.", 27, MINT)

    p = pages["time"] = plate("From observation to feedback", 1)
    for i, (label, short) in enumerate(
        zip(
            ("Beacon", "Relay", "Feedback"),
            ("Microphone", "Lamp", "No new reading"),
            strict=True,
        )
    ):
        x = 188 + 311 * i
        p.text(x, 261, label, 32, INK, bold=True, center=True)
        p.text(x, 319, short, 26, MUTED, center=True)
        if i:
            p.line(x - 214, 482, x - 105, 482, RUST, 6)
            p.line(x - 122, 465, x - 105, 482, RUST, 6)
            p.line(x - 122, 499, x - 105, 482, RUST, 6)
        p.dot(x, 482, 102, INK)
        p.text(x, 503, f"{odds[i]} : 1", 45, GOLD, bold=True, center=True)
        p.text(x, 663, f"Tick {i}", 28, RUST, bold=True, center=True)
    p.line(50, 739, 950, 739)
    p.text(50, 812, "Ringing odds   =   prior odds × likelihood ratio", 32, bold=True)
    p.note(
        "The relay doubles the incoming odds.",
        f"The feedback step keeps the posterior. The run logs {model['deliveries']} deliveries.",
    )

    p = pages["fusion"] = plate("Pool estimates or fuse data?", 2)
    evidence = run["evidence"]
    pooled = (3 * F(4, 5) + F(2, 3)) / 4
    bayes = F(8, 9)
    for key, expected in [("mixture", pooled), ("bayes", bayes)]:
        if not isclose(evidence[key][1], expected):
            raise ValueError("Reducer measurement changed")
    p.text(50, 238, "QUIET   /   LEFT", 24, RUST, bold=True)
    p.text(950, 238, "RINGING   /   RIGHT", 24, MUTED, bold=True, end=True)
    p.pair(335, "Microphone belief", F(1, 5), left="1/5", right="4/5")
    p.pair(480, "Lamp belief", F(1, 3), left="1/3", right="2/3")
    p.line(50, 581, 950, 581)
    p.pair(661, "Weighted pool", 1 - pooled, left=str(1 - pooled), right=str(pooled))
    p.pair(
        805,
        "Conditionally independent readings",
        1 - bayes,
        left=str(1 - bayes),
        right=str(bayes),
    )
    p.note(
        "The microphone carries triple weight in the pool.",
        "Uniform prior with likelihoods (0.2, 0.8) and (0.3, 0.6).",
    )

    p = pages["effects"] = plate("What the journal records", 3)
    collab = run["collaboration"]
    for i, (key, label) in enumerate(
        [
            ("calls", "Calls"),
            ("deliveries", "Deliveries"),
            ("provider_requests", "Provider requests"),
        ]
    ):
        y = 275 + 130 * i
        p.text(50, y, label, 31, bold=True)
        for j in range(collab[key]):
            p.rect(492 + 88 * j, y - 42, 65, 54, TEAL if i < 2 else RUST, 6)
        p.text(950, y, collab[key], 45, INK, bold=True, end=True)
    p.line(50, 606, 950, 606)
    for i, (key, label) in enumerate(
        [
            ("terminal_state", "Scripted review run"),
            ("cancelled_run", "Cancellation control"),
            ("expired_task", "Deadline control"),
        ]
    ):
        y = 684 + i * 81
        p.text(50, y, label, 30)
        p.text(950, y, collab[key].upper(), 26, RUST, end=True, bold=True)
    p.note(
        "The provider is a loopback fixture.",
        "A remote effect can remain uncertain after a crash.",
    )

    p = pages["frontier"] = plate("Finding one pending input", 4)
    rows = timings["experiments"]
    p.text(50, 235, "MEDIAN MILLISECONDS    /    LOG SCALE", 24, MUTED, bold=True)
    for i, number in enumerate((0.01, 0.1, 1, 10, 100)):
        x = 244 + 162 * i
        p.text(x, 319, number, 25, MUTED, center=True)
        p.line(x, 340, x, 779)
    for i, row in enumerate(rows):
        if row["selected"] != 1 or row["repeats"] != 15:
            raise ValueError("Selection or sampling design has changed")
        y = 404 + i * 154
        p.text(50, y + 10, f"{row['emissions']:,}", 31, INK, bold=True)
        low, high = (row["median_ms"][k] for k in ["indexed_ms", "full_scan_ms"])
        x1, x2 = (244 + (log10(v) + 2) * 162 for v in (low, high))
        p.line(x1, y, x2, y, INK, 4)
        p.dot(x1, y, 15, TEAL)
        p.dot(x2, y, 15, RUST)
        p.text(x1, y + 52, f"{low:.3f}", 26, TEAL, bold=True, center=True)
        p.text(x2, y - 30, f"{high:.3f}", 26, RUST, bold=True, center=True)
    p.text(50, 854, "Emissions", 25, MUTED)
    p.text(286, 854, "Indexed lookup", 26, TEAL, bold=True)
    p.text(645, 854, "Full scan", 26, RUST, bold=True)
    unmapped = profile["requested_samples"] - profile["resolved_samples"]
    p.note(
        "Fifteen trials per ledger size on one Linux host.",
        f"Separate wall profile     {unmapped} of {profile['requested_samples']:,} samples unresolved.",
    )
    return pages


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    data = [
        json.loads((PAPER / "evidence" / f).read_text())
        for f in ("acceptance.json", "frontier-measurement.json", "profile.json")
    ]
    publish(PAPER / "figures", draw(*data), args.check)
