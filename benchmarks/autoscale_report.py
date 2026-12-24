"""Validate all collected trials and render ready-worker and backlog timelines."""

import csv
from statistics import median

from benchmarks.autoscale import ROOT, WINDOW, arrivals

LABELS = {
    "small": "Two fixed",
    "large": "Six fixed",
    "planned": "Scheduled",
    "auto": "KEDA 15s",
    "stable": "KEDA 45s",
}


def load():
    runs = {}
    for source in ("autoscale", "stable"):
        with (ROOT / f"{source}-trace.csv").open() as f:
            for row in csv.DictReader(f):
                key = (row["arm"], int(row["trial"]))
                runs.setdefault(key, []).append(row)
    return runs


def analyse():
    traces = load()
    summary = {}
    for source in ("autoscale", "stable"):
        with (ROOT / f"{source}-results.csv").open() as f:
            for row in csv.DictReader(f):
                key = (row["arm"], int(row["trial"]))
                assert key not in summary
                summary[key] = row
    expected = {(arm, t) for arm in LABELS for t in range(1, 4)}
    assert set(traces) == set(summary) == expected
    for key, rows in traces.items():
        result = summary[key]
        assert len(rows) == WINDOW
        total = 0
        for t, r in enumerate(rows):
            assert int(r["second"]) == t and int(r["offered"]) == arrivals(t)
            total += arrivals(t)
            r["depth"] = sum(int(r[x]) for x in ("high", "medium", "low"))
            r["ready"] = int(r["ready"])
            assert r["depth"] + int(r["in_flight"]) + int(r["completed"]) == total
        assert total == int(result["completed"]) == int(rows[-1]["completed"])
        assert int(result["ready_seconds"]) == sum(r["ready"] for r in rows)
        assert int(result["peak_queued"]) == max(r["depth"] for r in rows)
        if key[0] in ("auto", "stable"):
            print(
                key,
                "ready changes",
                [
                    (r["second"], r["ready"])
                    for i, r in enumerate(rows)
                    if not i or rows[i - 1]["ready"] != r["ready"]
                ],
            )
    for arm, label in LABELS.items():
        rows = [summary[arm, t] for t in range(1, 4)]
        print(
            label,
            "median p95, delay, peak, ready seconds, total >5s",
            *(
                median(float(r[k]) for r in rows)
                for k in ("p95_s", "p95_delay_s", "peak_queued", "ready_seconds")
            ),
            sum(int(r["over_5s"]) for r in rows),
        )
    print(
        "Worst sample offset",
        max(
            float(r["observed_s"]) - int(r["second"])
            for rows in traces.values()
            for r in rows
        ),
    )
    return traces


def render(traces):
    # One column per trial keeps transient scale-downs visible.
    parts = [
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1100 720" width="1100" height="720" font-family="Arial,sans-serif" fill="#15293a">',
        '<rect width="1100" height="720" fill="#f6f8fb"/>',
    ]

    def label(x, y, text, size=14):
        parts.append(f'<text x="{x}" y="{y}" font-size="{size}">{text}</text>')

    label(24, 36, "EnergyQueue   /   Worker response to a burst and sustained load", 24)
    label(
        24,
        63,
        "Blue = ready workers (0–6)     Orange = jobs waiting (0–240)     Shaded = 18 jobs/s     Vertical line = 80-job burst",
        15,
    )
    for t in range(1, 4):
        x = 146 + (t - 1) * 316
        label(x, 99, f"TRIAL {t}")
        for i, (arm, name) in enumerate(LABELS.items()):
            top = 115 + i * 111
            bottom = top + 92
            if t == 1:
                label(20, top + 52, name, 16)
            parts.append(
                f'<rect x="{x}" y="{top}" width="295" height="92" fill="white"/>'
            )
            parts.append(
                f'<rect x="{x + 20 * 295 / 90}" y="{top}" width="{20 * 295 / 90}" height="92" fill="#dfe9ee"/>'
            )
            for sec in (0, 5, 45, 90):
                pos = x + sec * 295 / 90
                color = "#8296a6" if sec == 5 else "#d4dee6"
                parts.append(f'<path d="M{pos} {top}v92" stroke="{color}"/>')
                if i == 4 and sec != 5:
                    label(pos - 5, bottom + 22, str(sec) + "s", 12)
            for field, limit, color in (
                ("ready", 6, "#0069a6"),
                ("depth", 240, "#c85909"),
            ):
                path = ""
                for j, r in enumerate(traces[arm, t]):
                    y = bottom - 92 * r[field] / limit
                    path += (
                        f"M{x} {y}" if j == 0 else f"V{y}"
                    ) + f"H{x + (j + 1) * 295 / 90:.2f}"
                parts.append(
                    f'<path d="{path}" stroke="{color}" stroke-width="2.3" fill="none"/>'
                )
    label(
        20,
        707,
        "Each panel covers 90 seconds. The 45-second policy ran separately with the same arrivals. Values sampled once per second.",
        14,
    )
    (ROOT / "autoscale.svg").write_text("\n".join(parts + ["</svg>"]) + "\n")


if __name__ == "__main__":
    render(analyse())
