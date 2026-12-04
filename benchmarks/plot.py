"""Plot measured replica throughput and adaptive window histories from raw.json."""

import argparse
import json
from pathlib import Path
from statistics import median

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt


def plot(directory):
    rows = json.loads((directory / "raw.json").read_text())
    policies = ("serial", "fixed4", "fixed16", "backoff", "adaptive")
    fig, axes = plt.subplots(2, 2, figsize=(10, 6), layout="constrained")
    for i, scenario in enumerate(("changing", "mixed")):
        part = [r for r in rows if r["scenario"] == scenario]
        ax, window = axes[0, i], axes[1, i]
        for x, policy in enumerate(policies):
            values = [r["success_per_second"] for r in part if r["policy"] == policy]
            ax.scatter([x] * len(values), values, color="#226688", alpha=0.85)
            ax.plot([x - 0.18, x + 0.18], [median(values)] * 2, color="black")
        ax.set(
            title={"changing": "Changing capacity", "mixed": "Short JSON and long SSE"}[
                scenario
            ],
            ylabel="Successful jobs / second",
            xticks=range(len(policies)),
            xticklabels=policies,
            ylim=(0, None),
        )
        for style, r in zip(
            ("-", "--", ":"), [r for r in part if r["policy"] == "adaptive"]
        ):
            times, limits, _ = zip(*r["curve"])
            window.step(
                [*times, r["seconds"]],
                [*limits, limits[-1]],
                where="post",
                linestyle=style,
                label=f"Seed {r['seed']}",
            )
        window.set(
            xlabel="Seconds since submission",
            ylabel="Adaptive model window (slots)",
            ylim=(0, None),
        )
        window.legend(fontsize=8)
    fig.savefig(directory / "summary.png", dpi=160)
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    plot(parser.parse_args().directory)
