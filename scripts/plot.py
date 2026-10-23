"""Draw rebalance-time and drain-rate graphs from experiments/results.csv."""
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

path = Path(sys.argv[1] if len(sys.argv) > 1 else "experiments/results.csv")
df = pd.read_csv(path)
out = path.parent

summary = (
    df.groupby(["failure", "consumers_before"])
    .agg(
        rebalance_ms=("rebalance_ms", "mean"),
        rebalance_from_failure_ms=("rebalance_from_failure_ms", "mean"),
        coordinator_ms=("coordinator_rebalance_ms", "mean"),
        drain_rate_rps=("drain_rate_rps", "mean"),
        duplicates=("duplicates", "mean"),
        gaps=("gaps", "sum"),
        runs=("rebalance_ms", "count"),
    )
    .round(1)
    .reset_index()
)
summary.to_csv(out / "summary.csv", index=False)
print(summary.to_string(index=False))


def plot(metric, ylabel, filename, title):
    fig, ax = plt.subplots(figsize=(6, 4))
    for failure, g in summary.groupby("failure"):
        ax.plot(g["consumers_before"], g[metric], marker="o", label=failure)
    ax.set_xlabel("consumers in group (before the change)")
    ax.set_ylabel(ylabel)
    ax.set_title(title)
    ax.grid(alpha=0.3)
    ax.legend(title="membership change")
    fig.tight_layout()
    fig.savefig(out / filename, dpi=150)
    print(f"wrote {out / filename}")


plot("rebalance_ms", "ms", "rebalance_time.png",
     "Rebalance time (detection -> all partitions fetching)")
plot("rebalance_from_failure_ms", "ms", "rebalance_from_failure.png",
     "Rebalance time measured from the failure")
plot("drain_rate_rps", "records / s", "drain_rate.png", "Backlog drain rate after rebalance")
