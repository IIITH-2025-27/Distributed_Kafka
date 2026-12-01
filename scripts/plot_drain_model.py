"""Plot measured drain rate against the load model R_c * P / ceil(P/n).

Usage: python scripts/plot_drain_model.py experiments/summary.csv docs/report/figures/drain_model.png
"""
import math, sys
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
df = pd.read_csv(sys.argv[1]); P = 6; RC = 950
df["after"] = df.apply(lambda r: r.consumers_before + (1 if r.failure == "join" else -1), axis=1)
df["active"] = df["after"].clip(upper=P)
fig, ax = plt.subplots(figsize=(6, 4))
for f, m in [("crash", "o"), ("join", "s"), ("leave", "^")]:
    d = df[df.failure == f].sort_values("after")
    ax.scatter(d["after"], d["drain_rate_rps"], marker=m, s=55, label=f"measured: {f}", zorder=3)
xs = range(1, 8)
ax.step(list(xs), [RC * P / math.ceil(P / min(n, P)) for n in xs], where="mid", color="gray",
        linestyle="--", label=r"model: $R_c \cdot P / \lceil P/n \rceil$, $R_c$=950/s")
ax.set_xlabel("consumers in the group after the change (n)")
ax.set_ylabel("backlog drain rate (records / s)")
ax.set_title("Drain rate vs. the most-loaded consumer (P = 6 partitions)")
ax.grid(alpha=0.3); ax.legend(fontsize=8)
fig.tight_layout(); fig.savefig(sys.argv[2], dpi=150)
