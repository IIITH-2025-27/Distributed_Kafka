#!/usr/bin/env python3
"""Draws docs/architecture.png, the architecture diagram used by the README and report."""
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch  # noqa: E402

fig, ax = plt.subplots(figsize=(12.5, 7.6))
ax.set_xlim(0, 12.5)
ax.set_ylim(0, 7.6)
ax.axis("off")


def box(x, y, w, h, fc, ec, lw=1.4):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.03,rounding_size=0.1", fc=fc, ec=ec, lw=lw))


def text(x, y, s, size=7.6, weight="normal", color="#222"):
    ax.text(x, y, s, ha="center", va="top", fontsize=size, fontweight=weight, color=color)


def arrow(x1, y1, x2, y2, label="", color="#457b9d", style="-|>", lx=0.0, ly=0.0, ls="-"):
    ax.add_patch(FancyArrowPatch((x1, y1), (x2, y2), arrowstyle=style, mutation_scale=12, color=color, lw=1.3,
                                 linestyle=ls))
    if label:
        ax.text((x1 + x2) / 2 + lx, (y1 + y2) / 2 + ly, label, fontsize=7.2, color=color, ha="center",
                bbox=dict(fc="white", ec="none", alpha=0.9, pad=0.6))


ax.text(6.25, 7.5, "Distributed Event Log: architecture", ha="center", va="top", fontsize=13, fontweight="bold")

xs = [0.3, 4.4, 8.5]
for i, x in enumerate(xs):
    active = i == 1
    box(x, 2.1, 3.7, 4.55, "#e9f1f7", "#1d3557")
    text(x + 1.85, 6.55, f"Broker {i}" + ("  (Raft leader)" if active else ""), size=10, weight="bold", color="#1d3557")
    # Raft node
    box(x + 0.15, 5.45, 3.4, 0.8, "#fdf0d5" if active else "#fbf6ec", "#9c6644", lw=1)
    text(x + 1.85, 6.17, "Raft voter: metadata FSM", weight="bold", color="#9c6644")
    text(x + 1.85, 5.9, "brokers, topics, leaders, ISR, epochs,")
    text(x + 1.85, 5.69, "groups, members, generation, ownerGen")
    # controller + coordinator (active only on leader)
    box(x + 0.15, 4.2, 3.4, 1.1, "#ede7f6" if active else "#f6f6f6", "#5e548e" if active else "#bbbbbb", lw=1)
    if active:
        text(x + 1.85, 5.22, "ACTIVE controller + group coordinator", weight="bold", color="#5e548e")
        text(x + 1.85, 4.95, "broker liveness, leader election from ISR,")
        text(x + 1.85, 4.74, "AlterISR, rebalance (eager, sticky),")
        text(x + 1.85, 4.53, "ownerGen fencing; offsets in __consumer_offsets")
    else:
        text(x + 1.85, 5.0, "controller / coordinator", color="#999")
        text(x + 1.85, 4.75, "(standby: started if this broker", color="#999")
        text(x + 1.85, 4.54, "becomes the Raft leader)", color="#999")
    # partition replicas
    lead = i == 0
    box(x + 0.15, 2.3, 3.4, 1.75, "#d8f3dc" if lead else "#f1faee", "#2d6a4f", lw=1)
    text(x + 1.85, 3.97, "orders-0 " + ("LEADER (leader epoch e)" if lead else "follower"), weight="bold", color="#2d6a4f")
    text(x + 1.85, 3.7, "segments .log/.index, CRC32, epoch cache")
    if lead:
        text(x + 1.85, 3.47, "bounded append queue -> ERR_BACKPRESSURE")
        text(x + 1.85, 3.24, "HW = min LEO over ISR; acks=all waits for HW")
        text(x + 1.85, 3.01, "idempotent producer de-duplication")
    else:
        text(x + 1.85, 3.47, "ReplicaFetch loop with diverging-epoch")
        text(x + 1.85, 3.24, "check and log truncation")

# Raft replication between voters
arrow(4.0, 5.85, 4.55, 5.85, "", color="#9c6644", style="<|-|>")
arrow(8.1, 5.85, 8.65, 5.85, "", color="#9c6644", style="<|-|>")
ax.text(6.25, 6.98, "Raft log replication (controller quorum, fault tolerant)", ha="center", fontsize=7.4, color="#9c6644")

# follower fetch
arrow(4.55, 2.72, 3.85, 2.72, "", color="#2d6a4f")
ax.text(4.2, 3.05, "ReplicaFetch", fontsize=7.2, color="#2d6a4f", ha="center", va="top")
arrow(8.65, 2.45, 3.85, 2.45, "", color="#2d6a4f")

# clients
box(0.3, 0.1, 3.7, 1.25, "#f1f1f1", "#1d3557")
text(2.15, 1.27, "Producers", size=10, weight="bold", color="#1d3557")
text(2.15, 1.0, "hash(key) -> partition, batching,")
text(2.15, 0.79, "idempotent retries, bounded buffer")
box(4.4, 0.1, 3.7, 1.25, "#f1f1f1", "#1d3557")
text(6.25, 1.27, "Consumer group", size=10, weight="bold", color="#1d3557")
text(6.25, 1.0, "join / heartbeat / commit(ownerGen),")
text(6.25, 0.79, "<= max.unacked deliveries per partition")
box(8.5, 0.1, 3.7, 1.25, "#f1f1f1", "#1d3557")
text(10.35, 1.27, "Tools", size=10, weight="bold", color="#1d3557")
text(10.35, 1.0, "kafkactl, verifier, bench,")
text(10.35, 0.79, "demo scripts (kill / pause / isolate)")

arrow(2.15, 1.35, 2.15, 2.3, "Produce", color="#1d3557", ly=-0.15)
arrow(5.4, 1.35, 3.1, 2.3, "Fetch <= HW", color="#1d3557", lx=0.4, ly=-0.2)
arrow(6.25, 1.35, 6.25, 4.2, "JoinGroup / Heartbeat / CommitOffset", color="#5e548e", ly=-1.05)
arrow(8.5, 4.75, 7.95, 4.75, "", color="#5e548e", style="<|-")
arrow(4.0, 4.75, 4.55, 4.75, "", color="#5e548e", style="-|>")
ax.text(4.27, 5.05, "heartbeat", fontsize=6.6, color="#5e548e", ha="center", rotation=90)
ax.text(8.23, 5.05, "heartbeat", fontsize=6.6, color="#5e548e", ha="center", rotation=90)

out = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "docs", "architecture.png")
os.makedirs(os.path.dirname(out), exist_ok=True)
fig.savefig(out, dpi=160, bbox_inches="tight")
print("wrote", os.path.normpath(out))
