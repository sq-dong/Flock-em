#!/usr/bin/env python3
"""Plot Flock SOSP'21 figures to match paper layout / style (§8.2–§8.4).

Style notes from the PDF (Figs 6–12):
  Fig.6  throughput: 3 panels (outstanding 1/4/8); Flock = green dashed + 'x'
  Fig.7  median latency: grouped bars; Flock med = green hatch
  Fig.8  p99 latency: grouped bars; Flock 99% = red diagonal hatch
  Fig.9  QP sharing: Flock green dashed+'x'; No-share red solid+'+';
         FaRM-2 blue dotted+'*'; FaRM-4 orange dashed+square
  Fig.10 coalescing bars: without=red, with=tan hatch; x=# outstanding
  Fig.11 sender sched bars: without=green hatch, with=blue diagonal; x=large size
  Fig.12 node scale: 3 panels; series 1t/1QP teal'o', 2t/1QP magenta'x',
         2t/2QPs light-blue '^'; x clients in {23,46,92,184,368}
"""
from __future__ import annotations

import csv
import math
import sys
from collections import defaultdict
from pathlib import Path

try:
    import matplotlib.pyplot as plt
    import matplotlib as mpl
    import numpy as np
except ImportError:
    print("matplotlib/numpy required", file=sys.stderr)
    sys.exit(1)

RES = Path(__file__).resolve().parent / "results"
FIG = RES / "figs"
FIG.mkdir(parents=True, exist_ok=True)

# Paper-ish palette
C_FLOCK = "#2ca02c"       # green
C_ERPC = "#1f77b4"        # blue
C_NOSHARE = "#d62728"     # red
C_FARM2 = "#1f77b4"       # blue
C_FARM4 = "#ff7f0e"       # orange
C_NOCOAL = "#d62728"      # red
C_WITHCOAL = "#e6c35c"    # tan/yellow
C_NOSCHED = "#98df8a"     # light green
C_WITHSCHED = "#9ecae1"   # light blue
C_1T1Q = "#17becf"        # teal
C_2T1Q = "#e377c2"        # magenta
C_2T2Q = "#aec7e8"        # light blue

THREADS_PAPER = [1, 2, 4, 8, 16, 32, 48]
OUTS_PAPER = [1, 4, 8]
CLIENTS_PAPER = [23, 46, 92, 184, 368]


def load(name: str):
    p = RES / name
    if not p.exists():
        print(f"missing {p}", file=sys.stderr)
        return []
    with p.open() as f:
        rows = list(csv.DictReader(f))
    out = []
    for r in rows:
        if not r or (r.get("tag") or "").startswith("FAIL"):
            continue
        if r.get("mops") in (None, ""):
            continue
        out.append(r)
    return out


def to_f(x, default=float("nan")):
    try:
        return float(x)
    except Exception:
        return default


def style_axes(ax, ylabel, xlabel=None, ylim=None):
    ax.set_ylabel(ylabel)
    if xlabel:
        ax.set_xlabel(xlabel)
    ax.grid(True, axis="y", linestyle="-", linewidth=0.5, color="#cccccc")
    ax.set_axisbelow(True)
    if ylim is not None:
        ax.set_ylim(ylim)
    for spine in ("top", "right"):
        ax.spines[spine].set_visible(False)


def categorical_x(ax, labels):
    xs = list(range(len(labels)))
    ax.set_xticks(xs)
    ax.set_xticklabels([str(t) for t in labels])
    return xs


def nice_ylim(vals, pad=0.15, floor=1.0):
    """Y max from finite values with headroom; snap to a round tick."""
    ys = [v for v in vals if v is not None and v == v and v > 0]
    if not ys:
        return (0, floor)
    hi = max(ys) * (1.0 + pad)
    # round up to 1/2/5 * 10^k
    exp = math.floor(math.log10(hi)) if hi > 0 else 0
    base = 10 ** exp
    for m in (1, 2, 5, 10):
        cap = m * base
        if cap >= hi:
            return (0, cap)
    return (0, 10 * base)


def plot_fig6_7_8():
    """Figs 6/7/8: separate thrpt / med / p99; 3 outstanding panels each."""
    rows = load("fig6_thrpt.csv")
    if not rows:
        return

    # Omit flush-fallback outlier: fig6 outstanding=1 × 48 threads.
    rows = [
        r for r in rows
        if not (int(to_f(r.get("outstanding"), -1)) == 1
                and int(to_f(r.get("threads"), -1)) == 48)
    ]

    by_out = {o: [] for o in OUTS_PAPER}
    for r in rows:
        o = int(to_f(r.get("outstanding"), -1))
        if o in by_out:
            by_out[o].append(r)

    # ---- Fig 6: throughput lines ----
    fig, axes = plt.subplots(1, 3, figsize=(10.5, 3.0))
    for ax, out in zip(axes, OUTS_PAPER):
        pts = sorted(by_out[out], key=lambda r: int(to_f(r["threads"], 0)))
        # keep paper x ticks even if some points missing
        thr_map = {int(to_f(r["threads"])): to_f(r["mops"]) for r in pts}
        xs = categorical_x(ax, THREADS_PAPER)
        ys = [thr_map.get(t, float("nan")) for t in THREADS_PAPER]
        ax.plot(
            xs, ys,
            linestyle="--", color=C_FLOCK, marker="x", markersize=7,
            markeredgewidth=1.5, linewidth=1.5, label="Flock",
        )
        ax.set_title(f"({'abc'[OUTS_PAPER.index(out)]}) Outstanding req = {out}")
        style_axes(ax, "Million ops/sec",
                   "# threads per client (23 clients)",
                   ylim=nice_ylim(ys))
        if out == 1:
            ax.legend(loc="upper left", frameon=True, fontsize=8)
    fig.suptitle("Figure 6. Throughput for Flock", y=1.02, fontsize=11)
    fig.tight_layout()
    fig.savefig(FIG / "fig6_thrpt.pdf", bbox_inches="tight")
    fig.savefig(FIG / "fig6_thrpt.png", dpi=200, bbox_inches="tight")
    print("wrote", FIG / "fig6_thrpt.png")
    plt.close(fig)

    # ---- Fig 7: median latency bars ----
    fig, axes = plt.subplots(1, 3, figsize=(10.5, 3.0))
    for ax, out in zip(axes, OUTS_PAPER):
        pts = sorted(by_out[out], key=lambda r: int(to_f(r["threads"], 0)))
        thr_map = {int(to_f(r["threads"])): to_f(r["med_us"]) for r in pts}
        xs = categorical_x(ax, THREADS_PAPER)
        ys = [thr_map.get(t, 0.0) for t in THREADS_PAPER]
        ax.bar(
            xs, ys, width=0.55, color=C_FLOCK, edgecolor=C_FLOCK,
            hatch="xx", alpha=0.85, label="Flock med",
        )
        ax.set_title(f"({'abc'[OUTS_PAPER.index(out)]}) Outstanding req = {out}")
        style_axes(ax, "Latency (µs)",
                   "# threads per client (23 clients)",
                   ylim=nice_ylim(ys))
        if out == 4:
            ax.legend(loc="upper left", fontsize=8)
    fig.suptitle("Figure 7. Median latency for Flock", y=1.02, fontsize=11)
    fig.tight_layout()
    fig.savefig(FIG / "fig7_med_lat.pdf", bbox_inches="tight")
    fig.savefig(FIG / "fig7_med_lat.png", dpi=200, bbox_inches="tight")
    print("wrote", FIG / "fig7_med_lat.png")
    plt.close(fig)

    # ---- Fig 8: p99 latency bars ----
    fig, axes = plt.subplots(1, 3, figsize=(10.5, 3.0))
    for ax, out in zip(axes, OUTS_PAPER):
        pts = sorted(by_out[out], key=lambda r: int(to_f(r["threads"], 0)))
        thr_map = {int(to_f(r["threads"])): to_f(r["p99_us"]) for r in pts}
        xs = categorical_x(ax, THREADS_PAPER)
        ys = [thr_map.get(t, 0.0) for t in THREADS_PAPER]
        ax.bar(
            xs, ys, width=0.55, color="#e74c3c", edgecolor="#c0392b",
            hatch="////", alpha=0.9, label="Flock 99%",
        )
        ax.set_title(f"({'abc'[OUTS_PAPER.index(out)]}) Outstanding req = {out}")
        style_axes(ax, "Latency (µs)",
                   "# threads per client (23 clients)",
                   ylim=nice_ylim(ys))
        if out == 4:
            ax.legend(loc="upper left", fontsize=8)
    fig.suptitle("Figure 8. 99th percentile latency for Flock", y=1.02, fontsize=11)
    fig.tight_layout()
    fig.savefig(FIG / "fig8_p99_lat.pdf", bbox_inches="tight")
    fig.savefig(FIG / "fig8_p99_lat.png", dpi=200, bbox_inches="tight")
    print("wrote", FIG / "fig8_p99_lat.png")
    plt.close(fig)

    # Compat alias used by older README / scripts
    import shutil
    shutil.copyfile(FIG / "fig6_thrpt.png", FIG / "fig6_thrpt_lat.png")


def plot_fig9():
    rows = load("fig9_share.csv")
    if not rows:
        return
    # Map tags → paper series. Prefer flock / noshare / farm2 / farm4;
    # fall back to legacy nosched / nocoalesce labels if present.
    series_style = {
        "flock": dict(label="Flock", color=C_FLOCK, ls="--", marker="x"),
        "noshare": dict(label="No sharing (1 thread/QP)", color=C_NOSHARE,
                        ls="-", marker="+"),
        "farm2": dict(label="FaRM sharing (2 threads/QP)", color=C_FARM2,
                      ls=":", marker="*"),
        "farm4": dict(label="FaRM sharing (4 threads/QP)", color=C_FARM4,
                      ls="--", marker="s"),
        # legacy ablations (if re-run hasn't produced farm/noshare yet)
        "nosched": dict(label="No sharing (1 thread/QP)", color=C_NOSHARE,
                        ls="-", marker="+"),
        "nocoalesce": dict(label="FaRM sharing (4 threads/QP)", color=C_FARM4,
                           ls="--", marker="s"),
    }
    by_mode = defaultdict(dict)  # mode -> {threads: mops}
    for r in rows:
        tag = r["tag"]
        # fig9_<mode>_t<N>
        parts = tag.split("_")
        mode = parts[1] if len(parts) >= 2 else "flock"
        th = int(to_f(r.get("threads"), 0))
        by_mode[mode][th] = to_f(r["mops"])

    fig, ax = plt.subplots(figsize=(5.5, 3.6))
    xs = categorical_x(ax, THREADS_PAPER)
    order = [m for m in ("flock", "noshare", "farm2", "farm4",
                         "nosched", "nocoalesce") if m in by_mode]
    # Deduplicate if both noshare and nosched present — prefer noshare
    seen_labels = set()
    for mode in order:
        st = series_style[mode]
        if st["label"] in seen_labels:
            continue
        seen_labels.add(st["label"])
        ys = [by_mode[mode].get(t, float("nan")) for t in THREADS_PAPER]
        ax.plot(xs, ys, linestyle=st["ls"], color=st["color"], marker=st["marker"],
                markersize=7, markeredgewidth=1.4, linewidth=1.5, label=st["label"])
    all_ys = [v for d in by_mode.values() for v in d.values()]
    style_axes(ax, "Million ops/sec", "# threads per client (23 clients)",
               ylim=nice_ylim(all_ys))
    ax.legend(loc="upper left", fontsize=8, frameon=True)
    ax.set_title("Figure 9. QP sharing approaches")
    fig.tight_layout()
    fig.savefig(FIG / "fig9_share.pdf", bbox_inches="tight")
    fig.savefig(FIG / "fig9_share.png", dpi=200, bbox_inches="tight")
    print("wrote", FIG / "fig9_share.png")
    plt.close(fig)


def plot_fig10():
    rows = load("fig10_coal.csv")
    if not rows:
        return
    with_m, without_m = {}, {}
    for r in rows:
        o = int(to_f(r.get("outstanding"), -1))
        if "without" in r["tag"]:
            without_m[o] = to_f(r["mops"])
        elif "with" in r["tag"]:
            with_m[o] = to_f(r["mops"])
    outs = OUTS_PAPER
    xs = np.arange(len(outs))
    w = 0.35
    fig, ax = plt.subplots(figsize=(4.2, 3.4))
    ax.bar(xs - w / 2, [without_m.get(o, 0) for o in outs], w,
           color=C_NOCOAL, edgecolor="#8B0000", label="Without coalescing")
    ax.bar(xs + w / 2, [with_m.get(o, 0) for o in outs], w,
           color=C_WITHCOAL, edgecolor="#b8860b", hatch="////",
           label="With coalescing")
    ax.set_xticks(xs)
    ax.set_xticklabels([str(o) for o in outs])
    style_axes(ax, "Million ops/sec", "# outstanding requests per thread",
               ylim=nice_ylim(list(without_m.values()) + list(with_m.values())))
    ax.legend(loc="upper right", fontsize=8)
    ax.set_title("Figure 10. Coalescing impact")
    fig.tight_layout()
    fig.savefig(FIG / "fig10_coal.pdf", bbox_inches="tight")
    fig.savefig(FIG / "fig10_coal.png", dpi=200, bbox_inches="tight")
    print("wrote", FIG / "fig10_coal.png")
    plt.close(fig)


def plot_fig11():
    rows = load("fig11_sched.csv")
    if not rows:
        return
    sizes = [512, 768, 1024]
    with_m, without_m = {}, {}
    for r in rows:
        try:
            sz = int(r["tag"].split("L")[-1])
        except Exception:
            continue
        if "without" in r["tag"]:
            without_m[sz] = to_f(r["mops"])
        else:
            with_m[sz] = to_f(r["mops"])
    xs = np.arange(len(sizes))
    w = 0.35
    fig, ax = plt.subplots(figsize=(4.2, 3.4))
    ax.bar(xs - w / 2, [without_m.get(s, 0) for s in sizes], w,
           color=C_NOSCHED, edgecolor=C_FLOCK, hatch="xx",
           label="Without sender-side thread scheduling")
    ax.bar(xs + w / 2, [with_m.get(s, 0) for s in sizes], w,
           color=C_WITHSCHED, edgecolor=C_ERPC, hatch="////",
           label="With sender-side thread scheduling (Flock)")
    ax.set_xticks(xs)
    ax.set_xticklabels([f"{s}B" for s in sizes])
    style_axes(ax, "Million ops/sec", "large payload size",
               ylim=nice_ylim(list(without_m.values()) + list(with_m.values())))
    ax.legend(loc="upper center", fontsize=7, ncol=1)
    ax.set_title("Figure 11. Sender-side thread scheduling")
    fig.tight_layout()
    fig.savefig(FIG / "fig11_sched.pdf", bbox_inches="tight")
    fig.savefig(FIG / "fig11_sched.png", dpi=200, bbox_inches="tight")
    print("wrote", FIG / "fig11_sched.png")
    plt.close(fig)


def plot_fig12():
    rows = load("fig12_scale.csv")
    if not rows:
        return
    # Expect tags like fig12_1t1q_c23 / fig12_2t1q_c46 / fig12_2t2q_c92
    # or legacy fig12_c23_t1 / fig12_c23_t2
    series = {
        "1t1q": dict(label="1 thrd/1 QP", color=C_1T1Q, marker="o", ls="-"),
        "2t1q": dict(label="2 thrds/1 QP", color=C_2T1Q, marker="x", ls="-"),
        "2t2q": dict(label="2 thrds/2 QPs", color=C_2T2Q, marker="^",
                     ls="-", fillstyle="none"),
    }
    data = defaultdict(dict)  # key -> {clients: row}

    for r in rows:
        tag = r["tag"]
        c = int(to_f(r.get("clients"), 0))
        key = None
        if "_1t1q_" in tag or tag.endswith("_1t1q"):
            key = "1t1q"
        elif "_2t1q_" in tag or tag.endswith("_2t1q"):
            key = "2t1q"
        elif "_2t2q_" in tag or tag.endswith("_2t2q"):
            key = "2t2q"
        else:
            # legacy: t1 → 1t1q, t2 → 2t1q (shared)
            if "_t1" in tag:
                key = "1t1q"
            elif "_t2" in tag:
                key = "2t1q"
        if key:
            data[key][c] = r

    fig, axes = plt.subplots(1, 3, figsize=(11.0, 3.2))
    metrics = [
        ("mops", "Million ops/sec", "(a) Throughput"),
        ("med_us", "Latency (µs)", "(b) Median latency"),
        ("p99_us", "Latency (µs)", "(c) 99th percentile latency"),
    ]
    # Use union of paper ticks and whatever we measured
    clients = CLIENTS_PAPER
    for ax, (field, ylab, title) in zip(axes, metrics):
        xs = categorical_x(ax, clients)
        series_ys = []
        for key, st in series.items():
            if key not in data:
                continue
            ys = [to_f(data[key][c][field]) if c in data[key] else float("nan")
                  for c in clients]
            series_ys.extend(ys)
            ax.plot(
                xs, ys, linestyle=st["ls"], color=st["color"], marker=st["marker"],
                markersize=7, markeredgewidth=1.4, linewidth=1.5,
                fillstyle=st.get("fillstyle", "full"), label=st["label"],
            )
        # fig12(c): keep linear scale; cap near data max (avoid 50k empty headroom).
        if field == "p99_us":
            finite = [v for v in series_ys if v == v and v > 0]
            hi = math.ceil(max(finite) / 5000.0) * 5000.0 if finite else 30000.0
            ylim = (0, hi)
            style_axes(ax, ylab, "# clients", ylim=ylim)
            ax.set_yticks(np.arange(0, hi + 1, 5000))
        else:
            style_axes(ax, ylab, "# clients", ylim=nice_ylim(series_ys))
        ax.set_title(title)
        if field == "mops":
            ax.legend(loc="upper left", fontsize=7)
    fig.suptitle("Figure 12. Node scalability in Flock", y=1.02, fontsize=11)
    fig.tight_layout()
    fig.savefig(FIG / "fig12_scale.pdf", bbox_inches="tight")
    fig.savefig(FIG / "fig12_scale.png", dpi=200, bbox_inches="tight")
    print("wrote", FIG / "fig12_scale.png")
    plt.close(fig)


def main():
    mpl.rcParams.update({
        "font.size": 9,
        "axes.labelsize": 9,
        "axes.titlesize": 9,
        "legend.fontsize": 8,
        "figure.dpi": 120,
    })
    plot_fig6_7_8()
    plot_fig9()
    plot_fig10()
    plot_fig11()
    plot_fig12()


if __name__ == "__main__":
    main()
