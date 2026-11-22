"""
生成阿姆斯特丹 / 都柏林（西欧机房）真实分腿跨洋物理延迟 + Taker Hold 100% 全量 30 天实证图：
  docs/images/full30d_04_amsterdam_cross_region.png
"""

from __future__ import annotations

from pathlib import Path

import matplotlib
import matplotlib.pyplot as plt
import numpy as np
import polars as pl

matplotlib.use("Agg")
plt.rcParams["font.sans-serif"] = ["Microsoft YaHei", "SimHei", "DejaVu Sans"]
plt.rcParams["axes.unicode_minus"] = False

ROOT = Path(__file__).resolve().parent.parent
OUT_DIR = ROOT / "outputs"
IMG_DIR = ROOT / "docs" / "images"
IMG_DIR.mkdir(parents=True, exist_ok=True)
IS_CUTOFF = "2026-11-05"


def style_ax(ax) -> None:
    ax.set_facecolor("#F8FAFC")
    ax.grid(True, linestyle="--", alpha=0.45, color="#CBD5E1")
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.spines["left"].set_color("#94A3B8")
    ax.spines["bottom"].set_color("#94A3B8")


def main() -> None:
    df = pl.read_parquet(OUT_DIR / "v3_amsterdam_btc15m_full30d.parquet")

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(15.0, 5.8), dpi=200)
    fig.patch.set_facecolor("#FFFFFF")

    # Panel A: Cumulative 30-day Equity Curves across all 2,871 markets (risk_adverse)
    curve_specs = [
        ("S2_AMS_Rust_Nex", "P3_Hybrid_MM_Pro", "risk_adverse", "#1D4ED8", "-", 2.3, "S2 AMS+Rust+Nex无Hold (P3, BN->Taker 129ms)"),
        ("S3_AMS_Py_NoHold", "P3_Hybrid_MM_Pro", "risk_adverse", "#2563EB", "--", 2.0, "S3 AMS+Python+无Hold (P3, 160ms)"),
        ("S6_EUFeed_Rust_Hold180", "P3_Hybrid_MM_Pro", "risk_adverse", "#7C3AED", "-", 2.1, "S6 欧美灯塔+Rust+180ms Hold (P3, 221ms)"),
        ("S4_AMS_Rust_Hold180", "P3_Hybrid_MM_Pro", "risk_adverse", "#D97706", "-", 2.3, "S4【11月实况】AMS+Rust+180ms Hold (P3, 309ms)"),
        ("S5_AMS_Py_Hold190_Jit", "P3_Hybrid_MM_Pro", "risk_adverse", "#DC2626", "-.", 2.0, "S5【最严】AMS+Py+190ms Hold+抖动 (P3, 355ms)"),
        ("S4_AMS_Rust_Hold180", "P1_PureMaker_TTL", "risk_adverse", "#10B981", "-", 2.1, "S4 纯Maker无Hold (P1, Poly撤单仅34ms)"),
    ]

    ref = df.filter(
        (pl.col("profile") == "S2_AMS_Rust_Nex")
        & (pl.col("strategy") == "P3_Hybrid_MM_Pro")
        & (pl.col("queue_model") == "risk_adverse")
    ).sort("start_epoch")
    n_total = len(ref)
    dates_arr = ref["date"].to_list()
    split_x = sum(1 for d in dates_arr if d <= IS_CUTOFF)

    tick_pos, tick_lbl = [], []
    seen = set()
    for idx, d in enumerate(dates_arr):
        if d not in seen:
            seen.add(d)
            if len(seen) % 5 == 1 or len(seen) == 30:
                tick_pos.append(idx)
                tick_lbl.append(d[5:])

    ax1.axvspan(split_x, n_total, color="#ECFDF5", alpha=0.55)
    ax1.axvline(split_x, color="#059669", linestyle="--", linewidth=1.5)

    max_y = 0.0
    min_y = 0.0
    for prof, st, qm, col, ls, lw, lbl in curve_specs:
        g = df.filter(
            (pl.col("profile") == prof) & (pl.col("strategy") == st) & (pl.col("queue_model") == qm)
        ).sort("start_epoch")
        if len(g) == 0:
            continue
        cum = np.cumsum(g["net_pnl"].to_numpy())
        tot = float(cum[-1])
        max_y = max(max_y, float(np.max(cum)))
        min_y = min(min_y, float(np.min(cum)))
        ax1.plot(np.arange(len(cum)), cum, color=col, linestyle=ls, linewidth=lw, label=f"{lbl} | {tot:+,.0f} USD")

    ax1.axhline(0, color="#334155", linewidth=1.0)
    ax1.text(split_x - 35, 0.015, "← IS (15天)", transform=ax1.get_xaxis_transform(),
             ha="right", va="bottom", fontsize=8.8, fontweight="bold", color="#475569")
    ax1.text(split_x + 35, 0.015, "严格 OOS (15天) →", transform=ax1.get_xaxis_transform(),
             ha="left", va="bottom", fontsize=8.8, fontweight="bold", color="#047857")
    ax1.set_ylim(min(min_y - 600, -1300), max_y * 1.24)
    ax1.set_xticks(tick_pos)
    ax1.set_xticklabels(tick_lbl, fontsize=8.8)
    ax1.set_xlabel(f"交易日期（共 {n_total:,} 场 100% 全量，最严 risk_adverse 队列，0% 返佣）", fontsize=9.8)
    ax1.set_ylabel("30 天累计净收益（USD）", fontsize=10.5)
    ax1.set_title("A. 阿姆斯特丹/都柏林 5 种物理延迟口径累计净收益", fontsize=11.5, fontweight="bold", pad=10)
    ax1.legend(loc="upper left", frameon=True, facecolor="#FFFFFF", fontsize=7.9)
    style_ax(ax1)

    # Panel B: Bar Comparison of Net PnL (P2 vs P3 vs P1) + Historical IOC Hit Rate (%)
    profs_order = [
        ("S2_AMS_Rust_Nex", "S2 AMS+Rust\nNex无Hold\n(129ms)"),
        ("S3_AMS_Py_NoHold", "S3 AMS+Py\n无Hold\n(160ms)"),
        ("S6_EUFeed_Rust_Hold180", "S6 欧美源\n+180ms Hold\n(221ms)"),
        ("S4_AMS_Rust_Hold180", "S4 11月实况\nAMS+Rust\n(309ms)"),
        ("S5_AMS_Py_Hold190_Jit", "S5 最严\nAMS+Py+抖动\n(355ms)"),
    ]
    p2_vals, p3_vals, p1_vals, hit_rates = [], [], [], []
    for p_id, _ in profs_order:
        for st_name, bucket in [
            ("P2_TakerToMaker_Pro", p2_vals),
            ("P3_Hybrid_MM_Pro", p3_vals),
            ("P1_PureMaker_TTL", p1_vals),
        ]:
            g = df.filter(
                (pl.col("profile") == p_id) & (pl.col("strategy") == st_name) & (pl.col("queue_model") == "risk_adverse")
            )
            bucket.append(float(g["net_pnl"].sum()) if len(g) else 0.0)
        g2 = df.filter(
            (pl.col("profile") == p_id) & (pl.col("strategy") == "P2_TakerToMaker_Pro") & (pl.col("queue_model") == "risk_adverse")
        )
        ts = int(g2["taker_sent"].sum()) if len(g2) else 1
        io = int(g2["ioc_filled"].sum()) if len(g2) else 0
        hit_rates.append(io / max(ts, 1) * 100.0)

    x = np.arange(len(profs_order))
    w = 0.25
    b1 = ax2.bar(x - w, p2_vals, w, color="#2563EB", label="P2 LeadLag+Maker (USD)")
    b2 = ax2.bar(x, p3_vals, w, color="#7C3AED", label="P3 混合策略 (USD)")
    b3 = ax2.bar(x + w, p1_vals, w, color="#10B981", label="P1 纯Maker无Hold (USD)")
    ax2.axhline(0, color="#334155", linewidth=1.0)
    top_bar = max(max(p2_vals), max(p3_vals), 1000.0)
    bot_bar = min(min(p2_vals), min(p3_vals), min(p1_vals), 0.0)
    ax2.set_ylim(bot_bar * 1.15 - 200, top_bar * 1.24)
    ax2.set_xticks(x)
    ax2.set_xticklabels([lbl for _, lbl in profs_order], fontsize=8.4)
    ax2.set_ylabel("30 天全量净收益（USD，0% 返佣）", fontsize=10.5)

    for idx_b, bar in enumerate(b1):
        h = bar.get_height()
        dy_b = 14 if idx_b == 1 else 4
        ax2.annotate(f"{h:+,.0f}", (bar.get_x() + bar.get_width() / 2, h),
                     textcoords="offset points", xytext=(-4, dy_b), ha="right", va="bottom", fontsize=7.5, fontweight="bold", color="#1D4ED8")
    for idx_b, bar in enumerate(b2):
        h = bar.get_height()
        dy_b = 14 if idx_b == 1 else 4
        ax2.annotate(f"{h:+,.0f}", (bar.get_x() + bar.get_width() / 2, h),
                     textcoords="offset points", xytext=(4, dy_b), ha="left", va="bottom", fontsize=7.5, fontweight="bold", color="#6D28D9")

    ax2_r = ax2.twinx()
    ax2_r.plot(x, hit_rates, color="#F59E0B", marker="D", markersize=6.5, linewidth=2.3, label="P2 真实历史 IOC 抢单命中率 (%)")
    ax2_r.set_ylim(0, 112)
    ax2_r.set_ylabel("真实历史 IOC 抢单命中率（%）", fontsize=10.2, color="#B45309")
    ax2_r.spines["top"].set_visible(False)
    for xi, hr in zip(x, hit_rates):
        dy = -17 if xi in (0, 1) else 10
        ax2_r.annotate(
            f"{hr:.1f}%", (xi, hr), textcoords="offset points", xytext=(0, dy), ha="center",
            fontsize=8.0, fontweight="bold", color="#92400E",
            bbox=dict(boxstyle="round,pad=0.18", fc="#FFFBEB", ec="#F59E0B", lw=0.8),
        )

    ax2.set_title("B. 跨洋物理延迟 & Taker Hold 对净利与 IOC 命中率的影响", fontsize=11.5, fontweight="bold", pad=10)
    l1, lb1 = ax2.get_legend_handles_labels()
    l2, lb2 = ax2_r.get_legend_handles_labels()
    ax2.legend(l1 + l2, lb1 + lb2, loc="upper right", frameon=True, facecolor="#FFFFFF", fontsize=8.0)
    style_ax(ax2)

    fig.suptitle("全量 30 天实证图 4：阿姆斯特丹 / 都柏林跨洋分腿延迟 + 签名算力 + Polymarket Taker Hold 压力测试",
                 fontsize=13.2, fontweight="bold", y=0.98)
    plt.tight_layout(rect=[0, 0, 1, 0.94])
    fig.savefig(IMG_DIR / "full30d_04_amsterdam_cross_region.png", dpi=200)
    plt.close(fig)
    print("Saved docs/images/full30d_04_amsterdam_cross_region.png!")


if __name__ == "__main__":
    main()
