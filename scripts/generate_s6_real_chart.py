"""
生成 S6 路线【100% 真实多所历史数据（Deribit L1 + Coinbase L1 + Binance）】30 天全量 2,871 场实证图：
  docs/images/full30d_05_s6_real_multivenue.png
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
    df = pl.read_parquet(OUT_DIR / "s6_real_multivenue_btc15m_full30d.parquet")

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(15.2, 5.9), dpi=200)
    fig.patch.set_facecolor("#FFFFFF")

    # Panel A: Under CURRENT Nov 2026 Reality (Dublin + Rust + 180ms Taker Hold, risk_adverse, 0% rebate)
    curve_specs = [
        ("Dublin_Rust_Hold180", "L4_S6_EUBlend", "P3_Hybrid_MM_Pro", "#7C3AED", "-", 2.4, "L4 欧美稳健融合 0.8DB+0.2CB (P3)"),
        ("Dublin_Rust_Hold180", "L5_S6_3VenueFresh", "P3_Hybrid_MM_Pro", "#2563EB", "--", 2.1, "L5 三所新鲜度差分融合 (P3)"),
        ("Dublin_Rust_Hold180", "L3_Deribit_BT", "P3_Hybrid_MM_Pro", "#0F766E", "-", 2.0, "L3 纯 Deribit L1 (+7ms, P3)"),
        ("Dublin_Rust_Hold180", "L2_Coinbase_BT", "P3_Hybrid_MM_Pro", "#D97706", "-.", 1.9, "L2 纯 Coinbase L1 (+38ms, P3)"),
        ("Dublin_Rust_Hold180", "L1_Binance_Only", "P3_Hybrid_MM_Pro", "#64748B", ":", 2.1, "L1 纯东京 Binance (+104ms 基线, P3)"),
        ("Dublin_Rust_Hold180", "L4_S6_EUBlend", "P1_PureMaker_TTL", "#10B981", "-", 1.9, "L4 欧美融合 纯Maker 0吃单 (P1)"),
    ]

    ref = df.filter(
        (pl.col("profile") == "Dublin_Rust_Hold180")
        & (pl.col("feed") == "L4_S6_EUBlend")
        & (pl.col("strategy") == "P3_Hybrid_MM_Pro")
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
    for prof, fd, st, col, ls, lw, lbl in curve_specs:
        g = df.filter((pl.col("profile") == prof) & (pl.col("feed") == fd) & (pl.col("strategy") == st)).sort("start_epoch")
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
    ax1.set_ylim(min(min_y - 400, -700), max_y * 1.30)
    ax1.set_xticks(tick_pos)
    ax1.set_xticklabels(tick_lbl, fontsize=8.8)
    ax1.set_xlabel(f"交易日期（共 {n_total:,} 场 100% 全量，最严 risk_adverse，0% 返佣）", fontsize=9.8)
    ax1.set_ylabel("30 天累计净收益（USD）", fontsize=10.5)
    ax1.set_title("A. 11 月实况（都柏林 Rust + 180ms Hold）各真实灯塔累计收益", fontsize=11.3, fontweight="bold", pad=10)
    ax1.legend(loc="upper left", frameon=True, facecolor="#FFFFFF", fontsize=7.9)
    style_ax(ax1)

    # Panel B: Grouped bar chart comparing Hold180 vs Post-Nex (0ms Hold) across all 5 real feeds (P3_Hybrid)
    feeds_order = [
        ("L1_Binance_Only", "L1 纯币安\n东京+104ms"),
        ("L2_Coinbase_BT", "L2 纯Coinbase\n美东+38ms"),
        ("L3_Deribit_BT", "L3 纯Deribit\n伦敦+7ms"),
        ("L4_S6_EUBlend", "L4 欧美稳健\n0.8DB+0.2CB"),
        ("L5_S6_3VenueFresh", "L5 三所差分\n0.8DB+0.2CB-0.1BN"),
    ]
    v_hold, v_nex, bps_hold = [], [], []
    for fid, _ in feeds_order:
        gh = df.filter((pl.col("profile") == "Dublin_Rust_Hold180") & (pl.col("feed") == fid) & (pl.col("strategy") == "P3_Hybrid_MM_Pro"))
        gn = df.filter((pl.col("profile") == "Dublin_Rust_Nex0") & (pl.col("feed") == fid) & (pl.col("strategy") == "P3_Hybrid_MM_Pro"))
        nh = float(gh["net_pnl"].sum()) if len(gh) else 0.0
        nn = float(gn["net_pnl"].sum()) if len(gn) else 0.0
        vh = float(gh["vol_usd"].sum()) if len(gh) else 1.0
        v_hold.append(nh)
        v_nex.append(nn)
        bps_hold.append(nh / max(vh, 1.0) * 10000.0)

    x = np.arange(len(feeds_order))
    w = 0.34
    b1 = ax2.bar(x - w / 2, v_hold, w, color="#7C3AED", label="11月实况 (含 180ms Taker Hold)")
    b2 = ax2.bar(x + w / 2, v_nex, w, color="#2563EB", alpha=0.85, label="12月 Nex 升级后 (无 Taker Hold)")
    ax2.set_ylim(0, max(v_nex) * 1.24)
    ax2.set_xticks(x)
    ax2.set_xticklabels([lbl for _, lbl in feeds_order], fontsize=8.4)
    ax2.set_ylabel("P3 策略 30 天全量净收益（USD，0% 返佣）", fontsize=10.3)

    for bar in b1:
        h = bar.get_height()
        ax2.annotate(f"+{h:,.0f}", (bar.get_x() + bar.get_width() / 2, h),
                     textcoords="offset points", xytext=(0, 4), ha="center", va="bottom", fontsize=7.8, fontweight="bold", color="#6D28D9")
    for bar in b2:
        h = bar.get_height()
        ax2.annotate(f"+{h:,.0f}", (bar.get_x() + bar.get_width() / 2, h),
                     textcoords="offset points", xytext=(0, 4), ha="center", va="bottom", fontsize=7.8, fontweight="bold", color="#1D4ED8")

    ax2_r = ax2.twinx()
    ax2_r.plot(x, bps_hold, color="#F59E0B", marker="o", markersize=6.5, linewidth=2.2, label="11月实况单位盈利 (bps)")
    ax2_r.set_ylim(0, max(bps_hold) * 1.62)
    ax2_r.set_ylabel("11 月实况单位盈利（bps / 成交额）", fontsize=10.0, color="#B45309")
    ax2_r.spines["top"].set_visible(False)
    for xi, bv in zip(x, bps_hold):
        dy_b = -18 if xi == 3 else 10
        ax2_r.annotate(f"+{bv:.0f} bps", (xi, bv), textcoords="offset points", xytext=(0, dy_b), ha="center",
                       fontsize=7.8, fontweight="bold", color="#92400E",
                       bbox=dict(boxstyle="round,pad=0.16", fc="#FFFBEB", ec="#F59E0B", lw=0.8))

    ax2.set_title("B. P3 策略在 5 套真实灯塔下的收益跃迁（180ms Hold vs Nex）", fontsize=11.3, fontweight="bold", pad=10)
    l1, lb1 = ax2.get_legend_handles_labels()
    l2, lb2 = ax2_r.get_legend_handles_labels()
    ax2.legend(l1 + l2, lb1 + lb2, loc="upper left", frameon=True, facecolor="#FFFFFF", fontsize=8.0)
    style_ax(ax2)

    fig.suptitle("全量 30 天实证图 5：S6【100% 真实多所数据】都柏林机房实测（Deribit L1 + Coinbase L1 + Binance）",
                 fontsize=13.0, fontweight="bold", y=0.98)
    plt.tight_layout(rect=[0, 0, 1, 0.94])
    fig.savefig(IMG_DIR / "full30d_05_s6_real_multivenue.png", dpi=200)
    plt.close(fig)
    print("Saved docs/images/full30d_05_s6_real_multivenue.png!")


if __name__ == "__main__":
    main()
