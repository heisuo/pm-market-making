"""
生成 6 个月（183 天，17,558 场）100% 全量无抽样回测的 3 张高清实证图：
  1. docs/images/m6_01_equity_and_drawdown.png      : V3/V4 各真实数据源 183 天连续累计收益与水下回撤
  2. docs/images/m6_02_monthly_regime_evolution.png : 2026-05 ~ 2026-11 逐月收益与 Alpha 机制演变
  3. docs/images/m6_03_v41_adaptive_vs_v3.png       : V3 静态波动率 vs V4.1 因果自适应波动率 + 8h 在线门控全量对比
"""

from __future__ import annotations

import sys
from pathlib import Path

import matplotlib
import matplotlib.pyplot as plt
import numpy as np
import polars as pl

matplotlib.use("Agg")
plt.rcParams["font.sans-serif"] = ["Microsoft YaHei", "SimHei", "DejaVu Sans"]
plt.rcParams["axes.unicode_minus"] = False

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
OUT_DIR = ROOT / "outputs"
IMG_DIR = ROOT / "docs" / "images"
IMG_DIR.mkdir(parents=True, exist_ok=True)


def style_ax(ax) -> None:
    ax.set_facecolor("#F8FAFC")
    ax.grid(True, linestyle="--", alpha=0.45, color="#CBD5E1")
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.spines["left"].set_color("#94A3B8")
    ax.spines["bottom"].set_color("#94A3B8")


def chart_01_equity_and_dd(df: pl.DataFrame) -> None:
    fig, (ax1, ax2) = plt.subplots(
        2, 1, figsize=(14.4, 8.5), dpi=200, gridspec_kw={"height_ratios": [2.2, 1.0]}, sharex=True
    )
    fig.patch.set_facecolor("#FFFFFF")

    specs = [
        ("C2_Bn104_Nex0", "#1D4ED8", "-", 2.2, "C2 真Binance(+104ms) + Nex无Hold"),
        ("C6_S6Proxy15_Hold180", "#7C3AED", "-", 2.4, "C6 S6欧美L1代理(+15ms) + 180ms Hold"),
        ("C4_DbTr7_Nex0", "#0891B2", "--", 1.9, "C4 真Deribit成交(+7ms) + Nex无Hold"),
        ("C1_Bn104_Hold180", "#64748B", "-", 2.0, "C1 纯东京Binance(+104ms) + 180ms Hold"),
        ("C5_DbTrIdxBn_Hold180", "#0F766E", "-.", 1.9, "C5 真Deribit成交+Binance融合 + 180ms Hold"),
        ("C3_DbTr7_Hold180", "#DC2626", ":", 2.0, "C3 纯Deribit稀疏成交(+7ms) + 180ms Hold"),
    ]

    ref = df.filter(pl.col("config") == "C1_Bn104_Hold180").sort("start_epoch")
    n_tot = len(ref)
    dates_arr = ref["date"].to_list()

    tick_pos, tick_lbl = [], []
    prev_m = ""
    storm_s, storm_e = None, None
    for i, d in enumerate(dates_arr):
        if d == "2026-08-19" and storm_s is None:
            storm_s = i
        if d == "2026-10-03" and storm_e is None:
            storm_e = i
        mo = d[:7]
        if mo != prev_m:
            tick_pos.append(i)
            tick_lbl.append(d[:7])
            if prev_m != "":
                ax1.axvline(i, color="#CBD5E1", linestyle="--", linewidth=0.9)
                ax2.axvline(i, color="#CBD5E1", linestyle="--", linewidth=0.9)
            prev_m = mo

    if storm_s is not None and storm_e is not None:
        ax1.axvspan(storm_s, storm_e, color="#FEE2E2", alpha=0.45, label="8/19~10/02 高波动+盘口提速风暴期")
        ax2.axvspan(storm_s, storm_e, color="#FEE2E2", alpha=0.45)

    max_y = 0.0
    min_y = 0.0
    for cid, col, ls, lw, lbl in specs:
        g = df.filter(pl.col("config") == cid).sort("start_epoch")
        if len(g) == 0:
            continue
        pnl = g["net_pnl"].to_numpy()
        cum = np.cumsum(pnl)
        peak = np.maximum.accumulate(np.concatenate(([0.0], cum)))[1:]
        dd = cum - peak
        tot = float(cum[-1])
        mdd = float(np.max(peak - cum))
        max_y = max(max_y, float(np.max(cum)))
        min_y = min(min_y, float(np.min(cum)))
        ax1.plot(np.arange(len(cum)), cum, color=col, linestyle=ls, linewidth=lw, label=f"{lbl}  |  {tot:+,.0f} USD")
        if cid in ("C1_Bn104_Hold180", "C2_Bn104_Nex0", "C6_S6Proxy15_Hold180", "C5_DbTrIdxBn_Hold180"):
            ax2.plot(np.arange(len(dd)), dd, color=col, linestyle=ls, linewidth=1.6, label=f"{cid.split('_')[0]} 最大回撤 -{mdd:,.0f} USD")

    ax1.axhline(0, color="#334155", linewidth=1.0)
    ax1.set_ylim(min_y - 1500, max_y * 1.18)
    ax1.set_ylabel("6 个月累计净收益（USD，0% 返佣）", fontsize=10.5)
    ax1.set_title(
        f"A. Polymarket BTC-15m 半年 183 天 100% 全量 {n_tot:,} 场累计净收益（V3 静态波动率基线，都柏林 Rust）",
        fontsize=12.2, fontweight="bold", pad=10,
    )
    ax1.legend(loc="upper left", frameon=True, facecolor="#FFFFFF", fontsize=8.4)
    style_ax(ax1)

    ax2.set_ylabel("逐场水下回撤（USD）", fontsize=10.5)
    ax2.set_xlabel("月份（2026-05-22 至 2026-11-20，183 天连续 17,558 场，均按 11/20 新费率 0.05）", fontsize=10.2)
    ax2.set_title("B. 逐场实时水下回撤（清晰暴露 8/19 ~ 10/02 盘口提速+高波动体制切换！）", fontsize=11.3, fontweight="bold", pad=8)
    ax2.set_xticks(tick_pos)
    ax2.set_xticklabels(tick_lbl, fontsize=9.2)
    ax2.legend(loc="lower left", frameon=True, facecolor="#FFFFFF", fontsize=8.4, ncol=2)
    style_ax(ax2)

    plt.tight_layout()
    fig.savefig(IMG_DIR / "m6_01_equity_and_drawdown.png", dpi=200)
    plt.close(fig)


def chart_02_monthly_evolution(df: pl.DataFrame, df41: pl.DataFrame) -> None:
    from run_v41_adaptive_6m import eval_causal_regime_gate

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(15.0, 5.7), dpi=200)
    fig.patch.set_facecolor("#FFFFFF")

    months = sorted(df["month"].unique().to_list())
    x = np.arange(len(months))
    w = 0.25

    gr_s6 = eval_causal_regime_gate(df41, "V41_S6Proxy15_Hold180")["gdf"]

    vals_c1, vals_c6, vals_v41g = [], [], []
    bps_c1, bps_c6, bps_v41g = [], [], []
    day_cnts = []
    for mo in months:
        s1 = df.filter((pl.col("config") == "C1_Bn104_Hold180") & (pl.col("month") == mo))
        s6 = df.filter((pl.col("config") == "C6_S6Proxy15_Hold180") & (pl.col("month") == mo))
        sg = gr_s6.filter(pl.col("month") == mo)
        day_cnts.append(len(s1["date"].unique()))
        for s, vb, bp, is_g in ((s1, vals_c1, bps_c1, False), (s6, vals_c6, bps_c6, False), (sg, vals_v41g, bps_v41g, True)):
            col_p = "pnl" if is_g else "net_pnl"
            col_v = "vol" if is_g else "vol_usd"
            tot = float(s[col_p].sum())
            vol = float(s[col_v].sum())
            vb.append(tot)
            bp.append(tot / max(vol, 1.0) * 10000.0)

    b1 = ax1.bar(x - w, vals_c1, w, color="#94A3B8", label="C1 V3 东京Binance(+104ms)")
    b2 = ax1.bar(x, vals_c6, w, color="#7C3AED", alpha=0.85, label="C6 V3 欧美代理(+15ms)")
    b3 = ax1.bar(x + w, vals_v41g, w, color="#059669", label="V4.1 自适应波动率+8h门控 (+15ms)")
    for b in b3:
        h = b.get_height()
        va = "bottom" if h >= 0 else "top"
        dy = 3 if h >= 0 else -4
        ax1.annotate(f"{h:+,.0f}", (b.get_x() + b.get_width() / 2, h),
                     textcoords="offset points", xytext=(3, dy), ha="center", va=va, fontsize=7.4, fontweight="bold", color="#047857")

    ax1.axhline(0, color="#334155", linewidth=1.0)
    ax1.set_ylim(min(min(vals_c1), -1000) * 1.18, max(max(vals_c6), max(vals_v41g)) * 1.24)
    ax1.set_xticks(x)
    ax1.set_xticklabels([f"{m}\n({dc}天)" for m, dc in zip(months, day_cnts)], fontsize=8.4)
    ax1.set_ylabel("月度净收益（USD，含 180ms Hold）", fontsize=10.3)
    ax1.set_title("A. 半年逐月净收益对比：V4.1 显著压平 8~9 月风暴亏损", fontsize=11.3, fontweight="bold", pad=10)
    ax1.legend(loc="upper right", frameon=True, facecolor="#FFFFFF", fontsize=8.2)
    style_ax(ax1)

    ax2.plot(x, bps_c1, marker="s", markersize=5.5, linewidth=2.0, linestyle="--", color="#64748B", label="C1 V3 东京Binance (bps)")
    ax2.plot(x, bps_c6, marker="o", markersize=6.0, linewidth=2.2, color="#7C3AED", label="C6 V3 欧美代理 (bps)")
    ax2.plot(x, bps_v41g, marker="D", markersize=6.5, linewidth=2.5, color="#059669", label="V4.1 自适应+门控 (bps)")
    for xi, bv in zip(x, bps_v41g):
        ax2.annotate(f"{bv:+.0f}", (xi, bv), textcoords="offset points", xytext=(0, 9), ha="center",
                     fontsize=8.0, fontweight="bold", color="#047857")
    ax2.axhline(0, color="#334155", linewidth=1.0)
    ax2.set_ylim(min(bps_c1) - 60, max(max(bps_c6), max(bps_v41g)) + 110)
    ax2.set_xticks(x)
    ax2.set_xticklabels(months, fontsize=8.8)
    ax2.set_ylabel("月度单位盈利率（bps / 成交额）", fontsize=10.3)
    ax2.set_title("B. 6 个月单位盈利（bps）演变：10~11 月完整复苏，无永久衰减", fontsize=11.3, fontweight="bold", pad=10)
    ax2.legend(loc="upper right", frameon=True, facecolor="#FFFFFF", fontsize=8.3)
    style_ax(ax2)

    fig.suptitle("半年全量实证图 2：2026-05 ~ 2026-11 逐月机制切换与 V4.1 抗风暴效果（180ms Hold）",
                 fontsize=13.0, fontweight="bold", y=0.98)
    plt.tight_layout(rect=[0, 0, 1, 0.94])
    fig.savefig(IMG_DIR / "m6_02_monthly_regime_evolution.png", dpi=200)
    plt.close(fig)


def chart_03_v41_evolution(df: pl.DataFrame, df41: pl.DataFrame) -> None:
    from run_v41_adaptive_6m import eval_causal_regime_gate

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(15.0, 5.6), dpi=200, gridspec_kw={"width_ratios": [1.45, 1.0]})
    fig.patch.set_facecolor("#FFFFFF")

    c6 = df.filter(pl.col("config") == "C6_S6Proxy15_Hold180").sort("start_epoch")
    v41 = df41.filter(pl.col("config") == "V41_S6Proxy15_Hold180").sort("start_epoch")
    gr_v41 = eval_causal_regime_gate(df41, "V41_S6Proxy15_Hold180")
    gr_bn = eval_causal_regime_gate(df41, "V41_Bn104_Hold180")
    c1 = df.filter(pl.col("config") == "C1_Bn104_Hold180").sort("start_epoch")

    dates_arr = c6["date"].to_list()
    tick_pos, tick_lbl = [], []
    prev_m = ""
    storm_s, storm_e = None, None
    for i, d in enumerate(dates_arr):
        if d == "2026-08-19" and storm_s is None:
            storm_s = i
        if d == "2026-10-03" and storm_e is None:
            storm_e = i
        if d[:7] != prev_m:
            if d[:7] != "2026-05":
                tick_pos.append(i)
                tick_lbl.append(d[:7])
            prev_m = d[:7]

    if storm_s and storm_e:
        ax1.axvspan(storm_s, storm_e, color="#FEE2E2", alpha=0.45, label="8/19~10/02 风暴期")

    curves = [
        (c6["net_pnl"].to_numpy(), "#94A3B8", "--", 2.0, "V3 原版静态波动率 (C6, S6代理)"),
        (v41["net_pnl"].to_numpy(), "#7C3AED", "-", 2.2, "V4.1 自适应波动率+磨费熔断"),
        (gr_v41["gdf"]["pnl"].to_numpy(), "#059669", "-", 2.5, "V4.1 完整版 (+因果8h门控)"),
        (c1["net_pnl"].to_numpy(), "#EF4444", ":", 1.9, "V3 原版纯东京币安 (C1)"),
        (gr_bn["gdf"]["pnl"].to_numpy(), "#2563EB", "-.", 2.1, "V4.1 纯东京币安 (+自适应+门控)"),
    ]
    max_y = 0.0
    for arr, col, ls, lw, lbl in curves:
        cum = np.cumsum(arr)
        mdd = float(np.max(np.maximum.accumulate(np.concatenate(([0.0], cum)))[1:] - cum))
        max_y = max(max_y, float(np.max(cum)))
        ax1.plot(np.arange(len(cum)), cum, color=col, linestyle=ls, linewidth=lw,
                 label=f"{lbl} | +{cum[-1]:,.0f} (MDD -{mdd:,.0f})")

    ax1.axhline(0, color="#334155", linewidth=1.0)
    ax1.set_ylim(-1000, max_y * 1.24)
    ax1.set_xticks(tick_pos)
    ax1.set_xticklabels(tick_lbl, fontsize=8.8)
    ax1.set_xlabel("月份（183 天连续 17,558 场，均含 180ms Hold）", fontsize=10.0)
    ax1.set_ylabel("6 个月累计净收益（USD）", fontsize=10.3)
    ax1.set_title("A. 从 V3 到 V4.1：两道严格因果进化彻底驯服 8~9 月大回撤", fontsize=11.2, fontweight="bold", pad=10)
    ax1.legend(loc="upper left", frameon=True, facecolor="#FFFFFF", fontsize=7.9)
    style_ax(ax1)

    # Right: Bar chart of MDD reduction & Sharpe jump for S6 (C6 -> V4.1 -> V4.1+Gate) and Bn104 (C1 -> V4.1+Gate)
    def _mdd_sh(arr: np.ndarray, d_arr: list[str]):
        cum = np.cumsum(arr)
        mdd = float(np.max(np.maximum.accumulate(np.concatenate(([0.0], cum)))[1:] - cum))
        dp = pl.DataFrame({"d": d_arr, "p": arr}).group_by("d").agg(pl.col("p").sum().alias("dp"))["dp"].to_numpy()
        sd = float(np.std(dp, ddof=1))
        sh = float(np.mean(dp)) / sd * np.sqrt(365.0) if sd > 1e-9 else 0.0
        return mdd, sh

    m_c1, s_c1 = _mdd_sh(c1["net_pnl"].to_numpy(), c1["date"].to_list())
    m_bng, s_bng = gr_bn["mktMDD"], gr_bn["dSharpe"]
    m_c6, s_c6 = _mdd_sh(c6["net_pnl"].to_numpy(), c6["date"].to_list())
    m_v41, s_v41 = _mdd_sh(v41["net_pnl"].to_numpy(), v41["date"].to_list())
    m_v41g, s_v41g = gr_v41["mktMDD"], gr_v41["dSharpe"]

    cats = ["东京币安\nV3原版", "东京币安\nV4.1+门控", "S6欧美代理\nV3原版", "S6欧美代理\nV4.1自适应", "S6欧美代理\nV4.1+门控"]
    mdds = [m_c1, m_bng, m_c6, m_v41, m_v41g]
    shs = [s_c1, s_bng, s_c6, s_v41, s_v41g]
    xc = np.arange(len(cats))
    b_m = ax2.bar(xc, mdds, 0.52, color=["#FCA5A5", "#60A5FA", "#C4B5FD", "#8B5CF6", "#10B981"], alpha=0.9, label="半年最大回撤 mktMDD (USD)")
    for b in b_m:
        h = b.get_height()
        ax2.annotate(f"-{h:,.0f}", (b.get_x() + b.get_width() / 2, h),
                     textcoords="offset points", xytext=(0, 4), ha="center", fontsize=8.0, fontweight="bold", color="#334155")
    ax2.set_ylim(0, max(mdds) * 1.28)
    ax2.set_xticks(xc)
    ax2.set_xticklabels(cats, fontsize=8.1)
    ax2.set_ylabel("半年最大回撤 mktMDD（USD，越低越好）", fontsize=10.0)

    ax2_r = ax2.twinx()
    ax2_r.plot(xc, shs, color="#D97706", marker="D", markersize=6.5, linewidth=2.3, label="半年日度年化夏普")
    ax2_r.set_ylim(0, max(shs) * 1.35)
    ax2_r.set_ylabel("半年日度年化夏普（越高越好）", fontsize=10.0, color="#B45309")
    ax2_r.spines["top"].set_visible(False)
    for xi, sv in zip(xc, shs):
        ax2_r.annotate(f"SR {sv:.1f}", (xi, sv), textcoords="offset points", xytext=(0, 9), ha="center",
                       fontsize=7.9, fontweight="bold", color="#92400E",
                       bbox=dict(boxstyle="round,pad=0.16", fc="#FFFBEB", ec="#F59E0B", lw=0.8))

    ax2.set_title("B. 风险质量跃升：回撤断崖暴降 + 夏普翻倍", fontsize=11.2, fontweight="bold", pad=10)
    l1, lb1 = ax2.get_legend_handles_labels()
    l2, lb2 = ax2_r.get_legend_handles_labels()
    ax2.legend(l1 + l2, lb1 + lb2, loc="upper right", frameon=True, facecolor="#FFFFFF", fontsize=8.0)
    style_ax(ax2)

    fig.suptitle("半年全量实证图 3：V4.1 严格因果自适应波动率 + 8h 机制门控全量压测（17,558 场）",
                 fontsize=13.0, fontweight="bold", y=0.98)
    plt.tight_layout(rect=[0, 0, 1, 0.94])
    fig.savefig(IMG_DIR / "m6_03_v41_adaptive_vs_v3.png", dpi=200)
    plt.close(fig)


def main() -> None:
    df = pl.read_parquet(OUT_DIR / "v4_6month_btc15m_full183d.parquet")
    df41 = pl.read_parquet(OUT_DIR / "v41_adaptive_6month_full183d.parquet")
    chart_01_equity_and_dd(df)
    chart_02_monthly_evolution(df, df41)
    chart_03_v41_evolution(df, df41)
    print("Generated all 3 6-month PNG charts successfully!")


if __name__ == "__main__":
    main()
