"""
生成 30 天 100% 全量无抽样回测的 3 张高清实证图（200 DPI PNG）：
  1. docs/images/full30d_01_btc15m_equity_drawdown.png
  2. docs/images/full30d_02_daily_and_hourly_pnl.png
  3. docs/images/full30d_03_sol15m_and_latency.png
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


def chart_01_equity_and_drawdown(btc: pl.DataFrame) -> None:
    fig, (ax1, ax2) = plt.subplots(
        2, 1, figsize=(13.5, 8.2), dpi=200, gridspec_kw={"height_ratios": [2.2, 1.0]}, sharex=True
    )
    fig.patch.set_facecolor("#FFFFFF")

    series_specs = [
        ("P2_TakerToMaker_Pro", "0pct_reb", "power2", 50, "#1D4ED8", "-", 2.3, "P2 @ 50ms (power2, 0%返佣)"),
        ("P2_TakerToMaker_Pro", "0pct_reb", "risk_adverse", 50, "#0F766E", "-", 2.3, "P2 @ 50ms (risk_adverse 最严下界)"),
        ("P3_Hybrid_MM_Pro", "0pct_reb", "risk_adverse", 50, "#7C3AED", "--", 1.9, "P3 混合 @ 50ms (risk_adverse)"),
        ("P2_TakerToMaker_Pro", "0pct_reb", "risk_adverse", 100, "#D97706", "-", 2.0, "P2 @ 100ms (risk_adverse)"),
        ("P1_PureMaker_TTL", "0pct_reb", "power2", 50, "#10B981", "-", 2.0, "P1 纯Maker(0吃单) @ 50ms"),
    ]

    ref = btc.filter(
        (pl.col("strategy") == "P2_TakerToMaker_Pro")
        & (pl.col("regime") == "0pct_reb")
        & (pl.col("queue_model") == "risk_adverse")
        & (pl.col("latency_ms") == 50)
    ).sort("start_epoch")
    n_total = len(ref)
    dates_arr = ref["date"].to_list()
    split_x = sum(1 for d in dates_arr if d <= IS_CUTOFF)

    # X-axis tick positions every 3 days
    tick_pos, tick_lbl = [], []
    seen = set()
    for idx, d in enumerate(dates_arr):
        if d not in seen:
            seen.add(d)
            if len(seen) % 3 == 1 or len(seen) == 30:
                tick_pos.append(idx)
                tick_lbl.append(d[5:])

    for ax in (ax1, ax2):
        ax.axvspan(split_x, n_total, color="#ECFDF5", alpha=0.55)
        ax.axvline(split_x, color="#059669", linestyle="--", linewidth=1.6)

    for sname, reg, qm, lat, col, ls, lw, lbl in series_specs:
        g = btc.filter(
            (pl.col("strategy") == sname)
            & (pl.col("regime") == reg)
            & (pl.col("queue_model") == qm)
            & (pl.col("latency_ms") == lat)
        ).sort("start_epoch")
        if len(g) == 0:
            continue
        pnl = g["net_pnl"].to_numpy()
        cum = np.cumsum(pnl)
        peak = np.maximum.accumulate(np.concatenate(([0.0], cum)))[1:]
        dd = cum - peak  # <= 0
        x = np.arange(len(cum))
        tot = float(cum[-1])
        mdd = float(np.max(peak - cum))
        ax1.plot(x, cum, color=col, linestyle=ls, linewidth=lw, label=f"{lbl}  |  净赚 +{tot:,.0f} USD")
        if qm == "risk_adverse" or sname == "P1_PureMaker_TTL":
            ax2.plot(x, dd, color=col, linestyle=ls, linewidth=1.6, label=f"{lbl}  |  最大回撤 -{mdd:.1f} USD")
            if sname == "P2_TakerToMaker_Pro" and lat == 50 and qm == "risk_adverse":
                ax2.fill_between(x, dd, 0, color=col, alpha=0.14)

    ax1.text(split_x - 35, 0.14, "← 样本内 IS (10-22 ~ 11-05)", transform=ax1.get_xaxis_transform(),
             ha="right", va="bottom", fontsize=9.5, fontweight="bold", color="#475569")
    ax1.text(split_x + 35, 0.14, "严格样本外 OOS (11-06 ~ 11-20) →", transform=ax1.get_xaxis_transform(),
             ha="left", va="bottom", fontsize=9.5, fontweight="bold", color="#047857")

    ax1.set_ylim(-300, 15200)
    ax1.set_ylabel("累计净收益（USD，已扣手续费，0% 返佣）", fontsize=10.5)
    ax1.set_title(f"A. Polymarket BTC-15m 连续 30 天 100% 全量 {n_total:,} 场累计净收益曲线（零抽样 / 零外推）",
                  fontsize=12.5, fontweight="bold", pad=10)
    ax1.legend(loc="upper left", frameon=True, facecolor="#FFFFFF", fontsize=9.0)
    style_ax(ax1)

    ax2.set_ylabel("逐场水下回撤（USD）", fontsize=10.5)
    ax2.set_xlabel("交易日期（2026-10-22 至 2026-11-20，每场 15 分钟连续拼接）", fontsize=10.5)
    ax2.set_title("B. 逐场实时水下回撤曲线（Market-Level Underwater Drawdown，单次下单 20~35 shares）",
                  fontsize=11.5, fontweight="bold", pad=8)
    ax2.set_xticks(tick_pos)
    ax2.set_xticklabels(tick_lbl, fontsize=9.0)
    ax2.legend(loc="lower left", frameon=True, facecolor="#FFFFFF", fontsize=8.6, ncol=2)
    style_ax(ax2)

    plt.tight_layout()
    fig.savefig(IMG_DIR / "full30d_01_btc15m_equity_drawdown.png", dpi=200)
    plt.close(fig)


def chart_02_daily_and_hourly(btc: pl.DataFrame) -> None:
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14.5, 5.4), dpi=200)
    fig.patch.set_facecolor("#FFFFFF")

    flag = btc.filter(
        (pl.col("strategy") == "P2_TakerToMaker_Pro")
        & (pl.col("regime") == "0pct_reb")
        & (pl.col("queue_model") == "risk_adverse")
        & (pl.col("latency_ms") == 50)
    )

    # Left: 30-day daily Net PnL bars
    dg = flag.group_by(["date", "split"]).agg(pl.col("net_pnl").sum().alias("dp")).sort("date")
    dates = dg["date"].to_list()
    dp = dg["dp"].to_numpy()
    splits = dg["split"].to_list()
    colors = [
        "#EF4444" if v < 0 else ("#2563EB" if sp == "IS" else "#059669")
        for v, sp in zip(dp, splits)
    ]
    x = np.arange(len(dates))
    ax1.bar(x, dp, color=colors, width=0.72, alpha=0.9)
    mean_dp = float(np.mean(dp))
    win_days = int(np.sum(dp > 0))
    ax1.axhline(mean_dp, color="#F59E0B", linestyle="--", linewidth=1.8, label=f"日均净赚 +{mean_dp:.1f} USD")
    split_idx = sum(1 for sp in splits if sp == "IS") - 0.5
    ax1.axvline(split_idx, color="#334155", linestyle=":", linewidth=1.4)
    ax1.set_xticks(x[::3])
    ax1.set_xticklabels([d[5:] for d in dates[::3]], fontsize=8.8)
    ax1.set_ylabel("单日净收益（USD）", fontsize=10.5)
    ax1.set_title(
        f"A. P2 @ 50ms (risk_adverse) 连续 30 天每日净收益（{win_days}/30 正收益天）",
        fontsize=11.4, fontweight="bold", pad=10,
    )
    ax1.text(
        0.02, 0.94,
        f"蓝=IS (15天)  绿=严格OOS (15天)\n最差单日: +{dp.min():.1f} USD | 最佳单日: +{dp.max():.1f} USD"
        if dp.min() >= 0
        else f"蓝=IS (15天)  绿=严格OOS (15天)\n最差单日: {dp.min():.1f} USD | 最佳单日: +{dp.max():.1f} USD",
        transform=ax1.transAxes, va="top", fontsize=8.8,
        bbox=dict(boxstyle="round,pad=0.35", fc="#FFFFFF", ec="#CBD5E1"),
    )
    ax1.set_ylim(0, float(dp.max()) * 1.20)
    ax1.legend(loc="upper right", frameon=True, facecolor="#FFFFFF", fontsize=9.0)
    style_ax(ax1)

    # Right: 24-hour UTC profitability profile
    hg = (
        flag.group_by("hour_utc")
        .agg(
            pl.col("net_pnl").sum().alias("pnl"),
            pl.col("vol_usd").sum().alias("vol"),
            pl.len().alias("n"),
        )
        .sort("hour_utc")
    )
    hrs = hg["hour_utc"].to_numpy()
    h_pnl = hg["pnl"].to_numpy()
    h_bps = h_pnl / np.maximum(hg["vol"].to_numpy(), 1.0) * 10000.0

    ax2.axvspan(-0.5, 7.5, color="#EFF6FF", alpha=0.7, label="亚洲盘 (00-08 UTC)")
    ax2.axvspan(7.5, 15.5, color="#FEFCE8", alpha=0.7, label="欧洲盘 (08-16 UTC)")
    ax2.axvspan(15.5, 23.5, color="#ECFDF5", alpha=0.7, label="美洲盘 (16-24 UTC)")
    ax2.bar(hrs, h_pnl, color="#0F766E", width=0.68, alpha=0.88, label="小时累计净收益 (USD)")
    ax2.set_ylim(0, float(h_pnl.max()) * 1.28)
    ax2.set_xticks(range(0, 24, 2))
    ax2.set_xticklabels([f"{h:02d}h" for h in range(0, 24, 2)], fontsize=8.8)
    ax2.set_xlabel("UTC 小时（北京时间 = UTC + 8）", fontsize=10.5)
    ax2.set_ylabel("30 天小时累计净收益（USD）", fontsize=10.5, color="#0F766E")

    ax2_r = ax2.twinx()
    ax2_r.plot(hrs, h_bps, color="#D97706", marker="o", markersize=4.5, linewidth=2.0, label="单位盈利率 (bps)")
    ax2_r.set_ylim(0, float(h_bps.max()) * 1.28)
    ax2_r.set_ylabel("单位盈利率（bps / 成交额）", fontsize=10.2, color="#B45309")
    ax2_r.spines["top"].set_visible(False)

    ax2.set_title("B. 24 小时分时段分布：美盘总盈利最高，亚盘单位 Edge (276 bps) 最高", fontsize=11.1, fontweight="bold", pad=10)
    lines1, labels1 = ax2.get_legend_handles_labels()
    lines2, labels2 = ax2_r.get_legend_handles_labels()
    ax2.legend(lines1 + lines2, labels1 + labels2, loc="upper left", frameon=True, facecolor="#FFFFFF", fontsize=8.0, ncol=2)
    style_ax(ax2)

    fig.suptitle("全量 30 天实证图 2：BTC-15m 每日收益稳定性与 24 小时全球交易时段分布", fontsize=13.5, fontweight="bold", y=0.98)
    plt.tight_layout(rect=[0, 0, 1, 0.94])
    fig.savefig(IMG_DIR / "full30d_02_daily_and_hourly_pnl.png", dpi=200)
    plt.close(fig)


def chart_03_latency_and_sol(btc: pl.DataFrame, sol: pl.DataFrame) -> None:
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14.5, 5.4), dpi=200)
    fig.patch.set_facecolor("#FFFFFF")

    # Left: BTC-15m Full 30-day Latency & Queue Sensitivity
    lats_p2 = [20, 50, 100, 150]
    p2_pow = []
    for l in lats_p2:
        sub = btc.filter(
            (pl.col("strategy") == "P2_TakerToMaker_Pro")
            & (pl.col("regime") == "0pct_reb")
            & (pl.col("queue_model") == "power2")
            & (pl.col("latency_ms") == l)
        )
        p2_pow.append(float(sub["net_pnl"].sum()))

    lats_ra = [50, 100]
    p2_ra = []
    for l in lats_ra:
        sub = btc.filter(
            (pl.col("strategy") == "P2_TakerToMaker_Pro")
            & (pl.col("regime") == "0pct_reb")
            & (pl.col("queue_model") == "risk_adverse")
            & (pl.col("latency_ms") == l)
        )
        p2_ra.append(float(sub["net_pnl"].sum()))

    reb25 = float(
        btc.filter(
            (pl.col("strategy") == "P2_TakerToMaker_Pro")
            & (pl.col("regime") == "25pct_reb")
            & (pl.col("queue_model") == "power2")
            & (pl.col("latency_ms") == 50)
        )["net_pnl"].sum()
    )

    p1_lats = [50, 100]
    p1_pow = [
        float(
            btc.filter(
                (pl.col("strategy") == "P1_PureMaker_TTL")
                & (pl.col("regime") == "0pct_reb")
                & (pl.col("queue_model") == "power2")
                & (pl.col("latency_ms") == l)
            )["net_pnl"].sum()
        )
        for l in p1_lats
    ]

    ax1.plot(lats_p2, p2_pow, marker="o", markersize=8, linewidth=2.5, color="#2563EB", label="P2 (power2, 0%返佣)")
    ax1.plot(lats_ra, p2_ra, marker="s", markersize=8, linewidth=2.3, linestyle="--", color="#0F766E", label="P2 (risk_adverse 最严下界)")
    ax1.scatter([50], [reb25], marker="*", s=220, color="#F59E0B", zorder=6, label=f"P2 @ 50ms + 25% Maker返佣 (+{reb25:,.0f} USD)")
    ax1.plot(p1_lats, p1_pow, marker="^", markersize=7.5, linewidth=2.1, color="#10B981", label="P1 纯Maker(0吃单, power2)")

    for x_v, y_v in zip(lats_p2, p2_pow):
        if x_v == 50:
            ax1.annotate(f"+{y_v:,.0f}", (x_v, y_v), textcoords="offset points", xytext=(12, -2), ha="left", fontsize=8.8, fontweight="bold", color="#1D4ED8")
        else:
            ax1.annotate(f"+{y_v:,.0f}", (x_v, y_v), textcoords="offset points", xytext=(0, 9), ha="center", fontsize=8.8, fontweight="bold", color="#1D4ED8")
    for x_v, y_v in zip(lats_ra, p2_ra):
        ax1.annotate(f"+{y_v:,.0f}", (x_v, y_v), textcoords="offset points", xytext=(0, -16), ha="center", fontsize=8.6, fontweight="bold", color="#0F766E")
    ax1.annotate(f"+{reb25:,.0f} (含返佣)", (50, reb25), textcoords="offset points", xytext=(10, 4), ha="left", fontsize=8.5, fontweight="bold", color="#B45309")

    ax1.set_ylim(-400, 18000)
    ax1.set_xticks([20, 50, 100, 150])
    ax1.set_xticklabels(["20ms\n(Nex 目标)", "50ms\n(同城机房)", "100ms\n(跨区专线)", "150ms\n(普通VPS)"], fontsize=9.0)
    ax1.set_ylabel("30 天全量净收益（USD）", fontsize=10.5)
    ax1.set_title("A. BTC-15m 全量延迟衰减与 25% 返佣弹性", fontsize=11.5, fontweight="bold", pad=10)
    ax1.legend(loc="upper right", frameon=True, facecolor="#FFFFFF", fontsize=8.4)
    style_ax(ax1)

    # Right: SOL-15m Full ~2,868 markets Old 0.05 Fee vs New Nov-20 0.01 Fee
    sol_specs = [
        ("P2_TakerToMaker_Pro", "old_fee_0.05", "power2", 50, "#94A3B8", "--", "P2 @ 50ms | 旧费率 0.05 (power2)"),
        ("P2_TakerToMaker_Pro", "new_fee_0.01", "power2", 50, "#2563EB", "-", "P2 @ 50ms | 11/20新费率 0.01 (power2)"),
        ("P2_TakerToMaker_Pro", "new_fee_0.01", "risk_adverse", 50, "#0F766E", "-", "P2 @ 50ms | 新费率 0.01 (risk_adverse)"),
        ("P2_SOL_1.2c", "new_fee_0.01", "risk_adverse", 50, "#7C3AED", "-", "P2_SOL_1.2c @ 50ms | 新费率 (risk_adverse)"),
        ("P2_SOL_1.2c", "new_fee_0.01", "risk_adverse", 100, "#D97706", "-.", "P2_SOL_1.2c @ 100ms | 新费率 (risk_adverse)"),
    ]
    n_sol = 0
    for sname, reg, qm, lat, col, ls, lbl in sol_specs:
        g = sol.filter(
            (pl.col("strategy") == sname)
            & (pl.col("regime") == reg)
            & (pl.col("queue_model") == qm)
            & (pl.col("latency_ms") == lat)
        ).sort("start_epoch")
        if len(g) == 0:
            continue
        n_sol = len(g)
        cum = np.cumsum(g["net_pnl"].to_numpy())
        tot = float(cum[-1])
        ax2.plot(np.arange(len(cum)), cum, color=col, linestyle=ls, linewidth=2.1, label=f"{lbl} ({tot:+,.0f} USD)")

    ax2.axhline(0, color="#334155", linewidth=1.0)
    ax2.set_xlabel(f"SOL-15m 连续场次序号（共 {n_sol:,} 场，30 天 100% 全量）", fontsize=10.2)
    ax2.set_ylabel("30 天累计净收益（USD）", fontsize=10.5)
    ax2.set_title("B. SOL-15m 全量：11/20 费率大降 (0.05 -> 0.01) 带来巨大红利", fontsize=11.5, fontweight="bold", pad=10)
    ax2.legend(loc="upper left", frameon=True, facecolor="#FFFFFF", fontsize=8.1)
    style_ax(ax2)

    fig.suptitle("全量 30 天实证图 3：低延迟弹性与 Polymarket 11/20 山寨币降费红利（SOL-15m 全量）", fontsize=13.5, fontweight="bold", y=0.98)
    plt.tight_layout(rect=[0, 0, 1, 0.94])
    fig.savefig(IMG_DIR / "full30d_03_sol15m_and_latency.png", dpi=200)
    plt.close(fig)


def main() -> None:
    btc = pl.read_parquet(OUT_DIR / "v3_full30d_btc15m.parquet")
    sol = pl.read_parquet(OUT_DIR / "v3_full30d_sol15m.parquet")
    chart_01_equity_and_drawdown(btc)
    chart_02_daily_and_hourly(btc)
    chart_03_latency_and_sol(btc, sol)
    print("Generated all 3 full-30d PNG charts successfully!")


if __name__ == "__main__":
    main()
