"""
读取 30 天真实回测结果与成交微结构统计，生成 6 张高分辨率中文实证图表（PNG 300dpi），
保存到 docs/images/bt_*.png，供回测报告直接引用。

输入：
  outputs/poly_30d_trade_daily.parquet
  outputs/poly_30d_markout.parquet
  outputs/poly_30d_results.parquet
  outputs/predict_30d_results.parquet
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

PALETTE = {
    "M1_Symmetric": "#EF4444",
    "M2_AS_Skew": "#F59E0B",
    "M3_MicroOBI_AS": "#7C3AED",
    "M4_OracleBS_AS": "#2563EB",
}
MODEL_LABELS = {
    "M1_Symmetric": "M1 纯对称挂单",
    "M2_AS_Skew": "M2 AS库存偏斜",
    "M3_MicroOBI_AS": "M3 微价格+OBI+AS",
    "M4_OracleBS_AS": "M4 Chainlink二元BS+AS",
}


def style_ax(ax) -> None:
    ax.set_facecolor("#F8FAFC")
    ax.grid(True, linestyle="--", alpha=0.45, color="#CBD5E1")
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.spines["left"].set_color("#94A3B8")
    ax.spines["bottom"].set_color("#94A3B8")


def chart_01_poly_trade_volume_and_markout() -> None:
    df_d = pl.read_parquet(OUT_DIR / "poly_30d_trade_daily.parquet")
    df_m = pl.read_parquet(OUT_DIR / "poly_30d_markout.parquet")

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14, 5.4), dpi=200)
    fig.patch.set_facecolor("#FFFFFF")

    # 左图：30 天每日成交额（百万美元）
    colors = {"btc-5m": "#2563EB", "btc-15m": "#F59E0B", "sol-15m": "#10B981"}
    labels = {"btc-5m": "BTC 5m", "btc-15m": "BTC 15m", "sol-15m": "SOL 15m"}
    dates = sorted(df_d["date"].unique().to_list())
    x = np.arange(len(dates))

    for s in ["btc-5m", "btc-15m", "sol-15m"]:
        sub = df_d.filter(pl.col("series") == s).sort("date")
        vols = [v / 1e6 for v in sub["volume_usd"].to_list()]
        ax1.plot(x[: len(vols)], vols, marker="o", markersize=3.5, linewidth=2.2, color=colors[s], label=labels[s])

    ax1.set_title("A. Polymarket 30天每日成交额（全量无抽样）", fontsize=13, fontweight="bold", pad=10)
    ax1.set_ylabel("日成交额（百万美元）", fontsize=11)
    tick_idx = list(range(0, len(dates), 5)) + [len(dates) - 1]
    ax1.set_xticks(tick_idx)
    ax1.set_xticklabels([dates[i][5:] for i in tick_idx], fontsize=9.5)
    ax1.legend(frameon=True, facecolor="#FFFFFF")
    style_ax(ax1)

    # 右图：Maker 真实逆向选择 Markout 曲线（1s ~ 60s，单位：美分/股）
    horizons = ["1s", "5s", "15s", "30s", "60s"]
    xh = np.arange(len(horizons))
    for s in ["btc-5m", "btc-15m", "sol-15m"]:
        sub = df_m.filter((pl.col("series") == s) & (pl.col("metric_type") == "horizon"))
        mp = dict(zip(sub["key"].to_list(), sub["mean_cents"].to_list()))
        ys = [mp.get(h, 0.0) for h in horizons]
        ax2.plot(xh, ys, marker="o", markersize=6, linewidth=2.5, color=colors[s], label=labels[s])
        for xi, yi in zip(xh, ys):
            ax2.annotate(f"{yi:+.2f}¢", (xi, yi), textcoords="offset points", xytext=(0, 8 if yi >= 0 else -14),
                         ha="center", fontsize=8.5, color=colors[s], fontweight="bold")

    ax2.axhline(0, color="#334155", linewidth=1.3)
    ax2.set_title("B. 真实成交后的 Maker 逆向选择（Markout 曲线，负值=被毒流量收割）", fontsize=12.2, fontweight="bold", pad=10)
    ax2.set_ylabel("成交后平均价格不利偏离（美分/股）", fontsize=11)
    ax2.set_xticks(xh)
    ax2.set_xticklabels(horizons, fontsize=10)
    ax2.legend(frameon=True, facecolor="#FFFFFF")
    style_ax(ax2)

    fig.suptitle("实证图 1：Polymarket 30 天真实成交量与做市商逆向选择（2026-10-22 ~ 11-20）", fontsize=15, fontweight="bold", y=0.98)
    plt.tight_layout(rect=[0, 0, 1, 0.94])
    fig.savefig(IMG_DIR / "bt_01_poly_volume_markout.png", dpi=200)
    plt.close(fig)


def chart_02_poly_models_pnl() -> None:
    df = pl.read_parquet(OUT_DIR / "poly_30d_results.parquet")
    fig, axes = plt.subplots(1, 2, figsize=(14, 5.5), dpi=200)
    fig.patch.set_facecolor("#FFFFFF")

    for ax, series, title_s in zip(
        axes,
        ["btc-15m", "sol-15m"],
        ["A. Polymarket BTC 15m（150ms 延迟，0% 返佣）", "B. Polymarket SOL 15m（150ms 延迟，0% 返佣）"],
    ):
        sub = df.filter(
            (pl.col("series") == series)
            & (pl.col("latency_ms") == 150)
            & (pl.col("regime") == "no_rebate")
        )
        if len(sub) == 0:
            continue
        dates = sorted(sub["date"].unique().to_list())
        x = np.arange(len(dates))
        for m_name in ["M1_Symmetric", "M2_AS_Skew", "M3_MicroOBI_AS", "M4_OracleBS_AS"]:
            ms = (
                sub.filter(pl.col("strategy") == m_name)
                .group_by("date")
                .agg(pl.col("net_pnl").sum().alias("dpnl"))
                .sort("date")
            )
            mp = dict(zip(ms["date"].to_list(), ms["dpnl"].to_list()))
            cum = np.cumsum([mp.get(d, 0.0) for d in dates])
            ax.plot(x, cum, linewidth=2.4, color=PALETTE[m_name], label=f"{MODEL_LABELS[m_name]} ({cum[-1]:+.1f}$)")

        ax.axhline(0, color="#334155", linewidth=1.2)
        ax.set_title(title_s, fontsize=12.5, fontweight="bold", pad=10)
        ax.set_ylabel("30 天累计净盈亏（USD）", fontsize=11)
        tick_idx = list(range(0, len(dates), max(1, len(dates) // 6)))
        if tick_idx[-1] != len(dates) - 1:
            tick_idx.append(len(dates) - 1)
        ax.set_xticks(tick_idx)
        ax.set_xticklabels([dates[i][5:] for i in tick_idx], fontsize=9.5)
        ax.legend(frameon=True, facecolor="#FFFFFF", fontsize=9.5)
        style_ax(ax)

    fig.suptitle("实证图 2：Polymarket 30 天四大经典做市模型累计收益对比（单边挂单 20 股，上限 100 股）", fontsize=14.5, fontweight="bold", y=0.98)
    plt.tight_layout(rect=[0, 0, 1, 0.94])
    fig.savefig(IMG_DIR / "bt_02_poly_models_equity.png", dpi=200)
    plt.close(fig)


def chart_03_predict_models_pnl() -> None:
    df = pl.read_parquet(OUT_DIR / "predict_30d_results.parquet")
    fig, axes = plt.subplots(1, 2, figsize=(14, 5.5), dpi=200)
    fig.patch.set_facecolor("#FFFFFF")

    for ax, series, title_s in zip(
        axes,
        ["btc-5m", "btc-15m"],
        ["A. Predict.fun BTC 5m（300ms，含 25% 返佣）", "B. Predict.fun BTC 15m（300ms，含 25% 返佣）"],
    ):
        sub = df.filter(
            (pl.col("series") == series)
            & (pl.col("latency_ms") == 300)
            & (pl.col("regime") == "rebate_25pct")
        )
        if len(sub) == 0:
            continue
        dates = sorted(sub["date"].unique().to_list())
        x = np.arange(len(dates))
        for m_name in ["M1_Symmetric", "M2_AS_Skew", "M3_MicroOBI_AS", "M4_OracleBS_AS"]:
            ms = (
                sub.filter(pl.col("strategy") == m_name)
                .group_by("date")
                .agg(pl.col("net_pnl").sum().alias("dpnl"))
                .sort("date")
            )
            mp = dict(zip(ms["date"].to_list(), ms["dpnl"].to_list()))
            cum = np.cumsum([mp.get(d, 0.0) for d in dates])
            ax.plot(x, cum, linewidth=2.4, color=PALETTE[m_name], label=f"{MODEL_LABELS[m_name]} ({cum[-1]:+.1f}$)")

        ax.axhline(0, color="#334155", linewidth=1.2)
        ax.set_title(title_s, fontsize=12.5, fontweight="bold", pad=10)
        ax.set_ylabel("30 天累计净盈亏（USD）", fontsize=11)
        tick_idx = list(range(0, len(dates), max(1, len(dates) // 6)))
        if tick_idx[-1] != len(dates) - 1:
            tick_idx.append(len(dates) - 1)
        ax.set_xticks(tick_idx)
        ax.set_xticklabels([dates[i][5:] for i in tick_idx], fontsize=9.5)
        ax.legend(frameon=True, facecolor="#FFFFFF", fontsize=9.5)
        style_ax(ax)

    fig.suptitle("实证图 3：Predict.fun 30 天四大经典做市模型累计收益对比（480 个真实市场，含 25% 即时返佣）", fontsize=14.5, fontweight="bold", y=0.98)
    plt.tight_layout(rect=[0, 0, 1, 0.94])
    fig.savefig(IMG_DIR / "bt_03_predict_models_equity.png", dpi=200)
    plt.close(fig)


def chart_04_rebate_and_latency_sensitivity() -> None:
    df_poly = pl.read_parquet(OUT_DIR / "poly_30d_results.parquet")
    df_pred = pl.read_parquet(OUT_DIR / "predict_30d_results.parquet")

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14, 5.4), dpi=200)
    fig.patch.set_facecolor("#FFFFFF")

    # 左图：返佣对净收益的影响（M3_MicroOBI_AS 在 0% 返佣 vs 25% 返佣下的单位收益 bps）
    groups = [
        ("Poly\nBTC-15m", df_poly.filter((pl.col("series") == "btc-15m") & (pl.col("latency_ms") == 150) & (pl.col("strategy") == "M3_MicroOBI_AS"))),
        ("Poly\nSOL-15m", df_poly.filter((pl.col("series") == "sol-15m") & (pl.col("latency_ms") == 150) & (pl.col("strategy") == "M3_MicroOBI_AS"))),
        ("Predict\nBTC-5m", df_pred.filter((pl.col("series") == "btc-5m") & (pl.col("latency_ms") == 300) & (pl.col("strategy") == "M3_MicroOBI_AS"))),
        ("Predict\nBTC-15m", df_pred.filter((pl.col("series") == "btc-15m") & (pl.col("latency_ms") == 300) & (pl.col("strategy") == "M3_MicroOBI_AS"))),
    ]

    no_reb = []
    with_reb = []
    g_labels = []
    for lbl, sub in groups:
        g_labels.append(lbl)
        s0 = sub.filter(pl.col("regime") == "no_rebate")
        s1 = sub.filter(pl.col("regime") == "rebate_25pct")
        v0 = float(s0["trading_value"].sum()) if len(s0) else 1.0
        v1 = float(s1["trading_value"].sum()) if len(s1) else 1.0
        no_reb.append(float(s0["net_pnl"].sum()) / max(v0, 1.0) * 10000.0 if len(s0) else 0.0)
        with_reb.append(float(s1["net_pnl"].sum()) / max(v1, 1.0) * 10000.0 if len(s1) else 0.0)

    xg = np.arange(len(g_labels))
    w = 0.34
    b1 = ax1.bar(xg - w / 2, no_reb, w, color="#94A3B8", label="0% 返佣（裸做市）")
    b2 = ax1.bar(xg + w / 2, with_reb, w, color="#10B981", label="25% Maker 返佣")
    for bars in (b1, b2):
        for bar in bars:
            yv = bar.get_height()
            ax1.annotate(f"{yv:+.0f}", (bar.get_x() + bar.get_width() / 2, yv),
                         textcoords="offset points", xytext=(0, 5 if yv >= 0 else -13),
                         ha="center", fontsize=8.8, fontweight="bold")
    ax1.axhline(0, color="#334155", linewidth=1.2)
    ax1.set_xticks(xg)
    ax1.set_xticklabels(g_labels, fontsize=10)
    ax1.set_ylabel("单位成交额净收益（bps）", fontsize=11)
    ax1.set_title("A. 返佣规则的决定性作用（M3 模型：0% vs 25% 返佣）", fontsize=12.2, fontweight="bold", pad=10)
    ax1.legend(frameon=True, facecolor="#FFFFFF")
    style_ax(ax1)

    # 右图：延迟压力测试（M4 模型在不同延迟下的总盈亏）
    poly_lats = [20, 150, 500]
    p_btc = []
    p_sol = []
    for lat in poly_lats:
        sb = df_poly.filter((pl.col("series") == "btc-15m") & (pl.col("latency_ms") == lat) & (pl.col("strategy") == "M4_OracleBS_AS") & (pl.col("regime") == "no_rebate"))
        ss = df_poly.filter((pl.col("series") == "sol-15m") & (pl.col("latency_ms") == lat) & (pl.col("strategy") == "M4_OracleBS_AS") & (pl.col("regime") == "no_rebate"))
        p_btc.append(float(sb["net_pnl"].sum()) if len(sb) else 0.0)
        p_sol.append(float(ss["net_pnl"].sum()) if len(ss) else 0.0)

    xl = np.arange(len(poly_lats))
    ax2.plot(xl, p_btc, marker="s", markersize=7, linewidth=2.6, color="#2563EB", label="Poly BTC-15m (0% 返佣)")
    ax2.plot(xl, p_sol, marker="o", markersize=7, linewidth=2.6, color="#10B981", label="Poly SOL-15m (0% 返佣)")
    for xi, (yb, ys) in enumerate(zip(p_btc, p_sol)):
        ax2.annotate(f"{yb:+.1f}$", (xi, yb), textcoords="offset points", xytext=(0, 9), ha="center", fontsize=9, color="#2563EB", fontweight="bold")
        ax2.annotate(f"{ys:+.1f}$", (xi, ys), textcoords="offset points", xytext=(0, -15), ha="center", fontsize=9, color="#10B981", fontweight="bold")

    ax2.axhline(0, color="#334155", linewidth=1.2)
    ax2.set_xticks(xl)
    ax2.set_xticklabels(["20ms\n(Nex 目标)", "150ms\n(现行标准)", "500ms\n(拥堵尾延迟)"], fontsize=10)
    ax2.set_ylabel("30 天累计净盈亏（USD）", fontsize=11)
    ax2.set_title("B. 延迟敏感性压测（M4 模型在 Polymarket 不同延迟下）", fontsize=12.2, fontweight="bold", pad=10)
    ax2.legend(frameon=True, facecolor="#FFFFFF")
    style_ax(ax2)

    fig.suptitle("实证图 4：返佣制度与网络延迟如何决定做市生死", fontsize=14.5, fontweight="bold", y=0.98)
    plt.tight_layout(rect=[0, 0, 1, 0.94])
    fig.savefig(IMG_DIR / "bt_04_rebate_latency_stress.png", dpi=200)
    plt.close(fig)


def chart_05_spread_depth_microstructure() -> None:
    df_poly = pl.read_parquet(OUT_DIR / "poly_30d_results.parquet")
    df_pred = pl.read_parquet(OUT_DIR / "predict_30d_results.parquet")

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14, 5.2), dpi=200)
    fig.patch.set_facecolor("#FFFFFF")

    # 取每个市场唯一一条（M2）汇总微结构
    datasets = [
        ("Poly BTC-15m", df_poly.filter((pl.col("series") == "btc-15m") & (pl.col("strategy") == "M2_AS_Skew") & (pl.col("regime") == "no_rebate") & (pl.col("latency_ms") == 150))),
        ("Poly SOL-15m", df_poly.filter((pl.col("series") == "sol-15m") & (pl.col("strategy") == "M2_AS_Skew") & (pl.col("regime") == "no_rebate") & (pl.col("latency_ms") == 150))),
        ("Predict BTC-5m", df_pred.filter((pl.col("series") == "btc-5m") & (pl.col("strategy") == "M2_AS_Skew") & (pl.col("regime") == "no_rebate") & (pl.col("latency_ms") == 300))),
        ("Predict BTC-15m", df_pred.filter((pl.col("series") == "btc-15m") & (pl.col("strategy") == "M2_AS_Skew") & (pl.col("regime") == "no_rebate") & (pl.col("latency_ms") == 300))),
    ]

    lbls = [d[0] for d in datasets]
    sp_e = [float(d[1]["sp_early"].mean()) * 100 if len(d[1]) else 0 for d in datasets]
    sp_m = [float(d[1]["sp_mid"].mean()) * 100 if len(d[1]) else 0 for d in datasets]
    sp_l = [float(d[1]["sp_late"].mean()) * 100 if len(d[1]) else 0 for d in datasets]
    depths = [float(d[1]["depth5_usd"].mean()) if len(d[1]) else 0 for d in datasets]

    x = np.arange(len(lbls))
    w = 0.25
    ax1.bar(x - w, sp_e, w, color="#10B981", label="开盘前 25% 窗口")
    ax1.bar(x, sp_m, w, color="#2563EB", label="盘中主时段")
    ax1.bar(x + w, sp_l, w, color="#EF4444", label="临期最后 60 秒")
    for xi, (ve, vm, vl) in enumerate(zip(sp_e, sp_m, sp_l)):
        ax1.text(xi - w, ve + 0.12, f"{ve:.1f}¢", ha="center", fontsize=8)
        ax1.text(xi, vm + 0.12, f"{vm:.1f}¢", ha="center", fontsize=8)
        ax1.text(xi + w, vl + 0.12, f"{vl:.1f}¢", ha="center", fontsize=8, color="#DC2626", fontweight="bold")
    ax1.set_xticks(x)
    ax1.set_xticklabels(lbls, fontsize=9.8)
    ax1.set_ylabel("平均买卖价差（美分 ¢）", fontsize=11)
    ax1.set_title("A. 不同阶段平均价差（Poly 临期 0.001 tick 极端盘拉低全样本均值）", fontsize=11.3, fontweight="bold", pad=10)
    ax1.legend(frameon=True, facecolor="#FFFFFF")
    style_ax(ax1)

    bars = ax2.bar(x, depths, width=0.48, color=["#2563EB", "#10B981", "#F59E0B", "#7C3AED"])
    for b in bars:
        yv = b.get_height()
        ax2.text(b.get_x() + b.get_width() / 2, yv + max(depths) * 0.02, f"${yv:,.0f}", ha="center", fontsize=9.5, fontweight="bold")
    ax2.set_xticks(x)
    ax2.set_xticklabels(lbls, fontsize=9.8)
    ax2.set_ylabel("盘口前 5 档双边平均深度（USD）", fontsize=11)
    ax2.set_title("B. 盘口前 5 档平均流动性深度对比（决定资金容量）", fontsize=12, fontweight="bold", pad=10)
    style_ax(ax2)

    fig.suptitle("实证图 5：Polymarket vs Predict.fun 真实盘口价差与流动性深度体检", fontsize=14.5, fontweight="bold", y=0.98)
    plt.tight_layout(rect=[0, 0, 1, 0.94])
    fig.savefig(IMG_DIR / "bt_05_spread_depth_profile.png", dpi=200)
    plt.close(fig)


def chart_06_refinements_ablation() -> None:
    df_base = pl.read_parquet(OUT_DIR / "poly_30d_results.parquet")
    df_ref = pl.read_parquet(OUT_DIR / "poly_30d_refinements.parquet")

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14, 5.4), dpi=200)
    fig.patch.set_facecolor("#FFFFFF")

    def get_bps(df_sub, vol_col="trading_value"):
        v = float(df_sub[vol_col].sum())
        p = float(df_sub["net_pnl"].sum())
        return p / max(v, 1.0) * 10000.0

    def get_endq(df_sub, q_col="position_end"):
        return float(df_sub[q_col].abs().mean())

    labels = [
        "M1\n纯对称",
        "M2\nAS偏斜",
        "M3\n微价+OBI",
        "M4\n慢预言机BS",
        "M5\n一档BBO\n+平仓",
        "M6\n≥2¢过滤\n(0%返)",
        "M6\n≥2¢过滤\n(25%返)",
    ]
    btc_bps = [
        get_bps(df_base.filter((pl.col("series") == "btc-15m") & (pl.col("strategy") == "M1_Symmetric") & (pl.col("regime") == "no_rebate") & (pl.col("latency_ms") == 150))),
        get_bps(df_base.filter((pl.col("series") == "btc-15m") & (pl.col("strategy") == "M2_AS_Skew") & (pl.col("regime") == "no_rebate") & (pl.col("latency_ms") == 150))),
        get_bps(df_base.filter((pl.col("series") == "btc-15m") & (pl.col("strategy") == "M3_MicroOBI_AS") & (pl.col("regime") == "no_rebate") & (pl.col("latency_ms") == 150))),
        get_bps(df_base.filter((pl.col("series") == "btc-15m") & (pl.col("strategy") == "M4_OracleBS_AS") & (pl.col("regime") == "no_rebate") & (pl.col("latency_ms") == 150))),
        get_bps(df_ref.filter((pl.col("series") == "btc-15m") & (pl.col("variant") == "M5_BBO_TightAS_PowerQ_0reb")), "vol_usd"),
        get_bps(df_ref.filter((pl.col("series") == "btc-15m") & (pl.col("variant") == "M6_Spread2c_Filter_PowerQ_0reb")), "vol_usd"),
        get_bps(df_ref.filter((pl.col("series") == "btc-15m") & (pl.col("variant") == "M6_Spread2c_Filter_PowerQ_25reb")), "vol_usd"),
    ]
    sol_bps = [
        get_bps(df_base.filter((pl.col("series") == "sol-15m") & (pl.col("strategy") == "M1_Symmetric") & (pl.col("regime") == "no_rebate") & (pl.col("latency_ms") == 150))),
        get_bps(df_base.filter((pl.col("series") == "sol-15m") & (pl.col("strategy") == "M2_AS_Skew") & (pl.col("regime") == "no_rebate") & (pl.col("latency_ms") == 150))),
        get_bps(df_base.filter((pl.col("series") == "sol-15m") & (pl.col("strategy") == "M3_MicroOBI_AS") & (pl.col("regime") == "no_rebate") & (pl.col("latency_ms") == 150))),
        get_bps(df_base.filter((pl.col("series") == "sol-15m") & (pl.col("strategy") == "M4_OracleBS_AS") & (pl.col("regime") == "no_rebate") & (pl.col("latency_ms") == 150))),
        get_bps(df_ref.filter((pl.col("series") == "sol-15m") & (pl.col("variant") == "M5_BBO_TightAS_PowerQ_0reb")), "vol_usd"),
        get_bps(df_ref.filter((pl.col("series") == "sol-15m") & (pl.col("variant") == "M6_Spread2c_Filter_PowerQ_0reb")), "vol_usd"),
        get_bps(df_ref.filter((pl.col("series") == "sol-15m") & (pl.col("variant") == "M6_Spread2c_Filter_PowerQ_25reb")), "vol_usd"),
    ]

    x = np.arange(len(labels))
    w = 0.36
    b1 = ax1.bar(x - w / 2, btc_bps, w, color="#2563EB", label="Poly BTC-15m")
    b2 = ax1.bar(x + w / 2, sol_bps, w, color="#10B981", label="Poly SOL-15m")
    for bars in (b1, b2):
        for bar in bars:
            yv = bar.get_height()
            ax1.text(bar.get_x() + bar.get_width() / 2, yv - 18, f"{yv:.0f}", ha="center", va="top", fontsize=7.8, fontweight="bold")
    ax1.axhline(0, color="#334155", linewidth=1.2)
    ax1.set_ylim(min(min(btc_bps), min(sol_bps)) - 95, 40)
    ax1.set_xticks(x)
    ax1.set_xticklabels(labels, fontsize=8.5)
    ax1.set_ylabel("单位成交额净损益（bps）", fontsize=11)
    ax1.set_title("A. 策略消融实验：各优化手段对单位损益（bps）的影响", fontsize=11.8, fontweight="bold", pad=10)
    ax1.legend(frameon=True, facecolor="#FFFFFF", loc="lower right")
    style_ax(ax1)

    endq_btc = [
        get_endq(df_base.filter((pl.col("series") == "btc-15m") & (pl.col("strategy") == "M1_Symmetric") & (pl.col("regime") == "no_rebate") & (pl.col("latency_ms") == 150))),
        get_endq(df_base.filter((pl.col("series") == "btc-15m") & (pl.col("strategy") == "M2_AS_Skew") & (pl.col("regime") == "no_rebate") & (pl.col("latency_ms") == 150))),
        get_endq(df_base.filter((pl.col("series") == "btc-15m") & (pl.col("strategy") == "M3_MicroOBI_AS") & (pl.col("regime") == "no_rebate") & (pl.col("latency_ms") == 150))),
        get_endq(df_base.filter((pl.col("series") == "btc-15m") & (pl.col("strategy") == "M4_OracleBS_AS") & (pl.col("regime") == "no_rebate") & (pl.col("latency_ms") == 150))),
        get_endq(df_ref.filter((pl.col("series") == "btc-15m") & (pl.col("variant") == "M5_BBO_TightAS_PowerQ_0reb")), "pos_end"),
        get_endq(df_ref.filter((pl.col("series") == "btc-15m") & (pl.col("variant") == "M6_Spread2c_Filter_PowerQ_0reb")), "pos_end"),
        get_endq(df_ref.filter((pl.col("series") == "btc-15m") & (pl.col("variant") == "M6_Spread2c_Filter_PowerQ_25reb")), "pos_end"),
    ]
    bars_q = ax2.bar(x, endq_btc, width=0.52, color=["#EF4444", "#F59E0B", "#7C3AED", "#DC2626", "#2563EB", "#10B981", "#059669"])
    for bar in bars_q:
        yv = bar.get_height()
        ax2.text(bar.get_x() + bar.get_width() / 2, yv + 2.0, f"{yv:.1f}", ha="center", fontsize=9, fontweight="bold")
    ax2.set_ylim(0, max(endq_btc) + 14)
    ax2.set_xticks(x)
    ax2.set_xticklabels(labels, fontsize=8.5)
    ax2.set_ylabel("到期结算时平均残余净库存（股）", fontsize=11)
    ax2.set_title("B. 到期残余仓位控制（M5/M6 主动平仓将赌博敞口压至近 0）", fontsize=11.8, fontweight="bold", pad=10)
    style_ax(ax2)

    fig.suptitle("实证图 6：进阶消融实验——一档 BBO、价差过滤、排队模型与临期平仓的真实效果", fontsize=14, fontweight="bold", y=0.98)
    plt.tight_layout(rect=[0, 0, 1, 0.94])
    fig.savefig(IMG_DIR / "bt_06_refinements_ablation.png", dpi=200)
    plt.close(fig)


def main() -> None:
    chart_01_poly_trade_volume_and_markout()
    chart_02_poly_models_pnl()
    chart_03_predict_models_pnl()
    chart_04_rebate_and_latency_sensitivity()
    chart_05_spread_depth_microstructure()
    chart_06_refinements_ablation()
    for p in sorted(IMG_DIR.glob("bt_*.png")):
        print(f"Generated {p.name} ({p.stat().st_size:,} bytes)")


if __name__ == "__main__":
    main()
