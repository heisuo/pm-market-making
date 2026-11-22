"""
深度分析 30 天 100% 全量无抽样回测结果：
  - outputs/v3_full30d_btc15m.parquet (~2,869 场)
  - outputs/v3_full30d_sol15m.parquet (~2,868 场)
并与之前 480 场分层抽样 (outputs/v3_poly_30d.parquet) 做精确偏差核对。
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import polars as pl

ROOT = Path(__file__).resolve().parent.parent
OUT_DIR = ROOT / "outputs"


def calc_metrics(df: pl.DataFrame, groups: list[str], split_mode: str = "FULL_30D") -> pl.DataFrame:
    sub_all = df if split_mode == "FULL_30D" else df.filter(pl.col("split") == split_mode.split("_")[0])
    out = []
    for keys, g in sub_all.group_by(groups):
        g = g.sort("start_epoch")
        m_pnl = g["net_pnl"].to_numpy()
        m_cum = np.cumsum(m_pnl)
        m_peak = np.maximum.accumulate(np.concatenate(([0.0], m_cum)))[1:]
        m_dd_arr = m_peak - m_cum
        m_dd = float(np.max(m_dd_arr)) if len(m_cum) else 0.0

        dg = g.group_by("date").agg(
            pl.col("net_pnl").sum().alias("dp"),
            pl.col("vol_usd").sum().alias("dv"),
            pl.len().alias("n_mkts"),
        ).sort("date")
        d_pnl = dg["dp"].to_numpy()
        d_cum = np.cumsum(d_pnl)
        d_peak = np.maximum.accumulate(np.concatenate(([0.0], d_cum)))[1:]
        d_dd = float(np.max(d_peak - d_cum)) if len(d_cum) else 0.0
        sd = float(np.std(d_pnl, ddof=1)) if len(d_pnl) > 1 else 0.0
        d_sh = (float(np.mean(d_pnl)) / sd * np.sqrt(365.0)) if sd > 1e-9 else 0.0

        tot = float(m_pnl.sum())
        vol = float(g["vol_usd"].sum())
        sh = float(g["vol_shares"].sum()) if "vol_shares" in g.columns else 0.0
        out.append(
            {
                "period": split_mode,
                "strategy": keys[0],
                "regime": keys[1],
                "queue": keys[2],
                "lat": keys[3],
                "mkts": len(g),
                "gross": round(float(g["gross_pnl"].sum()), 1),
                "fee": round(float(g["fee"].sum()), 1),
                "net_pnl": round(tot, 1),
                "pnl_per_mkt": round(tot / max(len(g), 1), 3),
                "bps": round(tot / max(vol, 1.0) * 10000.0, 1),
                "dSharpe": round(d_sh, 2),
                "mktMDD": round(m_dd, 1),
                "dayMDD": round(d_dd, 1),
                "PnL_mMDD": round(tot / m_dd, 1) if m_dd > 1e-6 else 999.0,
                "worst_day": round(float(np.min(d_pnl)), 1) if len(d_pnl) else 0.0,
                "best_day": round(float(np.max(d_pnl)), 1) if len(d_pnl) else 0.0,
                "worst_mkt": round(float(np.min(m_pnl)), 1) if len(m_pnl) else 0.0,
                "dayWin": round(float(np.mean(d_pnl > 0)), 3),
                "mktWin": round(float(np.mean(m_pnl > 0)), 3),
                "vol_usd_k": round(vol / 1000.0, 1),
                "shares_k": round(sh / 1000.0, 1),
                "wvol_est_k": round(sh * 0.20 / 1000.0, 1),
                "fills": int(g["fills"].sum()),
                "end_q": round(float(g["pos_end"].abs().mean()), 2),
                "max_q": round(float(g["max_pos"].max()), 1),
            }
        )
    return pl.DataFrame(out).sort(["strategy", "regime", "queue", "lat"])


def main() -> None:
    pl.Config.set_tbl_cols(30)
    pl.Config.set_tbl_rows(80)
    pl.Config.set_tbl_width_chars(300)

    btc = pl.read_parquet(OUT_DIR / "v3_full30d_btc15m.parquet")
    sol = pl.read_parquet(OUT_DIR / "v3_full30d_sol15m.parquet")
    groups = ["strategy", "regime", "queue_model", "latency_ms"]

    for name, df in [("BTC-15m FULL", btc), ("SOL-15m FULL", sol)]:
        for split in ("FULL_30D", "IS_15D", "OOS_15D"):
            print(f"\n=== {name} | {split} ===")
            print(calc_metrics(df, groups, split))

    # 1. Sample vs Full Bias Verification
    samp_path = OUT_DIR / "v3_poly_30d.parquet"
    if samp_path.exists():
        samp = pl.read_parquet(samp_path).filter(pl.col("series") == "btc-15m")
        print("\n=== SAMPLE (480 mkts) vs 100% FULL (~2,869 mkts) BIAS CHECK (BTC-15m) ===")
        comp_rows = []
        for s_name, reg, qm, lat in [
            ("P1_PureMaker_TTL", "0pct_reb", "power2", 50),
            ("P2_TakerToMaker_Pro", "0pct_reb", "power2", 50),
            ("P2_TakerToMaker_Pro", "0pct_reb", "risk_adverse", 50),
            ("P2_TakerToMaker_Pro", "0pct_reb", "risk_adverse", 100),
            ("P3_Hybrid_MM_Pro", "0pct_reb", "power2", 50),
        ]:
            gs = samp.filter(
                (pl.col("strategy") == s_name)
                & (pl.col("regime") == reg)
                & (pl.col("queue_model") == qm)
                & (pl.col("latency_ms") == lat)
            )
            gf = btc.filter(
                (pl.col("strategy") == s_name)
                & (pl.col("regime") == reg)
                & (pl.col("queue_model") == qm)
                & (pl.col("latency_ms") == lat)
            )
            if len(gs) == 0 or len(gf) == 0:
                continue
            s_pm = float(gs["net_pnl"].mean())
            f_pm = float(gf["net_pnl"].mean())
            s_bps = float(gs["net_pnl"].sum()) / max(float(gs["vol_usd"].sum()), 1.0) * 10000.0
            f_bps = float(gf["net_pnl"].sum()) / max(float(gf["vol_usd"].sum()), 1.0) * 10000.0
            comp_rows.append(
                {
                    "config": f"{s_name}@{lat}ms({qm[:4]})",
                    "samp_mkts": len(gs),
                    "full_mkts": len(gf),
                    "samp_pnl": round(float(gs["net_pnl"].sum()), 1),
                    "samp_x_ratio": round(float(gs["net_pnl"].sum()) * (len(gf) / len(gs)), 1),
                    "full_pnl_TRUE": round(float(gf["net_pnl"].sum()), 1),
                    "diff_pct": round((f_pm / s_pm - 1.0) * 100.0, 2) if abs(s_pm) > 1e-9 else 0.0,
                    "samp_bps": round(s_bps, 1),
                    "full_bps": round(f_bps, 1),
                }
            )
        print(pl.DataFrame(comp_rows))

    # 2. UTC Session Breakdown for Flagship P2 @ 50ms (risk_adverse) and P1 @ 50ms (power2)
    print("\n=== UTC SESSION BREAKDOWN (BTC-15m FULL 30D) ===")
    for s_name, qm in [("P2_TakerToMaker_Pro", "risk_adverse"), ("P1_PureMaker_TTL", "power2")]:
        g = btc.filter(
            (pl.col("strategy") == s_name)
            & (pl.col("regime") == "0pct_reb")
            & (pl.col("queue_model") == qm)
            & (pl.col("latency_ms") == 50)
        ).with_columns(
            pl.when(pl.col("hour_utc") < 8)
            .then(pl.lit("Asia (00-08 UTC)"))
            .when(pl.col("hour_utc") < 16)
            .then(pl.lit("Europe (08-16 UTC)"))
            .otherwise(pl.lit("US (16-24 UTC)"))
            .alias("session")
        )
        sess = (
            g.group_by("session")
            .agg(
                pl.len().alias("mkts"),
                pl.col("net_pnl").sum().round(1).alias("net_pnl"),
                pl.col("net_pnl").mean().round(3).alias("pnl_per_mkt"),
                (pl.col("net_pnl").sum() / pl.col("vol_usd").sum() * 10000.0).round(1).alias("bps"),
                (pl.col("vol_usd").sum() / 1000.0).round(1).alias("vol_k"),
                (pl.col("net_pnl") > 0).mean().round(3).alias("mktWin"),
            )
            .sort("session")
        )
        print(f"\n--- {s_name} @ 50ms ({qm}) ---")
        print(sess)

    # 3. Worst 5 markets & daily breakdown for flagship P2 @ 50ms (risk_adverse)
    flag = btc.filter(
        (pl.col("strategy") == "P2_TakerToMaker_Pro")
        & (pl.col("regime") == "0pct_reb")
        & (pl.col("queue_model") == "risk_adverse")
        & (pl.col("latency_ms") == 50)
    )
    print("\n=== WORST 8 SINGLE MARKETS (P2 @ 50ms risk_adverse) ===")
    print(
        flag.sort("net_pnl")
        .head(8)
        .select(["date", "hour_utc", "market_id", "gross_pnl", "fee", "net_pnl", "fills", "vol_usd", "pos_end", "max_pos"])
    )

    print("\n=== ALL 30 DAILY PNL (P2 @ 50ms risk_adverse vs P1 @ 50ms power2) ===")
    d_p2 = flag.group_by(["date", "split"]).agg(
        pl.len().alias("mkts"),
        pl.col("net_pnl").sum().round(1).alias("P2_50ms_ra"),
        (pl.col("vol_usd").sum() / 1000.0).round(1).alias("P2_vol_k"),
    )
    d_p1 = (
        btc.filter(
            (pl.col("strategy") == "P1_PureMaker_TTL")
            & (pl.col("regime") == "0pct_reb")
            & (pl.col("queue_model") == "power2")
            & (pl.col("latency_ms") == 50)
        )
        .group_by("date")
        .agg(pl.col("net_pnl").sum().round(1).alias("P1_50ms_p2"))
    )
    print(d_p2.join(d_p1, on="date").sort("date"))


if __name__ == "__main__":
    main()
