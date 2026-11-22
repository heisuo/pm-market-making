"""
样本内（In-Sample: 2026-10-22 .. 2026-11-05，前 15 天）策略研发与多方案横向探索脚本。
严格留出后 15 天（2026-11-06 .. 2026-11-20）作为最终 Out-of-Sample 盲测验证集！
"""

from __future__ import annotations

import re
import sys
import time
import zipfile
from pathlib import Path

import polars as pl
from hftbacktest import polymarket_to_hbt

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
from binance_leadlag_mm import LeadLagConfig, load_binance_trades_50ms, run_leadlag_market  # noqa: E402

DATA_DIR = ROOT / "data"
OUT_DIR = ROOT / "outputs"
SLUG_TS_RE = re.compile(r"-(\d+)\.parquet$")

IS_DAYS = [f"2026-10-{d:02d}" for d in range(22, 32)] + [f"2026-11-{d:02d}" for d in range(1, 6)]

CANDIDATES: list[LeadLagConfig] = [
    LeadLagConfig(
        name="L1_PureMM_Shield",
        mode=1,
        base_half_spread=0.010,
        gamma_spread_k=0.35,
        shield_th=0.0035,
        cooldown_ms=600,
        u_decay_ms=450.0,
        alpha_u=1.0,
        skew_linear=0.030,
        skew_quad=0.025,
        gamma_cutoff_sec=120.0,
        unwind_sec=0.0,
        deadband=0.008,
    ),
    LeadLagConfig(
        name="L2_Directional_Maker",
        mode=2,
        base_half_spread=0.010,
        gamma_spread_k=0.35,
        shield_th=0.0030,
        cooldown_ms=700,
        u_decay_ms=450.0,
        alpha_u=1.1,
        skew_linear=0.030,
        skew_quad=0.025,
        gamma_cutoff_sec=120.0,
        unwind_sec=0.0,
        deadband=0.008,
    ),
    LeadLagConfig(
        name="L3_Hybrid_MM_Snipe",
        mode=3,
        base_half_spread=0.012,
        gamma_spread_k=0.40,
        shield_th=0.0030,
        cooldown_ms=700,
        u_decay_ms=500.0,
        alpha_u=1.15,
        snipe_edge=0.010,
        skew_linear=0.030,
        skew_quad=0.025,
        gamma_cutoff_sec=120.0,
        unwind_sec=0.0,
        deadband=0.008,
    ),
    LeadLagConfig(
        name="L4_Snipe_PassiveExit",
        mode=4,
        base_half_spread=0.008,
        gamma_spread_k=0.25,
        shield_th=0.0035,
        cooldown_ms=500,
        u_decay_ms=500.0,
        alpha_u=1.20,
        snipe_edge=0.010,
        gamma_cutoff_sec=90.0,
        unwind_sec=0.0,
        deadband=0.008,
    ),
    LeadLagConfig(
        name="L4b_Snipe_TightEdge",
        mode=4,
        base_half_spread=0.006,
        gamma_spread_k=0.20,
        shield_th=0.0035,
        cooldown_ms=500,
        u_decay_ms=600.0,
        alpha_u=1.25,
        snipe_edge=0.005,
        gamma_cutoff_sec=90.0,
        unwind_sec=0.0,
        deadband=0.008,
    ),
    LeadLagConfig(
        name="L5_WideShield_Maker",
        mode=5,
        base_half_spread=0.018,
        gamma_spread_k=0.50,
        shield_th=0.0025,
        cooldown_ms=1000,
        u_decay_ms=550.0,
        alpha_u=1.10,
        skew_linear=0.035,
        skew_quad=0.030,
        gamma_cutoff_sec=150.0,
        unwind_sec=0.0,
        deadband=0.010,
        min_mkt_spread=0.015,
    ),
]


def pick_evenly(arr: list[str], k: int) -> list[str]:
    if len(arr) <= k:
        return arr
    step = len(arr) / k
    return [arr[int(i * step + step * 0.5)] for i in range(k)]


def main() -> None:
    t0 = time.time()
    rows = []
    # 测试 15 天 IS 集，每天均匀取 8 个市场（各 120 个真实市场），在 50ms 延迟 + 0% 返佣（最严苛条件！）下比较
    for series, bn_sym, base_sig in [("btc-15m", "BTCUSDT", 0.00028), ("sol-15m", "SOLUSDT", 0.00050)]:
        l2_dir = DATA_DIR / "polymarket" / "l2" / series
        tr_dir = DATA_DIR / "polymarket" / "trades" / series
        bn_dir = DATA_DIR / "binance_spot" / "trades" / bn_sym

        for di, day in enumerate(IS_DAYS, 1):
            l2_zp = l2_dir / f"{day}_{series}.zip"
            tr_zp = tr_dir / f"{day}_{series}.zip"
            bn_path = bn_dir / f"{day}_{bn_sym}.csv.gz"
            if not (l2_zp.exists() and bn_path.exists()):
                continue
            bn_ts, bn_px, bn_imb = load_binance_trades_50ms(bn_path, step_ms=50)

            with zipfile.ZipFile(l2_zp) as zf_l2:
                zf_tr = zipfile.ZipFile(tr_zp) if tr_zp.exists() else None
                tr_names = set(zf_tr.namelist()) if zf_tr else set()
                members = pick_evenly(sorted([n for n in zf_l2.namelist() if n.endswith(".parquet")]), 8)
                for name in members:
                    m = SLUG_TS_RE.search(name)
                    if not m:
                        continue
                    ws = int(m.group(1))
                    we = ws + 900
                    try:
                        l2_df = pl.read_parquet(zf_l2.open(name))
                        rr = l2_df.filter(pl.col("event_type") == "market_resolved")
                        if len(rr) == 0:
                            continue
                        wo = str(rr["winning_outcome"][0]).lower()
                        settle = 1.0 if wo in ("yes", "up") else (0.0 if wo in ("no", "down") else 0.5)
                        tr_df = pl.read_parquet(zf_tr.open(name)) if (zf_tr and name in tr_names) else None
                        ev = polymarket_to_hbt(l2_df, tr_df, settle_price=settle)
                    except Exception:
                        continue

                    for cfg in CANDIDATES:
                        for lat in (50, 100):
                            r = run_leadlag_market(
                                events=ev,
                                venue="polymarket",
                                cfg=cfg,
                                settle_price=settle,
                                window_start_ns=ws * 1_000_000_000,
                                window_end_ns=we * 1_000_000_000,
                                latency_ms=lat,
                                maker_fee_rate=0.0,
                                taker_fee_rate=0.05,
                                bn_ts_ns=bn_ts,
                                bn_px=bn_px,
                                bn_imb=bn_imb,
                                base_sigma_s=base_sig,
                                use_power_queue=True,
                            )
                            r.update(series=series, date=day, market_id=name[:-8])
                            rows.append(r)
                if zf_tr:
                    zf_tr.close()
            if di % 5 == 0:
                print(f"  [{series}] IS day {di}/{len(IS_DAYS)} ({day}) elapsed={time.time() - t0:.1f}s", flush=True)

    df = pl.DataFrame(rows)
    df.write_parquet(OUT_DIR / "leadlag_is_exploration.parquet")
    pl.Config.set_tbl_cols(20)
    pl.Config.set_tbl_rows(40)
    pl.Config.set_tbl_width_chars(240)
    print(f"\n=== In-Sample (15d, 0% Maker Rebate, Strict Zero-Lookahead) finished in {time.time() - t0:.1f}s ===")
    print(
        df.group_by(["series", "latency_ms", "strategy"])
        .agg(
            pl.len().alias("mkts"),
            pl.col("gross_pnl").sum().round(2).alias("gross_pnl"),
            pl.col("fee").sum().round(2).alias("fee"),
            pl.col("net_pnl").sum().round(2).alias("net_pnl"),
            (pl.col("net_pnl") > 0).mean().round(3).alias("win_rate"),
            pl.col("vol_usd").sum().round(0).alias("vol_usd"),
            pl.col("fills").sum().alias("fills"),
            pl.col("taker_sent").sum().alias("taker_ord"),
            pl.col("shield_cancels").sum().alias("cancels"),
            pl.col("pos_end").abs().mean().round(1).alias("avg_end_q"),
        )
        .with_columns((pl.col("net_pnl") / pl.col("vol_usd").clip(lower_bound=1.0) * 10000.0).round(1).alias("pnl_bps"))
        .sort(["series", "latency_ms", "net_pnl"], descending=[False, False, True])
    )


if __name__ == "__main__":
    main()
