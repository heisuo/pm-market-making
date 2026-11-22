"""
V3 生产级策略 30 天全量（IS 前 15 天 + 严格 OOS 后 15 天）盲测验证脚本！

覆盖三大真实市场（共 1,440 个跨 30 天真实市场）：
  1. Polymarket btc-15m（30 天 × 16 市场/天 = 480 个市场）
  2. Polymarket sol-15m（30 天 × 16 市场/天 = 480 个市场）
  3. Predict.fun btc-15m & btc-5m（30 天全部 480 个市场）

覆盖全维度压力测试：
  - 3 套冻结策略：
      * P1_PureMaker_TTL      : 100% GTX 纯被动做市（0 Taker！带 450ms 入场 TTL 防变毒单 + 双源护盾 + 止盈）
      * P2_TakerToMaker_Pro   : 高确信度 Lead-Lag IOC 入场 + 立刻切 GTX 止盈做市闭环（主力正 PnL 引擎）
      * P3_Hybrid_MM_Pro      : 顺势被动 Maker + 高确信度 Lead-Lag 狙击 + 动态确信度手数 + 临期 Gamma 避险
  - 4 档延迟：20ms / 50ms / 100ms / 150ms
  - 2 种队列模型：power2 与最严苛下界 risk_adverse
  - 2 种返佣口径：0% 返佣（11/20 后小账户）与 25% Maker 返佣
输出：
  outputs/v3_poly_30d.parquet
  outputs/v3_predict_30d.parquet
"""

from __future__ import annotations

import re
import sys
import time
import zipfile
from dataclasses import replace
from datetime import timedelta
from pathlib import Path

import numpy as np
import polars as pl
from hftbacktest import polymarket_to_hbt, predict_fun_to_hbt

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
from binance_leadlag_mm import load_binance_trades_50ms  # noqa: E402
from leadlag_mm_v3 import MMV3Config, run_v3_market  # noqa: E402

DATA_DIR = ROOT / "data"
OUT_DIR = ROOT / "outputs"
SLUG_TS_RE = re.compile(r"-(\d+)\.parquet$")

IS_CUTOFF = "2026-11-05"  # <= 11-05 为 IS，>= 11-06 为严格 OOS

# 严格在接触 OOS 数据前冻结的参数组！
FROZEN_CONFIGS: list[MMV3Config] = [
    MMV3Config(
        name="P1_PureMaker_TTL",
        mode=1,
        shield_bn_250=0.0018,
        shield_bn_500=0.0032,
        shield_poly_500=0.0075,
        cooldown_ms=700,
        maker_entry_sig=0.0065,
        maker_entry_ttl_ms=450,
        tp_base=0.016,
        skew_linear=0.030,
        skew_quad=0.025,
        base_qty=20.0,
        boost_qty=35.0,
        max_pos=80.0,
        gamma_cutoff_sec=75.0,
        hard_unwind_sec=0.0,  # 100% Pure Maker，绝不发 Taker 单！
    ),
    MMV3Config(
        name="P2_TakerToMaker_Pro",
        mode=2,
        shield_bn_250=0.0018,
        shield_bn_500=0.0032,
        shield_poly_500=0.0075,
        cooldown_ms=650,
        snipe_sig_th=0.0095,
        snipe_edge_min=0.0060,
        snipe_cooldown_ms=1200,
        tp_base=0.018,
        skew_linear=0.030,
        skew_quad=0.025,
        base_qty=20.0,
        boost_qty=35.0,
        max_pos=80.0,
        gamma_cutoff_sec=75.0,
        hard_unwind_sec=20.0,
    ),
    MMV3Config(
        name="P3_Hybrid_MM_Pro",
        mode=3,
        shield_bn_250=0.0018,
        shield_bn_500=0.0032,
        shield_poly_500=0.0075,
        cooldown_ms=700,
        maker_entry_sig=0.0075,
        maker_entry_ttl_ms=450,
        snipe_sig_th=0.0105,
        snipe_edge_min=0.0065,
        snipe_cooldown_ms=1200,
        tp_base=0.018,
        skew_linear=0.030,
        skew_quad=0.025,
        base_qty=20.0,
        boost_qty=35.0,
        max_pos=80.0,
        gamma_cutoff_sec=75.0,
        hard_unwind_sec=20.0,
    ),
]


def pick_evenly(arr: list[str], k: int) -> list[str]:
    if len(arr) <= k:
        return arr
    step = len(arr) / k
    return [arr[int(i * step + step * 0.5)] for i in range(k)]


def run_polymarket_30d(per_day: int = 16) -> pl.DataFrame:
    t0 = time.time()
    rows = []
    for series, bn_sym, base_sig in [("btc-15m", "BTCUSDT", 0.00028), ("sol-15m", "SOLUSDT", 0.00050)]:
        l2_dir = DATA_DIR / "polymarket" / "l2" / series
        tr_dir = DATA_DIR / "polymarket" / "trades" / series
        bn_dir = DATA_DIR / "binance_spot" / "trades" / bn_sym
        zips = sorted(l2_dir.glob("*.zip"))
        print(f"\n=== Polymarket {series}: {len(zips)} days × {per_day} mkts/day ===", flush=True)

        for di, l2_zp in enumerate(zips, 1):
            day = l2_zp.name[:10]
            split = "IS" if day <= IS_CUTOFF else "OOS"
            tr_zp = tr_dir / l2_zp.name
            bn_path = bn_dir / f"{day}_{bn_sym}.csv.gz"
            if not bn_path.exists():
                continue
            bn_ts, bn_px, bn_imb = load_binance_trades_50ms(bn_path, step_ms=50)

            with zipfile.ZipFile(l2_zp) as zf_l2:
                zf_tr = zipfile.ZipFile(tr_zp) if tr_zp.exists() else None
                tr_names = set(zf_tr.namelist()) if zf_tr else set()
                members = pick_evenly(sorted([n for n in zf_l2.namelist() if n.endswith(".parquet")]), per_day)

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

                    # 1) 核心对比：3 套策略 × (50ms, 100ms) × 0% 返佣 + power2 队列
                    for cfg in FROZEN_CONFIGS:
                        for lat in (50, 100):
                            r = run_v3_market(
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
                                queue_model="power2",
                            )
                            r.update(venue="polymarket", series=series, date=day, split=split, market_id=name[:-8], regime="0pct_reb")
                            rows.append(r)

                    # 2) 主力模型 P2_TakerToMaker_Pro 的完整压测矩阵：
                    #    - 极端延迟：20ms (Nex) & 150ms (现行)
                    #    - 最悲观队列模型：risk_adverse @ 50ms & 100ms
                    #    - 25% 返佣情景 @ 50ms & 100ms
                    p2 = FROZEN_CONFIGS[1]
                    extra_tests = [
                        (20, 0.0, "0pct_reb", "power2"),
                        (150, 0.0, "0pct_reb", "power2"),
                        (50, 0.0, "0pct_reb", "risk_adverse"),
                        (100, 0.0, "0pct_reb", "risk_adverse"),
                        (50, -0.0125, "25pct_reb", "power2"),
                        (100, -0.0125, "25pct_reb", "power2"),
                    ]
                    for lat, mfee, reg, qm in extra_tests:
                        r = run_v3_market(
                            events=ev,
                            venue="polymarket",
                            cfg=p2,
                            settle_price=settle,
                            window_start_ns=ws * 1_000_000_000,
                            window_end_ns=we * 1_000_000_000,
                            latency_ms=lat,
                            maker_fee_rate=mfee,
                            taker_fee_rate=0.05,
                            bn_ts_ns=bn_ts,
                            bn_px=bn_px,
                            bn_imb=bn_imb,
                            base_sigma_s=base_sig,
                            queue_model=qm,
                        )
                        r.update(venue="polymarket", series=series, date=day, split=split, market_id=name[:-8], regime=reg)
                        rows.append(r)
                if zf_tr:
                    zf_tr.close()

            if di % 6 == 0 or di == len(zips):
                print(f"  [{series}] day {di}/{len(zips)} ({day}) elapsed={time.time() - t0:.1f}s rows={len(rows)}", flush=True)

    df = pl.DataFrame(rows)
    df.write_parquet(OUT_DIR / "v3_poly_30d.parquet")
    return df


def run_predict_30d() -> pl.DataFrame:
    t0 = time.time()
    cat = pl.read_parquet(DATA_DIR / "predict_fun" / "btc_30d_catalog.parquet")
    bn_cache: dict[str, tuple[np.ndarray, np.ndarray, np.ndarray]] = {}
    rows = []
    print(f"\n=== Predict.fun 30d: {len(cat)} BTC 5m/15m markets ===", flush=True)

    for idx, row in enumerate(cat.iter_rows(named=True), 1):
        day = row["date"]
        split = "IS" if day <= IS_CUTOFF else "OOS"
        mid = row["market_id"]
        tf = row["timeframe"]
        l2_path = DATA_DIR / "predict_fun" / "l2" / tf / f"{day}_{mid}.parquet"
        bn_path = DATA_DIR / "binance_spot" / "trades" / "BTCUSDT" / f"{day}_BTCUSDT.csv.gz"
        if not (l2_path.exists() and bn_path.exists()):
            continue

        if day not in bn_cache:
            bn_cache[day] = load_binance_trades_50ms(bn_path, step_ms=50)
        bn_ts, bn_px, bn_imb = bn_cache[day]

        w_start_dt = row["start_ts"]
        w_end_dt = row["end_ts"]
        w_start_ns = int(pl.Series([w_start_dt]).dt.epoch("ns")[0])
        w_end_ns = int(pl.Series([w_end_dt]).dt.epoch("ns")[0])
        settle = float(row["settle_price"])

        try:
            l2_df = pl.read_parquet(l2_path).filter(
                (pl.col("local_timestamp") >= w_start_dt - timedelta(seconds=30))
                & (pl.col("local_timestamp") <= w_end_dt + timedelta(seconds=10))
            )
            if len(l2_df) < 10:
                continue
            ev = predict_fun_to_hbt(l2_df, settle_price=settle)
        except Exception:
            continue

        cutoff = 40.0 if tf == "5m" else 75.0
        unwind = 12.0 if tf == "5m" else 20.0

        # Predict.fun 25% Maker 返佣 (-0.005), Taker 200bps (0.02 linear), 测试 100ms & 300ms 延迟
        for cfg_base in FROZEN_CONFIGS:
            cfg = replace(cfg_base, gamma_cutoff_sec=cutoff, hard_unwind_sec=0.0 if cfg_base.mode == 1 else unwind)
            for lat in (100, 300):
                r = run_v3_market(
                    events=ev,
                    venue="predict_fun",
                    cfg=cfg,
                    settle_price=settle,
                    window_start_ns=w_start_ns,
                    window_end_ns=w_end_ns,
                    latency_ms=lat,
                    maker_fee_rate=-0.005,
                    taker_fee_rate=0.02,
                    bn_ts_ns=bn_ts,
                    bn_px=bn_px,
                    bn_imb=bn_imb,
                    base_sigma_s=0.00028,
                    queue_model="power2",
                )
                r.update(venue="predict_fun", series=f"btc-{tf}", date=day, split=split, market_id=str(mid), regime="25pct_reb")
                rows.append(r)

        if idx % 120 == 0 or idx == len(cat):
            print(f"  [predict_fun] {idx}/{len(cat)} elapsed={time.time() - t0:.1f}s rows={len(rows)}", flush=True)

    df = pl.DataFrame(rows)
    df.write_parquet(OUT_DIR / "v3_predict_30d.parquet")
    return df


def print_summary(df: pl.DataFrame, title: str) -> None:
    pl.Config.set_tbl_cols(20)
    pl.Config.set_tbl_rows(60)
    pl.Config.set_tbl_width_chars(250)
    print(f"\n==================== {title} ====================")
    # 按日汇总计算日化夏普和最大回撤
    daily = (
        df.group_by(["series", "regime", "queue_model", "latency_ms", "strategy", "split", "date"])
        .agg(pl.col("net_pnl").sum().alias("day_pnl"))
        .sort("date")
    )
    risk_rows = []
    for keys, g in daily.group_by(["series", "regime", "queue_model", "latency_ms", "strategy", "split"]):
        arr = g.sort("date")["day_pnl"].to_numpy()
        cum = np.cumsum(arr)
        peak = np.maximum.accumulate(np.concatenate(([0.0], cum)))[1:]
        mdd = float(np.max(peak - cum)) if len(cum) else 0.0
        sd = float(np.std(arr, ddof=1)) if len(arr) > 1 else 0.0
        sharpe = (float(np.mean(arr)) / sd * np.sqrt(365.0)) if sd > 1e-9 else 0.0
        pos_days = float(np.mean(arr > 0))
        risk_rows.append(
            {
                "series": keys[0],
                "regime": keys[1],
                "queue_model": keys[2],
                "latency_ms": keys[3],
                "strategy": keys[4],
                "split": keys[5],
                "ann_sharpe": round(sharpe, 2),
                "max_dd": round(mdd, 2),
                "pos_day_rate": round(pos_days, 3),
            }
        )
    rdf = pl.DataFrame(risk_rows)

    agg = (
        df.group_by(["series", "regime", "queue_model", "latency_ms", "strategy", "split"])
        .agg(
            pl.len().alias("mkts"),
            pl.col("gross_pnl").sum().round(2).alias("gross_pnl"),
            pl.col("fee").sum().round(2).alias("fee"),
            pl.col("net_pnl").sum().round(2).alias("net_pnl"),
            (pl.col("net_pnl") > 0).mean().round(3).alias("mkt_win"),
            pl.col("vol_usd").sum().round(0).alias("vol_usd"),
            pl.col("fills").sum().alias("fills"),
            pl.col("pos_end").abs().mean().round(2).alias("end_q"),
        )
        .with_columns((pl.col("net_pnl") / pl.col("vol_usd").clip(lower_bound=1.0) * 10000.0).round(1).alias("bps"))
        .join(rdf, on=["series", "regime", "queue_model", "latency_ms", "strategy", "split"])
        .sort(["series", "strategy", "regime", "queue_model", "latency_ms", "split"])
    )
    print(agg)


def main() -> None:
    df_poly = run_polymarket_30d(per_day=16)
    print_summary(df_poly, "POLYMARKET 30D (IS vs STRICT OOS)")
    df_pred = run_predict_30d()
    print_summary(df_pred, "PREDICT.FUN 30D (IS vs STRICT OOS)")


if __name__ == "__main__":
    main()
