"""
Predict.fun 30 天（2026-10-22 .. 2026-11-20）BTC 5m / 15m 真实盘口回测脚本。
覆盖：
  - 4 个经典做市模型（M1_Symmetric, M2_AS_Skew, M3_MicroOBI_AS, M4_OracleBS_AS）
  - 延迟敏感性测试（150ms vs 500ms vs 1500ms；呼应 Predict.fun 链上确认较慢的特征）
  - 费率对比：裸做市 (0% 返佣) vs Predict.fun 当前 25% Up/Down Maker 返佣 (-0.005)
输出：
  outputs/predict_30d_results.parquet
"""

from __future__ import annotations

import sys
import time
from dataclasses import replace
from decimal import Decimal
from pathlib import Path

import numpy as np
import polars as pl
from hftbacktest import predict_fun_to_hbt

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
from pm_mm_backtest import DEFAULT_MODELS, run_single_market  # noqa: E402

DATA_DIR = ROOT / "data"
OUT_DIR = ROOT / "outputs"
OUT_DIR.mkdir(parents=True, exist_ok=True)


def load_chainlink_day(symbol: str, day_str: str) -> tuple[np.ndarray, np.ndarray]:
    p = DATA_DIR / "chainlink" / "streams" / symbol / f"{day_str}_{symbol}.parquet"
    if not p.exists():
        return np.empty(0, dtype=np.int64), np.empty(0, dtype=np.float64)
    df = pl.read_parquet(p, columns=["receiveMicrosecondTimestamp", "price"])
    ts_col = df["receiveMicrosecondTimestamp"]
    if ts_col.dtype == pl.Int64:
        ts_ns = ts_col.to_numpy() * 1000
    else:
        ts_ns = ts_col.cast(pl.Int64).to_numpy() * 1000
    px_list = []
    scale = Decimal(10**18)
    for v in df["price"].to_list():
        try:
            px_list.append(float(Decimal(str(v)) / scale))
        except Exception:
            px_list.append(0.0)
    px = np.asarray(px_list, dtype=np.float64)
    order = np.argsort(ts_ns)
    return ts_ns[order], px[order]


def main() -> None:
    t0 = time.time()
    cat = pl.read_parquet(DATA_DIR / "predict_fun" / "btc_30d_catalog.parquet")
    print(f"Loaded Predict.fun catalog: {len(cat)} markets across {cat['date'].n_unique()} days", flush=True)

    cl_cache: dict[str, tuple[np.ndarray, np.ndarray]] = {}
    records = []

    # 针对 5m / 15m 调整临期截断秒数
    for idx, row in enumerate(cat.iter_rows(named=True), 1):
        day = row["date"]
        mid = row["market_id"]
        tf = row["timeframe"]
        l2_path = DATA_DIR / "predict_fun" / "l2" / tf / f"{day}_{mid}.parquet"
        if not l2_path.exists():
            continue

        if day not in cl_cache:
            cl_cache[day] = load_chainlink_day("BTCUSD", day)
        cl_ts, cl_px = cl_cache[day]

        # 精确窗口时间（UTC 纳秒）
        w_start_dt = row["start_ts"]
        w_end_dt = row["end_ts"]
        w_start_ns = int(pl.Series([w_start_dt]).dt.epoch("ns")[0])
        w_end_ns = int(pl.Series([w_end_dt]).dt.epoch("ns")[0])

        try:
            l2_df = pl.read_parquet(l2_path)
            # 切片到活跃交易窗 [start_ts - 30s, end_ts + 10s]，跳过开盘前几小时的空盘口
            from datetime import timedelta
            l2_df = l2_df.filter(
                (pl.col("local_timestamp") >= w_start_dt - timedelta(seconds=30))
                & (pl.col("local_timestamp") <= w_end_dt + timedelta(seconds=10))
            )
            if len(l2_df) < 10:
                continue
            settle = float(row["settle_price"])
            ev = predict_fun_to_hbt(l2_df, settle_price=settle)
            if len(ev) < 10:
                continue
        except Exception as e:
            print(f"  [WARN] skip {day}_{mid}: {e}", flush=True)
            continue

        strike = float(row["start_price"])
        cutoff = 45.0 if tf == "5m" else 90.0

        # 1) 4 个经典模型在基线延迟 300ms + 0% 返佣 & 25% 返佣 (-0.005) 下对比
        for m in DEFAULT_MODELS:
            cfg = replace(m, cutoff_sec=0.0 if m.model_id == 1 else cutoff)
            for m_fee, regime in [(0.0, "no_rebate"), (-0.005, "rebate_25pct")]:
                r = run_single_market(
                    events=ev,
                    venue="predict_fun",
                    cfg=cfg,
                    settle_price=settle,
                    window_start_ns=w_start_ns,
                    window_end_ns=w_end_ns,
                    latency_ms=300,
                    maker_fee_rate=m_fee,
                    taker_fee_rate=0.02,
                    cl_ts_ns=cl_ts,
                    cl_px=cl_px,
                    strike_px=strike,
                    base_sigma_s=0.00028,
                )
                r.update(
                    venue="predict_fun",
                    series=f"btc-{tf}",
                    date=day,
                    market_id=str(mid),
                    settle_price=settle,
                    regime=regime,
                )
                records.append(r)

        # 2) 延迟敏感性测试（对 M4_OracleBS_AS 测试 100ms / 1000ms）
        m4 = replace(DEFAULT_MODELS[3], cutoff_sec=cutoff)
        for lat in (100, 1000):
            r = run_single_market(
                events=ev,
                venue="predict_fun",
                cfg=m4,
                settle_price=settle,
                window_start_ns=w_start_ns,
                window_end_ns=w_end_ns,
                latency_ms=lat,
                maker_fee_rate=-0.005,
                taker_fee_rate=0.02,
                cl_ts_ns=cl_ts,
                cl_px=cl_px,
                strike_px=strike,
                base_sigma_s=0.00028,
            )
            r.update(
                venue="predict_fun",
                series=f"btc-{tf}",
                date=day,
                market_id=str(mid),
                settle_price=settle,
                regime="rebate_25pct",
            )
            records.append(r)

        if idx % 80 == 0 or idx == len(cat):
            print(f"[{idx}/{len(cat)}] processed in {time.time() - t0:.1f}s (records={len(records)})", flush=True)

    out_df = pl.DataFrame(records)
    out_path = OUT_DIR / "predict_30d_results.parquet"
    out_df.write_parquet(out_path)
    print(f"\nSaved {len(out_df)} rows to {out_path} in {time.time() - t0:.1f}s")

    # 打印核心汇总
    summary = (
        out_df.filter(pl.col("latency_ms") == 300)
        .group_by(["series", "regime", "strategy"])
        .agg(
            pl.len().alias("markets"),
            pl.col("net_pnl").sum().alias("total_pnl"),
            pl.col("net_pnl").mean().alias("avg_pnl"),
            (pl.col("net_pnl") > 0).mean().alias("win_rate"),
            pl.col("trading_value").sum().alias("total_vol_usd"),
            pl.col("num_trades").sum().alias("total_fills"),
            pl.col("max_abs_pos").mean().alias("avg_max_pos"),
            pl.col("sp_mid").mean().alias("avg_spread_mid"),
        )
        .with_columns(
            (pl.col("total_pnl") / pl.col("total_vol_usd").clip(lower_bound=1.0) * 10000.0).alias("pnl_bps")
        )
        .sort(["series", "regime", "strategy"])
    )
    print(summary)


if __name__ == "__main__":
    main()
