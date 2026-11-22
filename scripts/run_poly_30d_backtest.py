"""
Polymarket 30 天（2026-10-22 .. 2026-11-20）btc-15m & sol-15m 真实 L2 + Trades 盘口回测脚本。
基于 pm-hftbacktest (Rust + Numba + risk_adverse_queue_model)：
  - 每天均匀抽取 16 个完整 15m 市场 × 30 天 = 480 个 btc-15m + 480 个 sol-15m（共 960 个真实市场，可调 --per-day 跑全量）
  - 对比 4 个经典做市模型（M1_Symmetric, M2_AS_Skew, M3_MicroOBI_AS, M4_OracleBS_AS）
  - 费率场景对比：0% 返佣（11/20 后小做市商真实处境） vs 25% Maker 返佣（大做市商/旧规则）
  - 延迟压力测试（对 M4_OracleBS_AS 测 20ms Nex 目标 / 150ms 现行标准 / 500ms 拥堵尾延迟）
输出：
  outputs/poly_30d_results.parquet
"""

from __future__ import annotations

import argparse
import re
import sys
import time
import zipfile
from dataclasses import replace
from decimal import Decimal
from pathlib import Path

import numpy as np
import polars as pl
from hftbacktest import polymarket_to_hbt

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
from pm_mm_backtest import DEFAULT_MODELS, run_single_market  # noqa: E402

DATA_DIR = ROOT / "data"
OUT_DIR = ROOT / "outputs"
OUT_DIR.mkdir(parents=True, exist_ok=True)
SLUG_TS_RE = re.compile(r"-(\d+)\.parquet$")


def load_chainlink_day(symbol: str, day_str: str) -> tuple[np.ndarray, np.ndarray]:
    p = DATA_DIR / "chainlink" / "streams" / symbol / f"{day_str}_{symbol}.parquet"
    if not p.exists():
        return np.empty(0, dtype=np.int64), np.empty(0, dtype=np.float64)
    df = pl.read_parquet(p, columns=["receiveMicrosecondTimestamp", "price"])
    ts_col = df["receiveMicrosecondTimestamp"]
    ts_ns = (ts_col.to_numpy() if ts_col.dtype == pl.Int64 else ts_col.cast(pl.Int64).to_numpy()) * 1000
    scale = Decimal(10**18)
    px_list = []
    for v in df["price"].to_list():
        try:
            px_list.append(float(Decimal(str(v)) / scale))
        except Exception:
            px_list.append(0.0)
    px = np.asarray(px_list, dtype=np.float64)
    order = np.argsort(ts_ns)
    return ts_ns[order], px[order]


def pick_evenly(arr: list[str], k: int) -> list[str]:
    if k <= 0 or len(arr) <= k:
        return arr
    step = len(arr) / k
    return [arr[int(i * step + step * 0.5)] for i in range(k)]


def run_series(series: str, cl_symbol: str, dur_sec: int, per_day: int, base_sigma_s: float) -> list[dict]:
    l2_dir = DATA_DIR / "polymarket" / "l2" / series
    tr_dir = DATA_DIR / "polymarket" / "trades" / series
    l2_zips = sorted(l2_dir.glob("*.zip"))
    print(f"\n=== Running Polymarket {series}: {len(l2_zips)} daily zips (per_day={per_day}) ===", flush=True)

    records = []
    t0 = time.time()
    cutoff = 45.0 if dur_sec == 300 else 90.0

    for di, l2_zp in enumerate(l2_zips, 1):
        day = l2_zp.name[:10]
        tr_zp = tr_dir / l2_zp.name
        cl_ts, cl_px = load_chainlink_day(cl_symbol, day)

        with zipfile.ZipFile(l2_zp) as zf_l2:
            zf_tr = zipfile.ZipFile(tr_zp) if tr_zp.exists() else None
            tr_names = set(zf_tr.namelist()) if zf_tr else set()
            members = sorted([n for n in zf_l2.namelist() if n.endswith(".parquet")])
            chosen = pick_evenly(members, per_day)

            for name in chosen:
                m = SLUG_TS_RE.search(name)
                if not m:
                    continue
                win_start_s = int(m.group(1))
                win_end_s = win_start_s + dur_sec
                w_start_ns = win_start_s * 1_000_000_000
                w_end_ns = win_end_s * 1_000_000_000

                try:
                    l2_df = pl.read_parquet(zf_l2.open(name))
                    if len(l2_df) < 50:
                        continue
                    res_rows = l2_df.filter(pl.col("event_type") == "market_resolved")
                    if len(res_rows) > 0:
                        wo = str(res_rows["winning_outcome"][0]).lower()
                        settle = 1.0 if wo in ("yes", "up") else (0.0 if wo in ("no", "down") else 0.5)
                    else:
                        # 回退用 Chainlink 起止价判定
                        i0 = int(np.searchsorted(cl_ts, w_start_ns))
                        i1 = int(np.searchsorted(cl_ts, w_end_ns))
                        if 0 < i0 < len(cl_px) and 0 < i1 < len(cl_px):
                            settle = 1.0 if cl_px[i1 - 1] >= cl_px[i0 - 1] else 0.0
                        else:
                            continue

                    tr_df = pl.read_parquet(zf_tr.open(name)) if (zf_tr and name in tr_names) else None
                    ev = polymarket_to_hbt(l2_df, tr_df, settle_price=settle)
                    if len(ev) < 50:
                        continue
                except Exception:
                    continue

                # 从 Chainlink 获取开盘 strike 价格（严格 <= w_start_ns）
                strike = 0.0
                if len(cl_ts) > 0:
                    i0 = int(np.searchsorted(cl_ts, w_start_ns, side="right")) - 1
                    if 0 <= i0 < len(cl_px):
                        strike = float(cl_px[i0])

                # 1) 4 个经典模型在 150ms 延迟 + 0% 返佣 & 25% 返佣下对比
                for mdl in DEFAULT_MODELS:
                    cfg = replace(mdl, cutoff_sec=0.0 if mdl.model_id == 1 else cutoff)
                    for m_fee, regime in [(0.0, "no_rebate"), (-0.0125, "rebate_25pct")]:
                        r = run_single_market(
                            events=ev,
                            venue="polymarket",
                            cfg=cfg,
                            settle_price=settle,
                            window_start_ns=w_start_ns,
                            window_end_ns=w_end_ns,
                            latency_ms=150,
                            maker_fee_rate=m_fee,
                            taker_fee_rate=0.05,
                            cl_ts_ns=cl_ts,
                            cl_px=cl_px,
                            strike_px=strike,
                            base_sigma_s=base_sigma_s,
                        )
                        r.update(
                            venue="polymarket",
                            series=series,
                            date=day,
                            market_id=name[:-8],
                            settle_price=settle,
                            regime=regime,
                        )
                        records.append(r)

                # 2) 延迟压力测试（对 M4_OracleBS_AS 测试 20ms Nex 目标 & 500ms 尾延迟）
                m4 = replace(DEFAULT_MODELS[3], cutoff_sec=cutoff)
                for lat in (20, 500):
                    r = run_single_market(
                        events=ev,
                        venue="polymarket",
                        cfg=m4,
                        settle_price=settle,
                        window_start_ns=w_start_ns,
                        window_end_ns=w_end_ns,
                        latency_ms=lat,
                        maker_fee_rate=0.0,
                        taker_fee_rate=0.05,
                        cl_ts_ns=cl_ts,
                        cl_px=cl_px,
                        strike_px=strike,
                        base_sigma_s=base_sigma_s,
                    )
                    r.update(
                        venue="polymarket",
                        series=series,
                        date=day,
                        market_id=name[:-8],
                        settle_price=settle,
                        regime="no_rebate",
                    )
                    records.append(r)

            if zf_tr:
                zf_tr.close()

        print(f"  [{series}] day {di}/{len(l2_zips)} ({day}) elapsed={time.time() - t0:.1f}s, rows={len(records)}", flush=True)

    return records


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--per-day", type=int, default=16)
    ap.add_argument("--series", nargs="*", default=["btc-15m", "sol-15m"])
    args = ap.parse_args()

    meta = {
        "btc-5m": ("BTCUSD", 300, 0.00028),
        "btc-15m": ("BTCUSD", 900, 0.00028),
        "sol-15m": ("SOLUSD", 900, 0.00050),
    }
    all_rows = []
    for s in args.series:
        cl_sym, dur, sig = meta[s]
        all_rows.extend(run_series(s, cl_sym, dur, args.per_day, sig))

    df = pl.DataFrame(all_rows)
    out = OUT_DIR / "poly_30d_results.parquet"
    df.write_parquet(out)
    print(f"\nSaved {len(df)} rows to {out}")

    summary = (
        df.filter(pl.col("latency_ms") == 150)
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
