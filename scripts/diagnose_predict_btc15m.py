"""诊断 Predict.fun BTC-15m 的盘口微观结构（价差/深度/更新频率）与 Binance->Predict Lead-Lag 滞后演化（IS vs OOS）。"""

from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import polars as pl

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
from binance_leadlag_mm import load_binance_trades_50ms  # noqa: E402


def main() -> None:
    cat = pl.read_parquet(ROOT / "data/predict_fun/btc_30d_catalog.parquet").filter(pl.col("timeframe") == "15m")
    sample_p = ROOT / f"data/predict_fun/l2/15m/{cat['date'][0]}_{cat['market_id'][0]}.parquet"
    df0 = pl.read_parquet(sample_p)
    print("Predict L2 columns:", df0.columns)
    print("Predict L2 head(3):")
    print(df0.head(3))

    bn_cache: dict[str, tuple[np.ndarray, np.ndarray, np.ndarray]] = {}
    lags = [-200, -100, 0, 50, 100, 150, 200, 300, 500, 1000]

    for split_name, sub in [
        ("IS  (10-22 ~ 11-05)", cat.filter(pl.col("date") <= "2026-11-05")),
        ("OOS (11-06 ~ 11-20)", cat.filter(pl.col("date") > "2026-11-05")),
    ]:
        upds, spreads, top_depths, d5_depths = [], [], [], []
        bn_ret_all = {l: [] for l in lags}
        pr_ret_all = {l: [] for l in lags}
        # Pick 30 evenly spaced markets per split for fast exact lag measurement
        idxs = np.linspace(0, len(sub) - 1, min(40, len(sub)), dtype=int)
        sub_list = list(sub.iter_rows(named=True))
        for ii, r in enumerate(sub_list):
            day = r["date"]
            mid = r["market_id"]
            p = ROOT / f"data/predict_fun/l2/15m/{day}_{mid}.parquet"
            if not p.exists():
                continue
            l2 = pl.read_parquet(p).filter(
                (pl.col("local_timestamp") >= r["start_ts"]) & (pl.col("local_timestamp") <= r["end_ts"])
            )
            if len(l2) < 10:
                continue
            upds.append(len(l2))

            # Extract best bid/ask from whatever columns exist
            if "best_bid" in l2.columns and "best_ask" in l2.columns:
                bb = l2["best_bid"].to_numpy().astype(np.float64)
                ba = l2["best_ask"].to_numpy().astype(np.float64)
            elif "bid_prices" in l2.columns and "ask_prices" in l2.columns:
                bb = np.array([x[0] if (x is not None and len(x) > 0) else np.nan for x in l2["bid_prices"].to_list()], dtype=np.float64)
                ba = np.array([x[0] if (x is not None and len(x) > 0) else np.nan for x in l2["ask_prices"].to_list()], dtype=np.float64)
            elif "bids" in l2.columns and "asks" in l2.columns:
                b_list = l2["bids"].to_list()
                a_list = l2["asks"].to_list()
                bb = np.array([float(x[0][0]) if (x and len(x) > 0) else np.nan for x in b_list], dtype=np.float64)
                ba = np.array([float(x[0][0]) if (x and len(x) > 0) else np.nan for x in a_list], dtype=np.float64)
            else:
                continue

            valid = np.isfinite(bb) & np.isfinite(ba) & (ba > bb) & (bb > 0.05) & (ba < 0.95)
            if np.sum(valid) < 10:
                continue
            sp = (ba[valid] - bb[valid]) * 100.0  # cents
            spreads.append(float(np.median(sp)))

            if "bid_sizes" in l2.columns and "ask_sizes" in l2.columns:
                bq0 = [float(x[0]) if (x is not None and len(x) > 0) else 0.0 for x in l2["bid_sizes"].to_list()]
                aq0 = [float(x[0]) if (x is not None and len(x) > 0) else 0.0 for x in l2["ask_sizes"].to_list()]
                top_depths.append(float(np.median(bq0) + np.median(aq0)) / 2.0)

            if ii not in idxs:
                continue
            bn_p = ROOT / f"data/binance_spot/trades/BTCUSDT/{day}_BTCUSDT.csv.gz"
            if not bn_p.exists():
                continue
            if day not in bn_cache:
                bn_cache[day] = load_binance_trades_50ms(bn_p, step_ms=50)
            bn_ts, bn_px, _ = bn_cache[day]

            # Build 50ms grid on active window
            ts_ns = l2["local_timestamp"].dt.epoch("ns").to_numpy()[valid]
            mids = 0.5 * (bb[valid] + ba[valid])
            ws_ns = int(pl.Series([r["start_ts"]]).dt.epoch("ns")[0])
            we_ns = int(pl.Series([r["end_ts"]]).dt.epoch("ns")[0])
            grid = np.arange(ws_ns + 5_000_000_000, we_ns - 60_000_000_000, 50_000_000, dtype=np.int64)
            if len(grid) < 100:
                continue
            ip = np.searchsorted(ts_ns, grid, side="right") - 1
            ib = np.searchsorted(bn_ts, grid, side="right") - 1
            ok = (ip >= 0) & (ib >= 0)
            grid = grid[ok]
            pm = mids[ip[ok]]
            bp = bn_px[ib[ok]]
            if len(pm) < 60:
                continue
            # 500ms returns (step=10 on 50ms grid)
            w = 10
            dr_bn = np.log(bp[w:] / bp[:-w])
            dr_pr = pm[w:] - pm[:-w]
            # Keep active moves where mid in [0.15, 0.85]
            mask = (pm[w:] >= 0.15) & (pm[w:] <= 0.85)
            dr_bn = dr_bn[mask]
            dr_pr = dr_pr[mask]
            n = len(dr_bn)
            if n < 50:
                continue
            for l_ms in lags:
                sh = l_ms // 50  # positive sh => Predict lags Binance by sh*50ms
                if sh > 0 and n > sh + 10:
                    bn_ret_all[l_ms].append(dr_bn[:-sh])
                    pr_ret_all[l_ms].append(dr_pr[sh:])
                elif sh < 0 and n > -sh + 10:
                    bn_ret_all[l_ms].append(dr_bn[-sh:])
                    pr_ret_all[l_ms].append(dr_pr[:sh])
                elif sh == 0:
                    bn_ret_all[l_ms].append(dr_bn)
                    pr_ret_all[l_ms].append(dr_pr)

        print(f"\n=== {split_name} ===")
        print(
            f"  mkts={len(upds)}, avg_updates/15m={np.mean(upds):.0f}, median_spread={np.median(spreads):.2f}c, "
            f"mean_spread={np.mean(spreads):.2f}c"
            + (f", median_top1_qty={np.median(top_depths):.0f}" if top_depths else "")
        )
        lag_str = []
        for l_ms in lags:
            if bn_ret_all[l_ms]:
                x = np.concatenate(bn_ret_all[l_ms])
                y = np.concatenate(pr_ret_all[l_ms])
                c = float(np.corrcoef(x, y)[0, 1]) if (np.std(x) > 1e-12 and np.std(y) > 1e-12) else 0.0
                lag_str.append(f"{l_ms:+d}ms:{c:+.3f}")
        print("  Binance->Predict.fun 500ms corr:", " | ".join(lag_str))


if __name__ == "__main__":
    main()
