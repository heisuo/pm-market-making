"""
在严格样本内 IS (2026-10-22 ~ 2026-11-05) 上，使用【都柏林 eu-west-1 真实物理到达时间】标定多所融合灯塔：
  - Deribit BTC-PERPETUAL (book_ticker mid & trades): exch_ts + 7ms  (伦敦 LD4 -> 都柏林)
  - Coinbase BTC-USD      (book_ticker mid & trades): exch_ts + 38ms (美东 us-east-1 -> 都柏林)
  - Kraken BTC-USD        (trades)                  : exch_ts + 10ms (伦敦/欧陆 -> 都柏林)
  - Binance BTCUSDT       (trades)                  : exch_ts + 104ms(东京 ap-northeast-1 -> 都柏林)
  - Polymarket btc-15m    (L2 mid)                  : exch_ts + 11ms (伦敦 eu-west-2 -> 都柏林)

输出：
  1. 各交易所原始 timestamp 与 local_timestamp 差值核验（确保时钟无偏移）
  2. 都柏林视角下各单所 vs 多所融合对未来 Polymarket +500ms / +2s 涨跌的相关性与 R²
  3. 仅在 IS 上学出的最优融合权重 (w_db, w_cb, w_kr, w_bn)（随后冻结送入全量 2,871 场回测！）
"""

from __future__ import annotations

import math
import re
import zipfile
from pathlib import Path

import numpy as np
import polars as pl

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"
SLUG_TS_RE = re.compile(r"-(\d+)\.parquet$")


def inspect_schemas_and_clocks(day: str = "2026-11-10") -> None:
    print(f"=== 1. SCHEMA & CLOCK SANITY CHECK ({day}) ===")
    files = [
        ("deribit_trades", DATA_DIR / f"deribit_futures/trades/BTC-PERPETUAL/{day}_BTC-PERPETUAL.csv.gz"),
        ("deribit_bt", DATA_DIR / f"deribit_futures/book_ticker/BTC-PERPETUAL/{day}_BTC-PERPETUAL.csv.gz"),
        ("coinbase_trades", DATA_DIR / f"coinbase_spot/trades/BTC-USD/{day}_BTC-USD.csv.gz"),
        ("coinbase_bt", DATA_DIR / f"coinbase_spot/book_ticker/BTC-USD/{day}_BTC-USD.csv.gz"),
        ("kraken_trades", DATA_DIR / f"kraken_spot/trades/BTC-USD/{day}_BTC-USD.csv.gz"),
        ("binance_trades", DATA_DIR / f"binance_spot/trades/BTCUSDT/{day}_BTCUSDT.csv.gz"),
    ]
    for tag, p in files:
        if not p.exists():
            print(f"  [MISSING] {tag}: {p}")
            continue
        df = pl.read_csv(p, n_rows=50000)
        cols = df.columns
        if "timestamp" in cols and "local_timestamp" in cols:
            diff_ms = (df["local_timestamp"] - df["timestamp"]).to_numpy() / 1000.0
            p10, p50, p90 = np.percentile(diff_ms, [10, 50, 90])
            print(f"  {tag:16s} | rows(sample)={len(df):5d} | (local-exch)ms: p10={p10:6.1f}, p50={p50:6.1f}, p90={p90:6.1f} | cols={cols[:8]}")
        else:
            print(f"  {tag:16s} | cols={cols}")


def load_venue_50ms_grid(
    path: Path,
    kind: str,  # "trades" or "book_ticker"
    one_way_to_dublin_ms: float,
    day_start_ms: int,
    day_end_ms: int,
    step_ms: int = 50,
) -> tuple[np.ndarray, np.ndarray]:
    """将单日任意交易所 trades 或 book_ticker 严格按 (exch_ts + 物理单程到都柏林) 对齐到统一 50ms 网格，返回 (px, imb_500ms)。"""
    grid_ms = np.arange(day_start_ms, day_end_ms + step_ms, step_ms, dtype=np.int64)
    n_g = len(grid_ms)
    if not path.exists():
        return np.zeros(n_g, dtype=np.float64), np.zeros(n_g, dtype=np.float64)

    if kind == "trades":
        df = pl.read_csv(path, columns=["timestamp", "side", "price", "amount"])
        # timestamp is microseconds UTC; add exact physical one-way ms to Dublin
        arr_ms = (df["timestamp"].to_numpy() // 1000) + int(round(one_way_to_dublin_ms))
        px = df["price"].to_numpy().astype(np.float64)
        amt = df["amount"].to_numpy().astype(np.float64)
        sgn = np.where(df["side"].to_numpy() == "buy", 1.0, -1.0)
        del df
        # Ensure non-decreasing sort by arrival time
        order = np.argsort(arr_ms, kind="mergesort")
        arr_ms = arr_ms[order]
        px = px[order]
        signed_usd = (sgn * px * amt)[order]
        abs_usd = (px * amt)[order]

        idx = np.searchsorted(arr_ms, grid_ms, side="right") - 1
        g_px = np.where(idx >= 0, px[np.maximum(idx, 0)], 0.0)

        cs_s = np.concatenate(([0.0], np.cumsum(signed_usd)))
        cs_a = np.concatenate(([0.0], np.cumsum(abs_usd)))
        idx_prev = np.searchsorted(arr_ms, grid_ms - 500, side="right")
        idx_cur = np.maximum(idx + 1, 0)
        num = cs_s[idx_cur] - cs_s[idx_prev]
        den = cs_a[idx_cur] - cs_a[idx_prev]
        g_imb = np.divide(num, den, out=np.zeros_like(num), where=den > 1e-6)
        return g_px, g_imb
    else:
        # book_ticker: ask_price, bid_price, ask_amount, bid_amount
        df = pl.read_csv(path, columns=["timestamp", "bid_price", "ask_price", "bid_amount", "ask_amount"])
        arr_ms = (df["timestamp"].to_numpy() // 1000) + int(round(one_way_to_dublin_ms))
        bp = df["bid_price"].to_numpy().astype(np.float64)
        ap = df["ask_price"].to_numpy().astype(np.float64)
        bq = df["bid_amount"].to_numpy().astype(np.float64)
        aq = df["ask_amount"].to_numpy().astype(np.float64)
        del df
        valid = np.isfinite(bp) & np.isfinite(ap) & (ap > 0.0) & (bp > 0.0)
        arr_ms = arr_ms[valid]
        mid = 0.5 * (bp[valid] + ap[valid])
        imb = np.divide(bq[valid] - aq[valid], bq[valid] + aq[valid], out=np.zeros(np.sum(valid)), where=(bq[valid] + aq[valid]) > 1e-9)
        order = np.argsort(arr_ms, kind="mergesort")
        arr_ms = arr_ms[order]
        mid = mid[order]
        imb = imb[order]
        idx = np.searchsorted(arr_ms, grid_ms, side="right") - 1
        g_px = np.where(idx >= 0, mid[np.maximum(idx, 0)], 0.0)
        g_imb = np.where(idx >= 0, imb[np.maximum(idx, 0)], 0.0)
        return g_px, g_imb


def norm_pdf_vec(p: np.ndarray) -> np.ndarray:
    p_c = np.clip(p, 0.05, 0.95)
    q = np.minimum(p_c, 1.0 - p_c)
    t = np.sqrt(-2.0 * np.log(q))
    c0, c1, c2 = 2.515517, 0.802853, 0.010328
    d1, d2, d3 = 1.432788, 0.189269, 0.001308
    z = t - (c0 + c1 * t + c2 * t * t) / (1.0 + d1 * t + d2 * t * t + d3 * t * t * t)
    return 0.3989422804014327 * np.exp(-0.5 * z * z)


def calibrate_is() -> None:
    inspect_schemas_and_clocks("2026-11-10")

    # 严格只在 IS (10-22 ~ 11-05) 中均匀抽取 5 个完整日（覆盖周中与周末，每天抽 24 场 = 120 场）做高精度标定
    is_days = ["2026-10-23", "2026-10-26", "2026-10-29", "2026-11-01", "2026-11-04"]
    X_500_list = []
    X_250_list = []
    Y_500_list = []
    Y_2s_list = []

    print(f"\n=== 2. DUBLIN WALL-CLOCK MULTI-VENUE CALIBRATION ON STRICT IS ({len(is_days)} days) ===")
    for day in is_days:
        y, m, d = map(int, day.split("-"))
        # UTC epoch ms for start/end of day
        day_start_ms = int(pl.Series([f"{day} 00:00:00"]).str.to_datetime("%Y-%m-%d %H:%M:%S").dt.epoch("ms")[0])
        day_end_ms = day_start_ms + 86_400_000
        grid_ms = np.arange(day_start_ms, day_end_ms + 50, 50, dtype=np.int64)

        # 都柏林真实物理到达时间
        db_bt_px, _ = load_venue_50ms_grid(DATA_DIR / f"deribit_futures/book_ticker/BTC-PERPETUAL/{day}_BTC-PERPETUAL.csv.gz", "book_ticker", 7.0, day_start_ms, day_end_ms)
        db_tr_px, _ = load_venue_50ms_grid(DATA_DIR / f"deribit_futures/trades/BTC-PERPETUAL/{day}_BTC-PERPETUAL.csv.gz", "trades", 7.0, day_start_ms, day_end_ms)
        cb_bt_px, _ = load_venue_50ms_grid(DATA_DIR / f"coinbase_spot/book_ticker/BTC-USD/{day}_BTC-USD.csv.gz", "book_ticker", 38.0, day_start_ms, day_end_ms)
        cb_tr_px, _ = load_venue_50ms_grid(DATA_DIR / f"coinbase_spot/trades/BTC-USD/{day}_BTC-USD.csv.gz", "trades", 38.0, day_start_ms, day_end_ms)
        kr_tr_px, _ = load_venue_50ms_grid(DATA_DIR / f"kraken_spot/trades/BTC-USD/{day}_BTC-USD.csv.gz", "trades", 10.0, day_start_ms, day_end_ms)
        bn_tr_px, _ = load_venue_50ms_grid(DATA_DIR / f"binance_spot/trades/BTCUSDT/{day}_BTCUSDT.csv.gz", "trades", 104.0, day_start_ms, day_end_ms)

        zp = DATA_DIR / f"polymarket/l2/btc-15m/{day}_btc-15m.zip"
        with zipfile.ZipFile(zp) as zf:
            members = sorted([n for n in zf.namelist() if n.endswith(".parquet")])
            pick = [members[i] for i in np.linspace(0, len(members) - 1, min(24, len(members)), dtype=int)]
            for name in pick:
                m_re = SLUG_TS_RE.search(name)
                if not m_re:
                    continue
                ws_ms = int(m_re.group(1)) * 1000
                we_ms = ws_ms + 900_000
                l2 = pl.read_parquet(zf.open(name)).filter(pl.col("best_bid").is_not_null() & pl.col("best_ask").is_not_null())
                if len(l2) < 50:
                    continue
                # Polymarket arrival in Dublin = exch_ts + 11ms
                pm_ts = l2["timestamp"].dt.epoch("ms").to_numpy() + 11
                pm_mid = 0.5 * (l2["best_bid"].to_numpy().astype(np.float64) + l2["best_ask"].to_numpy().astype(np.float64))
                valid = (l2["best_ask"].to_numpy() > l2["best_bid"].to_numpy()) & (pm_mid >= 0.15) & (pm_mid <= 0.85)
                if np.sum(valid) < 50:
                    continue
                pm_ts = pm_ts[valid]
                pm_mid = pm_mid[valid]

                # Sample every 500ms inside [ws+15s, we-80s]
                i_start = max(25, (ws_ms + 15_000 - day_start_ms) // 50)
                i_end = min(len(grid_ms) - 45, (we_ms - 80_000 - day_start_ms) // 50)
                if i_end <= i_start + 50:
                    continue
                idxs = np.arange(i_start, i_end, 10, dtype=np.int64)  # every 500ms
                t_eval = grid_ms[idxs]
                ip_now = np.searchsorted(pm_ts, t_eval, side="right") - 1
                ip_500 = np.searchsorted(pm_ts, t_eval + 500, side="right") - 1
                ip_2s = np.searchsorted(pm_ts, t_eval + 2000, side="right") - 1
                ok = (ip_now >= 0) & (ip_500 >= 0) & (ip_2s >= 0)
                if np.sum(ok) < 20:
                    continue
                idxs = idxs[ok]
                t_eval = t_eval[ok]
                m_now = pm_mid[ip_now[ok]]
                y_500 = pm_mid[ip_500[ok]] - m_now
                y_2s = pm_mid[ip_2s[ok]] - m_now

                rem_sec = np.maximum((we_ms - t_eval) / 1000.0, 10.0)
                delta = norm_pdf_vec(m_now) / (0.00028 * np.sqrt(rem_sec))

                def _sig(arr: np.ndarray, lag_steps: int) -> np.ndarray:
                    p1 = arr[idxs]
                    p0 = arr[idxs - lag_steps]
                    r = np.where((p1 > 0) & (p0 > 0), np.log(np.maximum(p1, 1.0) / np.maximum(p0, 1.0)), 0.0)
                    return delta * r

                # 6 signals: [db_bt, db_tr, cb_bt, cb_tr, kr_tr, bn_tr]
                s500 = np.column_stack([
                    _sig(db_bt_px, 10),
                    _sig(db_tr_px, 10),
                    _sig(cb_bt_px, 10),
                    _sig(cb_tr_px, 10),
                    _sig(kr_tr_px, 10),
                    _sig(bn_tr_px, 10),
                ])
                s250 = np.column_stack([
                    _sig(db_bt_px, 5),
                    _sig(db_tr_px, 5),
                    _sig(cb_bt_px, 5),
                    _sig(cb_tr_px, 5),
                    _sig(kr_tr_px, 5),
                    _sig(bn_tr_px, 5),
                ])
                X_500_list.append(s500)
                X_250_list.append(s250)
                Y_500_list.append(y_500)
                Y_2s_list.append(y_2s)

    X5 = np.vstack(X_500_list)
    X2 = np.vstack(X_250_list)
    Y5 = np.concatenate(Y_500_list)
    Y2 = np.concatenate(Y_2s_list)
    names = ["Deribit_BT(+7ms)", "Deribit_TR(+7ms)", "Coinbase_BT(+38ms)", "Coinbase_TR(+38ms)", "Kraken_TR(+10ms)", "Binance_TR(+104ms)"]
    print(f"Total IS evaluation points: {len(Y2):,}")

    print("\n--- Standalone Signal Correlations & Predictive Edge (at Dublin arrival time!) ---")
    print(f"{'Venue Feed':22s} | {'Corr(+500ms)':>12s} | {'Corr(+2s)':>10s} | {'Mean +2s if |sig|>=1.0c':>23s} | {'Count':>7s}")
    for j, nm in enumerate(names):
        s = X5[:, j]
        c5 = float(np.corrcoef(s, Y5)[0, 1])
        c2 = float(np.corrcoef(s, Y2)[0, 1])
        m_pos = s >= 0.010
        m_neg = s <= -0.010
        signed = np.concatenate([Y2[m_pos], -Y2[m_neg]]) * 100.0
        avg_e = float(np.mean(signed)) if len(signed) else 0.0
        print(f"{nm:22s} | {c5:+12.4f} | {c2:+10.4f} | {avg_e:+21.2f}c | {len(signed):7d}")

    # Multivariate OLS on [Deribit_BT, Coinbase_BT, Kraken_TR, Binance_TR] -> Y2 (future +2s Poly move)
    keep = [0, 2, 4, 5]
    Xk = X5[:, keep]
    w, _, _, _ = np.linalg.lstsq(Xk, Y2, rcond=None)
    pred = Xk @ w
    c_blend_2 = float(np.corrcoef(pred, Y2)[0, 1])
    c_blend_5 = float(np.corrcoef(pred, Y5)[0, 1])
    w_norm = w / np.sum(np.abs(w))
    print("\n--- Multivariate Regression (4-Venue Blend: Deribit_BT + Coinbase_BT + Kraken_TR + Binance_TR -> Poly +2s) ---")
    for idx_k, wi, wn in zip(keep, w, w_norm):
        print(f"  {names[idx_k]:22s}: raw_beta = {wi:+.4f}  |  norm_weight = {wn:+.3f}")
    print(f"  4-Venue Blend Corr(+500ms) = {c_blend_5:+.4f} | Corr(+2s) = {c_blend_2:+.4f}")

    # Also 3-venue clean blend: Deribit_BT + Coinbase_BT + Binance_TR
    keep3 = [0, 2, 5]
    X3 = X5[:, keep3]
    w3, _, _, _ = np.linalg.lstsq(X3, Y2, rcond=None)
    p3 = X3 @ w3
    w3n = w3 / np.sum(np.abs(w3))
    print("\n--- Clean 3-Venue Blend (Deribit_BT + Coinbase_BT + Binance_TR -> Poly +2s) ---")
    for idx_k, wi, wn in zip(keep3, w3, w3n):
        print(f"  {names[idx_k]:22s}: raw_beta = {wi:+.4f}  |  norm_weight = {wn:+.3f}")
    print(f"  3-Venue Blend Corr(+500ms) = {float(np.corrcoef(p3, Y5)[0, 1]):+.4f} | Corr(+2s) = {float(np.corrcoef(p3, Y2)[0, 1]):+.4f}")

    # Compare +2s signed edge when |blend_sig| >= 1.0c (using normalized weights so scale matches 1.0c bin_delta*r!)
    sig_3 = X3 @ w3n
    m_pos = sig_3 >= 0.010
    m_neg = sig_3 <= -0.010
    e_3 = np.concatenate([Y2[m_pos], -Y2[m_neg]]) * 100.0
    print(f"  3-Venue Blend (|sig_blend| >= 1.0c): mean +2s Poly move = {np.mean(e_3):+.2f}c (n={len(e_3):,})")


if __name__ == "__main__":
    calibrate_is()
