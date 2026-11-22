"""
全量 30 天（2026-10-22 .. 2026-11-20）Polymarket btc-5m / btc-15m / sol-15m 成交与毒流量（Markout）实证分析。
直接扫描 30 天全部 trades 日包（约 14,400 个市场），零抽样计算：
  1. 每日成交量、成交笔数、平均单笔大小
  2. 被动做市商（Maker）在成交后 1s / 5s / 15s / 30s / 60s 承受的真实逆向选择（Adverse Selection / Markout）
  3. 距离到期不同剩余时间段的成交量分布与毒流量变化
输出：
  outputs/poly_30d_trade_daily.parquet
  outputs/poly_30d_markout.parquet
"""

from __future__ import annotations

import re
import time
import zipfile
from pathlib import Path

import numpy as np
import polars as pl

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"
OUT_DIR = ROOT / "outputs"
OUT_DIR.mkdir(parents=True, exist_ok=True)

SLUG_TS_RE = re.compile(r"-(\d+)\.parquet$")
HORIZONS_SEC = [1, 5, 15, 30, 60]


def analyze_series(series: str, dur_sec: int) -> tuple[list[dict], list[dict]]:
    t0 = time.time()
    tr_dir = DATA_DIR / "polymarket" / "trades" / series
    daily_rows = []
    # 累计 Markout（按 horizon 分桶）
    mk_sum = {h: 0.0 for h in HORIZONS_SEC}
    mk_cnt = {h: 0 for h in HORIZONS_SEC}
    # 按剩余时间分桶的 15s Markout
    # 桶：early (>60% rem), mid (20%-60%), late (<=20% rem)
    bucket_mk_sum = {"early": 0.0, "mid": 0.0, "late": 0.0}
    bucket_mk_cnt = {"early": 0, "mid": 0, "late": 0}
    bucket_vol = {"early": 0.0, "mid": 0.0, "late": 0.0}

    zips = sorted(tr_dir.glob("*.zip"))
    for zi, zp in enumerate(zips, 1):
        day = zp.name[:10]
        day_markets = 0
        day_trades = 0
        day_usd = 0.0
        day_mk15_sum = 0.0
        day_mk15_cnt = 0

        with zipfile.ZipFile(zp) as zf:
            for name in zf.namelist():
                m = SLUG_TS_RE.search(name)
                if not m:
                    continue
                win_start = int(m.group(1))
                win_end = win_start + dur_sec
                try:
                    df = pl.read_parquet(zf.open(name), columns=["timestamp", "outcome", "price", "size", "side"])
                except Exception:
                    continue
                if len(df) == 0:
                    continue

                day_markets += 1
                # 统一映射到 YES 侧价格和方向：
                # outcome == 'no' 时，等价 YES 价 = 1 - price，BUY NO 等价于 SELL YES
                ts_sec = df["timestamp"].dt.epoch("ms").to_numpy() / 1000.0
                outc = df["outcome"].to_list()
                px_raw = df["price"].to_numpy()
                sz = df["size"].to_numpy()
                side_raw = df["side"].to_list()

                yes_px = np.where(np.array([o == "no" for o in outc]), 1.0 - px_raw, px_raw)
                # taker_sign: +1 表示 Taker 主动买 YES（即 Maker 卖出 YES），-1 表示 Taker 主动卖 YES（Maker 买入 YES）
                taker_sign = np.array(
                    [
                        (1.0 if s == "BUY" else -1.0) * (-1.0 if o == "no" else 1.0)
                        for s, o in zip(side_raw, outc)
                    ],
                    dtype=np.float64,
                )

                usd = px_raw * sz
                day_trades += len(df)
                day_usd += float(usd.sum())

                # 按时间排序，用 searchsorted 向量化计算每个成交后的价格移动（Maker 视角 Markout）
                order = np.argsort(ts_sec)
                ts_s = ts_sec[order]
                ypx = yes_px[order]
                tsgn = taker_sign[order]
                u_ord = usd[order]

                # 只统计活跃窗口内 [win_start, win_end] 的成交
                in_win = (ts_s >= win_start) & (ts_s <= win_end)
                if not np.any(in_win):
                    continue
                idx_w = np.nonzero(in_win)[0]
                rem_frac = (win_end - ts_s[idx_w]) / float(dur_sec)

                for b_name, mask_b in [
                    ("early", rem_frac > 0.60),
                    ("mid", (rem_frac <= 0.60) & (rem_frac > 0.20)),
                    ("late", rem_frac <= 0.20),
                ]:
                    if np.any(mask_b):
                        bucket_vol[b_name] += float(u_ord[idx_w[mask_b]].sum())

                # 对每个时间窗口计算 Maker 视角的 Markout（单位：美分/股）：
                # Maker 买 YES (tsgn = -1): markout = future_px - fill_px
                # Maker 卖 YES (tsgn = +1): markout = fill_px - future_px
                # 统一公式：maker_markout = -tsgn * (future_px - fill_px)
                for h in HORIZONS_SEC:
                    target_t = ts_s[idx_w] + h
                    j = np.searchsorted(ts_s, target_t, side="left")
                    valid = (j < len(ts_s)) & (ts_s[np.minimum(j, len(ts_s) - 1)] <= win_end + 5)
                    if not np.any(valid):
                        continue
                    iv = idx_w[valid]
                    jv = j[valid]
                    # 单位：美分（cents = * 100）
                    mk = -tsgn[iv] * (ypx[jv] - ypx[iv]) * 100.0
                    mk_sum[h] += float(mk.sum())
                    mk_cnt[h] += len(mk)
                    if h == 15:
                        day_mk15_sum += float(mk.sum())
                        day_mk15_cnt += len(mk)
                        rf_v = (win_end - ts_s[iv]) / float(dur_sec)
                        for b_name, mask_b in [
                            ("early", rf_v > 0.60),
                            ("mid", (rf_v <= 0.60) & (rf_v > 0.20)),
                            ("late", rf_v <= 0.20),
                        ]:
                            if np.any(mask_b):
                                bucket_mk_sum[b_name] += float(mk[mask_b].sum())
                                bucket_mk_cnt[b_name] += int(mask_b.sum())

        daily_rows.append(
            {
                "series": series,
                "date": day,
                "markets": day_markets,
                "trades": day_trades,
                "volume_usd": day_usd,
                "avg_trade_usd": day_usd / max(day_trades, 1),
                "maker_markout_15s_cents": day_mk15_sum / max(day_mk15_cnt, 1),
            }
        )
        if zi % 10 == 0 or zi == len(zips):
            print(f"  [{series}] {zi}/{len(zips)} days ({time.time() - t0:.1f}s)", flush=True)

    mk_rows = []
    for h in HORIZONS_SEC:
        mk_rows.append(
            {
                "series": series,
                "metric_type": "horizon",
                "key": f"{h}s",
                "mean_cents": mk_sum[h] / max(mk_cnt[h], 1),
                "count": mk_cnt[h],
                "volume_usd": 0.0,
            }
        )
    for b in ("early", "mid", "late"):
        mk_rows.append(
            {
                "series": series,
                "metric_type": "phase_15s",
                "key": b,
                "mean_cents": bucket_mk_sum[b] / max(bucket_mk_cnt[b], 1),
                "count": bucket_mk_cnt[b],
                "volume_usd": bucket_vol[b],
            }
        )
    return daily_rows, mk_rows


def main() -> None:
    all_daily = []
    all_mk = []
    for series, dur in [("btc-5m", 300), ("btc-15m", 900), ("sol-15m", 900)]:
        d_rows, m_rows = analyze_series(series, dur)
        all_daily.extend(d_rows)
        all_mk.extend(m_rows)

    df_d = pl.DataFrame(all_daily)
    df_m = pl.DataFrame(all_mk)
    df_d.write_parquet(OUT_DIR / "poly_30d_trade_daily.parquet")
    df_m.write_parquet(OUT_DIR / "poly_30d_markout.parquet")

    print("\n=== 30-Day Polymarket Trade Summary ===")
    print(
        df_d.group_by("series").agg(
            pl.col("markets").sum(),
            pl.col("trades").sum(),
            (pl.col("volume_usd").sum() / 1e6).alias("vol_m_usd"),
            pl.col("maker_markout_15s_cents").mean().alias("avg_mk15_cents"),
        )
    )
    print("\n=== Maker Adverse Selection (Markout in Cents, Negative = Toxic Flow Loss) ===")
    print(df_m)


if __name__ == "__main__":
    main()
