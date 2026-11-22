"""
显微镜级诊断脚本：
1. 检查 Binance 纯收益（不减 d_poly_mid！）对未来 0.5s / 2s / 5s / 15s Polymarket 盘口价格的真实预测力（单位：美分）
2. 检查 Polymarket 盘口变动 d_poly_mid 自身是动量还是均值回归
3. 打印单个市场在 pm-hftbacktest 中的前 20 笔真实成交明细（买/卖、成交价、成交瞬间盘口、成交后 1s/5s/15s 盘口），彻底看清盈亏来源！
"""

from __future__ import annotations

import math
import re
import sys
import zipfile
from pathlib import Path

import numpy as np
import polars as pl
from hftbacktest import (
    BacktestAssetPoly,
    GTX,
    LIMIT,
    ROIVectorMarketDepthBacktest,
    init_orderbook,
    polymarket_to_hbt,
)
from numba import njit

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
from binance_leadlag_mm import _norm_inv, _norm_pdf, load_binance_trades_50ms  # noqa: E402

DATA_DIR = ROOT / "data"
SLUG_TS_RE = re.compile(r"-(\d+)\.parquet$")


def diagnose_predictive_alpha() -> None:
    days = ["2026-10-22", "2026-10-24", "2026-10-26", "2026-10-28", "2026-10-30"]
    print("=== 1. 因果信号对未来 Polymarket Mid 变化的真实预测力 (BTC-15m, 5天40市场) ===")

    # 收集信号与未来收益
    bn_sigs = []
    poly_moms = []
    fut_500ms = []
    fut_2s = []
    fut_5s = []
    fut_15s = []
    cur_spreads = []

    for day in days:
        bn_ts_ns, bn_px, _ = load_binance_trades_50ms(
            DATA_DIR / "binance_spot/trades/BTCUSDT" / f"{day}_BTCUSDT.csv.gz", step_ms=50
        )
        bn_ts_ms = bn_ts_ns // 1_000_000
        zp = DATA_DIR / "polymarket/l2/btc-15m" / f"{day}_btc-15m.zip"
        with zipfile.ZipFile(zp) as zf:
            names = sorted([n for n in zf.namelist() if n.endswith(".parquet")])[::12]
            for name in names:
                ws = int(SLUG_TS_RE.search(name).group(1)) * 1000
                we = ws + 900_000
                df = pl.read_parquet(zf.open(name), columns=["local_timestamp", "event_type", "best_bid", "best_ask"])
                pc = df.filter(
                    (pl.col("event_type") == "price_change")
                    & pl.col("best_bid").is_not_null()
                    & pl.col("best_ask").is_not_null()
                )
                if len(pc) < 500:
                    continue
                p_ts = pc["local_timestamp"].dt.epoch("ms").to_numpy()
                p_bid = pc["best_bid"].to_numpy()
                p_ask = pc["best_ask"].to_numpy()
                p_mid = 0.5 * (p_bid + p_ask)

                # 按 250ms 网格采样 [ws+60s, we-120s]
                grid = np.arange(ws + 60_000, we - 120_000, 250, dtype=np.int64)
                pi = np.searchsorted(p_ts, grid, side="right") - 1
                bi = np.searchsorted(bn_ts_ms, grid, side="right") - 1
                bi_prev = np.searchsorted(bn_ts_ms, grid - 500, side="right") - 1
                pi_prev = np.searchsorted(p_ts, grid - 500, side="right") - 1

                pi_500 = np.searchsorted(p_ts, grid + 500, side="right") - 1
                pi_2s = np.searchsorted(p_ts, grid + 2000, side="right") - 1
                pi_5s = np.searchsorted(p_ts, grid + 5000, side="right") - 1
                pi_15s = np.searchsorted(p_ts, grid + 15000, side="right") - 1

                valid = (pi >= 0) & (bi >= 0) & (bi_prev >= 0) & (pi_prev >= 0) & (pi_15s >= 0)
                idx = np.nonzero(valid)[0]
                for k in idx:
                    m0 = p_mid[pi[k]]
                    if not (0.10 <= m0 <= 0.90):
                        continue
                    rem_s = max((we - grid[k]) / 1000.0, 30.0)
                    # Delta * 500ms Binance log-return
                    ret_bn = math.log(bn_px[bi[k]] / bn_px[bi_prev[k]])
                    d_inv = float(_norm_inv(m0))
                    delta = float(_norm_pdf(d_inv)) / (0.00028 * math.sqrt(rem_s))
                    sig_bn = delta * ret_bn * 100.0  # 美分
                    dp_prev = (m0 - p_mid[pi_prev[k]]) * 100.0  # 美分

                    bn_sigs.append(sig_bn)
                    poly_moms.append(dp_prev)
                    fut_500ms.append((p_mid[pi_500[k]] - m0) * 100.0)
                    fut_2s.append((p_mid[pi_2s[k]] - m0) * 100.0)
                    fut_5s.append((p_mid[pi_5s[k]] - m0) * 100.0)
                    fut_15s.append((p_mid[pi_15s[k]] - m0) * 100.0)
                    cur_spreads.append((p_ask[pi[k]] - p_bid[pi[k]]) * 100.0)

    bn_s = np.array(bn_sigs)
    pm_s = np.array(poly_moms)
    f500 = np.array(fut_500ms)
    f2 = np.array(fut_2s)
    f5 = np.array(fut_5s)
    f15 = np.array(fut_15s)
    sp = np.array(cur_spreads)

    print(f"Total samples: {len(bn_s):,}, mean spread={sp.mean():.2f}¢")
    print("\n--- 按纯 Binance 500ms 理论跳动 (sig_bn = Delta * ret_500ms, 美分) 分桶看未来 Polymarket 走势 ---")
    for lo, hi in [(-99, -3.0), (-3.0, -1.5), (-1.5, -0.5), (-0.5, 0.5), (0.5, 1.5), (1.5, 3.0), (3.0, 99)]:
        mask = (bn_s >= lo) & (bn_s < hi)
        if mask.sum() == 0:
            continue
        print(
            f"  sig_bn in [{lo:+5.1f}, {hi:+5.1f})¢ (n={mask.sum():6d}): "
            f"fut_500ms={f500[mask].mean():+.3f}¢ | fut_2s={f2[mask].mean():+.3f}¢ | "
            f"fut_5s={f5[mask].mean():+.3f}¢ | fut_15s={f15[mask].mean():+.3f}¢"
        )

    print("\n--- 按过去 500ms Polymarket 自身跳动 (dp_prev, 美分) 分桶看未来 Polymarket 走势 ---")
    for lo, hi in [(-99, -2.5), (-2.5, -1.0), (-1.0, -0.2), (-0.2, 0.2), (0.2, 1.0), (1.0, 2.5), (2.5, 99)]:
        mask = (pm_s >= lo) & (pm_s < hi)
        if mask.sum() == 0:
            continue
        print(
            f"  dp_prev in [{lo:+5.1f}, {hi:+5.1f})¢ (n={mask.sum():6d}): "
            f"fut_500ms={f500[mask].mean():+.3f}¢ | fut_2s={f2[mask].mean():+.3f}¢ | "
            f"fut_5s={f5[mask].mean():+.3f}¢ | fut_15s={f15[mask].mean():+.3f}¢"
        )


def diagnose_hbt_fills() -> None:
    print("\n=== 2. 显微镜检查单个 Polymarket 市场在 pm-hftbacktest 里的成交明细 ===")
    day = "2026-10-22"
    l2_zp = DATA_DIR / "polymarket/l2/btc-15m" / f"{day}_btc-15m.zip"
    tr_zp = DATA_DIR / "polymarket/trades/btc-15m" / f"{day}_btc-15m.zip"
    with zipfile.ZipFile(l2_zp) as z1, zipfile.ZipFile(tr_zp) as z2:
        name = sorted([n for n in z1.namelist() if n.endswith(".parquet")])[40]
        l2_df = pl.read_parquet(z1.open(name))
        tr_df = pl.read_parquet(z2.open(name))
        print("Market:", name, "L2 rows:", len(l2_df), "Trade rows:", len(tr_df))
        print("Trade outcome counts:", tr_df["outcome"].value_counts().to_dict(as_series=False))
        ev = polymarket_to_hbt(l2_df, tr_df)

    # 检查 ev 中 TRADE_EVENT 数量和方向分布
    from hftbacktest import BUY_EVENT, SELL_EVENT, TRADE_EVENT
    is_tr = (ev["ev"] & TRADE_EVENT) == TRADE_EVENT
    is_buy = (ev["ev"] & BUY_EVENT) == BUY_EVENT
    is_sell = (ev["ev"] & SELL_EVENT) == SELL_EVENT
    print(f"HBT events total={len(ev)}, TRADE_EVENTs={is_tr.sum()} (BUY={int((is_tr & is_buy).sum())}, SELL={int((is_tr & is_sell).sum())})")
    tr_ev = ev[is_tr]
    if len(tr_ev) > 0:
        print("Sample HBT trade prices:", tr_ev["px"][:10], "qtys:", tr_ev["qty"][:10])


if __name__ == "__main__":
    diagnose_predictive_alpha()
    diagnose_hbt_fills()
