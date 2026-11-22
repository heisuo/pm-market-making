"""
实证测量：Binance 现货 vs Chainlink 预言机 vs Polymarket 盘口的毫秒级领先滞后（Lead-Lag）与基差分布。
使用 2026-10-22 真实数据进行微秒级对齐，指导策略参数设计。
"""

from __future__ import annotations

import math
import zipfile
from decimal import Decimal
from pathlib import Path

import numpy as np
import polars as pl

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"


def load_binance_trades_sampled(path: Path, step_ms: int = 50) -> tuple[np.ndarray, np.ndarray]:
    df = pl.read_csv(path, columns=["local_timestamp", "price"])
    ts_ms = df["local_timestamp"].to_numpy() // 1000
    px = df["price"].to_numpy()
    # 按 50ms 网格取最后一个已知成交价（零未来函数）
    t0 = (ts_ms[0] // step_ms) * step_ms
    t1 = (ts_ms[-1] // step_ms) * step_ms
    grid = np.arange(t0, t1 + step_ms, step_ms, dtype=np.int64)
    idx = np.searchsorted(ts_ms, grid, side="right") - 1
    valid = idx >= 0
    return grid[valid], px[idx[valid]]


def load_chainlink(path: Path) -> tuple[np.ndarray, np.ndarray]:
    df = pl.read_parquet(path, columns=["receiveMicrosecondTimestamp", "price"])
    ts_ms = df["receiveMicrosecondTimestamp"].cast(pl.Int64).to_numpy() // 1000
    scale = Decimal(10**18)
    px = np.array([float(Decimal(str(v)) / scale) for v in df["price"].to_list()], dtype=np.float64)
    order = np.argsort(ts_ms)
    return ts_ms[order], px[order]


def main() -> None:
    day = "2026-10-22"
    bn_path = DATA_DIR / "binance_spot/trades/SOLUSDT" / f"{day}_SOLUSDT.csv.gz"
    cl_path = DATA_DIR / "chainlink/streams/SOLUSD" / f"{day}_SOLUSD.parquet"
    poly_zip = DATA_DIR / "polymarket/l2/sol-15m" / f"{day}_sol-15m.zip"

    g_ts, bn_px = load_binance_trades_sampled(bn_path, step_ms=50)
    cl_ts, cl_px = load_chainlink(cl_path)

    # 1. Binance vs Chainlink 基差与滞后互相关
    cl_idx = np.searchsorted(cl_ts, g_ts, side="right") - 1
    ok = cl_idx >= 0
    g_ts = g_ts[ok]
    bn_px = bn_px[ok]
    cl_aligned = cl_px[cl_idx[ok]]

    basis_bps = (cl_aligned - bn_px) / bn_px * 10000.0
    print(f"=== 1. Chainlink vs Binance Spot ({day} SOL) ===")
    print(
        f"  Basis (CL - BN): mean={basis_bps.mean():+.2f} bps, std={basis_bps.std():.2f} bps, "
        f"p05={np.percentile(basis_bps, 5):+.2f}, p95={np.percentile(basis_bps, 95):+.2f}"
    )

    bn_ret = np.diff(np.log(bn_px))
    cl_ret = np.diff(np.log(cl_aligned))
    print("  Cross-corr(BN_ret[t], CL_ret[t + lag]) — positive lag means Binance LEADS Chainlink:")
    for lag_steps in [-4, -2, 0, 2, 4, 6, 10, 14, 20, 30, 40]:
        lag_ms = lag_steps * 50
        if lag_steps >= 0:
            x, y = bn_ret[: len(bn_ret) - lag_steps], cl_ret[lag_steps:]
        else:
            x, y = bn_ret[-lag_steps:], cl_ret[: len(cl_ret) + lag_steps]
        c = np.corrcoef(x, y)[0, 1]
        print(f"    lag={lag_ms:+5d}ms : corr={c:+.4f}")

    # 2. Binance Spot vs Polymarket L2 mid-price 滞后（在 12 个市场内汇总）
    print(f"\n=== 2. Binance Spot vs Polymarket sol-15m L2 Mid ({day}) ===")
    corrs = {lag_ms: [] for lag_ms in [-200, 0, 100, 200, 300, 500, 800, 1000, 1500, 2000]}
    with zipfile.ZipFile(poly_zip) as zf:
        names = sorted([n for n in zf.namelist() if n.endswith(".parquet")])[::8]
        for name in names:
            ws = int(name.split("-")[-1].replace(".parquet", "")) * 1000
            we = ws + 900_000
            df = pl.read_parquet(zf.open(name), columns=["local_timestamp", "event_type", "best_bid", "best_ask"])
            pc = df.filter((pl.col("event_type") == "price_change") & pl.col("best_bid").is_not_null() & pl.col("best_ask").is_not_null())
            if len(pc) < 200:
                continue
            p_ts = pc["local_timestamp"].dt.epoch("ms").to_numpy()
            p_mid = 0.5 * (pc["best_bid"].to_numpy() + pc["best_ask"].to_numpy())
            # 在 [ws+60s, we-120s] 按 100ms 对齐
            sub_grid = np.arange(ws + 60_000, we - 120_000, 100, dtype=np.int64)
            pi = np.searchsorted(p_ts, sub_grid, side="right") - 1
            bi = np.searchsorted(g_ts, sub_grid, side="right") - 1
            v = (pi >= 0) & (bi >= 0)
            if v.sum() < 500:
                continue
            pm = p_mid[pi[v]]
            bm = bn_px[bi[v]]
            # 用 500ms (5 步) 收益看相关性更清晰
            dr_b = np.log(bm[5:] / bm[:-5])
            dr_p = pm[5:] - pm[:-5]
            if np.std(dr_b) < 1e-8 or np.std(dr_p) < 1e-8:
                continue
            for lag_ms in corrs:
                k = lag_ms // 100
                if k >= 0:
                    x, y = dr_b[: len(dr_b) - k] if k > 0 else dr_b, dr_p[k:]
                else:
                    x, y = dr_b[-k:], dr_p[: len(dr_p) + k]
                c = np.corrcoef(x, y)[0, 1]
                if not math.isnan(c):
                    corrs[lag_ms].append(c)

    print("  Cross-corr(BN_500ms_ret[t], Poly_500ms_dmid[t + lag]) — positive lag means Binance LEADS Polymarket:")
    for lag_ms, vals in corrs.items():
        if vals:
            print(f"    lag={lag_ms:+5d}ms : mean_corr={np.mean(vals):+.4f} (n={len(vals)})")


if __name__ == "__main__":
    main()
