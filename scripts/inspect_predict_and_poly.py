"""
检查 Predict.fun 单市场 L2 / onchain_fills 大小与结构，
并验证 pm-hftbacktest 对已下载的 Polymarket sol-15m L2 + trades 的转换与回测冒烟测试。
"""

from __future__ import annotations

import json
import sys
import urllib.request
import zipfile
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
from download_data import load_api_key  # noqa: E402


def check_predict_sample() -> None:
    key = load_api_key()
    urls = [
        ("Predict 5m L2 (4643165)", "https://download.tickid.link/v1/3rdparty/predict_fun/l2/2026/11/20/4643165.parquet"),
        ("Predict 5m fills (4643165)", "https://download.tickid.link/v1/3rdparty/predict_fun/onchain_fills/2026/11/20/4643165.parquet"),
        ("Predict 15m L2 (4643173)", "https://download.tickid.link/v1/3rdparty/predict_fun/l2/2026/11/20/4643173.parquet"),
        ("Predict 15m fills (4643173)", "https://download.tickid.link/v1/3rdparty/predict_fun/onchain_fills/2026/11/20/4643173.parquet"),
    ]
    print("=== Predict.fun HEAD check ===")
    for label, url in urls:
        req = urllib.request.Request(
            url,
            method="HEAD",
            headers={
                "api_key": key,
                "User-Agent": "beta-download-client/1",
                "Accept-Encoding": "identity",
            },
        )
        try:
            with urllib.request.urlopen(req, timeout=15) as r:
                sz = int(r.headers.get("Content-Length", 0)) / 1024.0
                print(f"  [OK {r.status}] {label}: {sz:.1f} KB")
        except Exception as e:
            print(f"  [ERR] {label}: {e}")


def check_poly_hbt_smoke() -> None:
    l2_zip = ROOT / "data/polymarket/l2/sol-15m/2026-10-22_sol-15m.zip"
    tr_zip = ROOT / "data/polymarket/trades/sol-15m/2026-10-22_sol-15m.zip"
    if not l2_zip.exists():
        print("sol-15m L2 zip not ready yet")
        return

    from hftbacktest import (
        BacktestAssetPoly,
        ROIVectorMarketDepthBacktest,
        init_orderbook,
        polymarket_to_hbt,
    )

    with zipfile.ZipFile(l2_zip) as zf_l2, zipfile.ZipFile(tr_zip) as zf_tr:
        names = sorted(zf_l2.namelist())
        sample = names[len(names) // 2]
        print(f"\n=== Polymarket L2 + trades smoke test: {sample} ===")
        l2_df = pl.read_parquet(zf_l2.open(sample))
        tr_df = pl.read_parquet(zf_tr.open(sample)) if sample in zf_tr.namelist() else None
        print("  L2 rows:", len(l2_df), "event_types:", l2_df["event_type"].value_counts().to_dict(as_series=False))
        print("  L2 resolved rows:", l2_df.filter(pl.col("event_type") == "market_resolved").select(["timestamp", "winning_outcome"]))
        if tr_df is not None:
            print("  Trades rows:", len(tr_df), "outcomes:", tr_df["outcome"].value_counts().to_dict(as_series=False))

        ev = polymarket_to_hbt(l2_df, tr_df)
        print("  Converted HBT events:", len(ev), "dtype:", ev.dtype)
        asset = (
            BacktestAssetPoly()
            .data(ev)
            .constant_latency(150_000_000, 150_000_000)
            .binary_fee_model(0.0, 0.05)
        )
        hbt = ROIVectorMarketDepthBacktest([asset])
        ok = init_orderbook(hbt, 0)
        d = hbt.depth(0)
        print(f"  init_orderbook={ok}, best_bid={d.best_bid:.4f}, best_ask={d.best_ask:.4f}, ts={hbt.current_timestamp}")
        hbt.close()


if __name__ == "__main__":
    check_predict_sample()
    check_poly_hbt_smoke()
