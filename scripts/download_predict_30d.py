"""
从已下载的 30 天 Predict.fun lifecycle 文件中筛选每天均匀分布的 BTC 5m / 15m 市场，
保存市场清单 data/predict_fun/btc_30d_catalog.parquet 并并发下载其 L2 盘口文件。
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
from download_data import BASE_URL, DATA_DIR, run_downloads  # noqa: E402


def build_predict_catalog(per_day_5m: int = 8, per_day_15m: int = 8) -> pl.DataFrame:
    lf_dir = DATA_DIR / "predict_fun" / "lifecycle"
    rows = []
    for f in sorted(lf_dir.glob("*_markets_lifecycle.parquet")):
        day_str = f.name[:10]
        lf = pl.read_parquet(f)
        btc = lf.filter(pl.col("patch_json").str.contains("BTCUSDT")).sort(["market_id", "local_timestamp"])
        day_5m = []
        day_15m = []
        for mid_t, g in btc.group_by("market_id"):
            mid = int(mid_t[0])
            ts_start = ts_end = None
            sp = ep = None
            provider = None
            for r in g.iter_rows(named=True):
                try:
                    vd = json.loads(r["patch_json"]).get("variantData", {})
                except Exception:
                    continue
                if vd.get("priceFeedSymbol") != "BTCUSDT":
                    continue
                if vd.get("startPrice") is not None and vd.get("endPrice") is None and ts_start is None:
                    ts_start = r["local_timestamp"]
                    sp = float(vd["startPrice"])
                    provider = vd.get("priceFeedProvider", "")
                if vd.get("endPrice") is not None:
                    ts_end = r["local_timestamp"]
                    ep = float(vd["endPrice"])
                    if sp is None and vd.get("startPrice") is not None:
                        sp = float(vd["startPrice"])
            if ts_start is None or ts_end is None or sp is None or ep is None:
                continue
            dur_min = round((ts_end - ts_start).total_seconds() / 60.0)
            if ep > sp:
                settle = 1.0
            elif ep < sp:
                settle = 0.0
            else:
                settle = 0.5
            rec = {
                "date": day_str,
                "market_id": mid,
                "timeframe": "5m" if 4 <= dur_min <= 6 else ("15m" if 14 <= dur_min <= 16 else f"{dur_min}m"),
                "provider": provider or "",
                "start_price": sp,
                "end_price": ep,
                "settle_price": settle,
                "start_ts": ts_start,
                "end_ts": ts_end,
            }
            if rec["timeframe"] == "5m":
                day_5m.append(rec)
            elif rec["timeframe"] == "15m":
                day_15m.append(rec)

        day_5m.sort(key=lambda x: x["start_ts"])
        day_15m.sort(key=lambda x: x["start_ts"])

        def pick_evenly(arr: list[dict], k: int) -> list[dict]:
            if len(arr) <= k:
                return arr
            step = len(arr) / k
            return [arr[int(i * step + step * 0.5)] for i in range(k)]

        rows.extend(pick_evenly(day_5m, per_day_5m))
        rows.extend(pick_evenly(day_15m, per_day_15m))

    df = pl.DataFrame(rows)
    out = DATA_DIR / "predict_fun" / "btc_30d_catalog.parquet"
    df.write_parquet(out)
    print(f"Saved catalog: {out} ({len(df)} markets: 5m={len(df.filter(pl.col('timeframe')=='5m'))}, 15m={len(df.filter(pl.col('timeframe')=='15m'))})")
    return df


def main() -> None:
    df = build_predict_catalog(per_day_5m=8, per_day_15m=8)
    tasks = []
    for r in df.iter_rows(named=True):
        y, m, d = r["date"].split("-")
        mid = r["market_id"]
        url = f"{BASE_URL}/v1/3rdparty/predict_fun/l2/{y}/{m}/{d}/{mid}.parquet"
        dest = DATA_DIR / "predict_fun" / "l2" / r["timeframe"] / f"{r['date']}_{mid}.parquet"
        tasks.append((url, dest))
    print(f"Downloading {len(tasks)} Predict.fun L2 files across 30 days...")
    run_downloads(tasks, workers=10)


if __name__ == "__main__":
    main()
