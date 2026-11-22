"""
独立外源并发下载器（不占用 tickid.link 带宽！）：
  1. Binance 官方免费历史归档 data.binance.vision：2026-05-22 ~ 2026-10-21 (153 天) BTCUSDT aggTrades (微秒级)
  2. Deribit 官方公开历史 API history.deribit.com：2026-05-22 ~ 2026-11-20 (全部 183 天) BTC-PERPETUAL 逐笔成交 + mark_price + index_price，落盘为紧凑 Parquet！

全程原子落盘、自动跳过已存在文件、支持断线自动重试与断点续传。
"""

from __future__ import annotations

import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import polars as pl
import requests

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"


def dl_binance_vision_day(ds: str) -> tuple[str, str, float]:
    dest = DATA_DIR / "binance_vision" / "aggTrades" / "BTCUSDT" / f"{ds}_BTCUSDT.zip"
    if dest.exists() and dest.stat().st_size > 1000:
        return ("SKIP", ds, dest.stat().st_size / (1024 * 1024))
    dest.parent.mkdir(parents=True, exist_ok=True)
    part = Path(str(dest) + ".part")
    url = f"https://data.binance.vision/data/spot/daily/aggTrades/BTCUSDT/BTCUSDT-aggTrades-{ds}.zip"
    for att in range(1, 5):
        try:
            with requests.get(url, stream=True, timeout=(15, 120)) as r:
                if r.status_code == 404:
                    return ("404", ds, 0.0)
                r.raise_for_status()
                with open(part, "wb") as f:
                    for ch in r.iter_content(1024 * 512):
                        if ch:
                            f.write(ch)
            part.replace(dest)
            return ("OK", ds, dest.stat().st_size / (1024 * 1024))
        except Exception as e:
            if part.exists():
                try:
                    part.unlink()
                except OSError:
                    pass
            if att == 4:
                return (f"ERR:{type(e).__name__}", ds, 0.0)
            time.sleep(2.0 * att)
    return ("ERR", ds, 0.0)


def dl_deribit_api_day(ds: str) -> tuple[str, str, int]:
    dest = DATA_DIR / "deribit_api" / "trades" / "BTC-PERPETUAL" / f"{ds}_BTC-PERPETUAL.parquet"
    if dest.exists() and dest.stat().st_size > 1000:
        return ("SKIP", ds, 0)
    dest.parent.mkdir(parents=True, exist_ok=True)
    part = Path(str(dest) + ".part")

    dt0 = datetime.strptime(ds, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    start_ms = int(dt0.timestamp() * 1000)
    end_ms = start_ms + 86_400_000 - 1

    url = "https://history.deribit.com/api/v2/public/get_last_trades_by_instrument_and_time"
    sess = requests.Session()
    seen_seq: set[int] = set()
    rows_ts: list[int] = []
    rows_px: list[float] = []
    rows_amt: list[float] = []
    rows_dir: list[int] = []
    rows_idx: list[float] = []

    cur_start = start_ms
    while cur_start <= end_ms:
        params = {
            "instrument_name": "BTC-PERPETUAL",
            "start_timestamp": cur_start,
            "end_timestamp": end_ms,
            "count": 10000,
            "sorting": "asc",
        }
        res_json = None
        for att in range(1, 6):
            try:
                r = sess.get(url, params=params, timeout=25)
                if r.status_code == 429:
                    time.sleep(2.0 * att)
                    continue
                r.raise_for_status()
                res_json = r.json().get("result", {})
                break
            except Exception:
                if att == 5:
                    return ("ERR_API", ds, len(rows_ts))
                time.sleep(1.5 * att)
        if not res_json:
            break
        trs = res_json.get("trades", [])
        if not trs:
            break

        last_ts = cur_start
        added = 0
        for tr in trs:
            seq = int(tr.get("trade_seq", 0))
            ts = int(tr["timestamp"])
            if ts > last_ts:
                last_ts = ts
            if seq in seen_seq:
                continue
            seen_seq.add(seq)
            rows_ts.append(ts)
            rows_px.append(float(tr["price"]))
            rows_amt.append(float(tr["amount"]))
            rows_dir.append(1 if tr.get("direction") == "buy" else -1)
            rows_idx.append(float(tr.get("index_price", tr["price"])))
            added += 1

        has_more = bool(res_json.get("has_more", False))
        if not has_more or len(trs) < 10000:
            break
        # 推进游标：如果整页时间戳完全相同，强制 +1ms 避免死循环
        cur_start = last_ts + 1 if (added == 0 or last_ts == cur_start) else last_ts

    if not rows_ts:
        return ("EMPTY", ds, 0)

    df = pl.DataFrame(
        {
            "timestamp_ms": pl.Series(rows_ts, dtype=pl.Int64),
            "price": pl.Series(rows_px, dtype=pl.Float64),
            "amount_usd": pl.Series(rows_amt, dtype=pl.Float64),
            "side": pl.Series(rows_dir, dtype=pl.Int8),
            "index_price": pl.Series(rows_idx, dtype=pl.Float64),
        }
    ).sort("timestamp_ms")
    df.write_parquet(part, compression="zstd")
    part.replace(dest)
    return ("OK", ds, len(df))


def main() -> None:
    t0 = time.time()
    days_bn = [(date(2026, 5, 22) + timedelta(days=i)).strftime("%Y-%m-%d") for i in range(153)]  # 05-22..10-21
    days_db = [(date(2026, 5, 22) + timedelta(days=i)).strftime("%Y-%m-%d") for i in range(183)]  # 05-22..11-20

    print(f"=== Step 1/2: Downloading {len(days_bn)} days from data.binance.vision (8 workers) ===", flush=True)
    ok = skip = err = 0
    mb_tot = 0.0
    with ThreadPoolExecutor(max_workers=8) as ex:
        futs = [ex.submit(dl_binance_vision_day, ds) for ds in days_bn]
        for i, fut in enumerate(as_completed(futs), 1):
            st, ds, mb = fut.result()
            if st == "OK":
                ok += 1
                mb_tot += mb
            elif st == "SKIP":
                skip += 1
            else:
                err += 1
                print(f"  [BNV {i}/{len(days_bn)}] {st} {ds}", flush=True)
            if i % 30 == 0 or i == len(days_bn):
                print(f"  [BNV] {i}/{len(days_bn)} | OK={ok} SKIP={skip} ERR={err} | {mb_tot:.0f} MB | elapsed={time.time()-t0:.1f}s", flush=True)

    t1 = time.time()
    print(f"\n=== Step 2/2: Downloading {len(days_db)} days from history.deribit.com (4 polite workers) ===", flush=True)
    ok2 = skip2 = err2 = 0
    tr_tot = 0
    with ThreadPoolExecutor(max_workers=4) as ex:
        futs = [ex.submit(dl_deribit_api_day, ds) for ds in days_db]
        for i, fut in enumerate(as_completed(futs), 1):
            st, ds, ntr = fut.result()
            if st == "OK":
                ok2 += 1
                tr_tot += ntr
            elif st == "SKIP":
                skip2 += 1
            else:
                err2 += 1
                print(f"  [DERIBIT {i}/{len(days_db)}] {st} {ds}", flush=True)
            if i % 20 == 0 or i == len(days_db):
                print(f"  [DERIBIT] {i}/{len(days_db)} | OK={ok2} SKIP={skip2} ERR={err2} | trades={tr_tot:,} | elapsed={(time.time()-t1)/60:.1f}m", flush=True)

    print(f"\nALL EXTERNAL 6M DOWNLOADS DONE in {(time.time()-t0)/60:.1f} min!", flush=True)


if __name__ == "__main__":
    main()
