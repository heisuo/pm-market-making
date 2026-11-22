"""
下载半年（2026-05-22 ~ 2026-10-21，共 153 天）缺失的 Polymarket btc-15m L2 + Trades 日包，
以及 Deribit / Coinbase 最早可用区间（2026-10-13 ~ 2026-10-21）L1 book_ticker。
全程原子 .part 落盘、已存在自动跳过、完全支持断点续传！
"""

from __future__ import annotations

import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, timedelta
from pathlib import Path
from urllib.parse import quote

import requests

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
from download_data import BASE_URL, DATA_DIR, load_api_key  # noqa: E402


def download_one(url: str, dest: Path, headers: dict[str, str], max_retries: int = 4) -> tuple[str, Path, float]:
    if dest.exists() and dest.stat().st_size > 0:
        return ("SKIP", dest, dest.stat().st_size / (1024 * 1024))
    dest.parent.mkdir(parents=True, exist_ok=True)
    part = Path(str(dest) + ".part")

    for attempt in range(1, max_retries + 1):
        try:
            with requests.get(url, headers=headers, stream=True, timeout=(15, 180)) as r:
                if r.status_code == 404:
                    return ("404", dest, 0.0)
                if r.status_code == 403:
                    return ("403", dest, 0.0)
                r.raise_for_status()
                with open(part, "wb") as f:
                    for chunk in r.iter_content(chunk_size=1024 * 1024):
                        if chunk:
                            f.write(chunk)
            part.replace(dest)
            return ("OK", dest, dest.stat().st_size / (1024 * 1024))
        except Exception as e:
            if part.exists():
                try:
                    part.unlink()
                except OSError:
                    pass
            if attempt == max_retries:
                return (f"ERR:{type(e).__name__}", dest, 0.0)
            time.sleep(min(2.0 * attempt, 8.0))
    return ("ERR", dest, 0.0)


def main() -> None:
    hdr = {"api_key": load_api_key(), "User-Agent": "beta-download-client/1"}
    tasks: list[tuple[str, Path]] = []

    # 1) 2026-05-22 .. 2026-10-21 Polymarket btc-15m L2 + Trades (153 days; 10-22..11-20 already on disk)
    d = date(2026, 5, 22)
    end_d = date(2026, 10, 21)
    while d <= end_d:
        y, m, dd = d.strftime("%Y"), d.strftime("%m"), d.strftime("%d")
        ds = d.strftime("%Y-%m-%d")
        tasks.append((
            f"{BASE_URL}/v1/3rdparty/polymarket/trades/{y}/{m}/{dd}/btc-15m.zip",
            DATA_DIR / "polymarket" / "trades" / "btc-15m" / f"{ds}_btc-15m.zip",
        ))
        tasks.append((
            f"{BASE_URL}/v1/3rdparty/polymarket/l2/{y}/{m}/{dd}/btc-15m.zip",
            DATA_DIR / "polymarket" / "l2" / "btc-15m" / f"{ds}_btc-15m.zip",
        ))
        d += timedelta(days=1)

    # 2) 补齐 Deribit (10-13..10-21) 与 Coinbase (10-15..10-21) 最早 L1 book_ticker
    for venue, sym, start_day in [
        ("deribit_futures", "BTC-PERPETUAL", date(2026, 10, 13)),
        ("coinbase_spot", "BTC-USD", date(2026, 10, 15)),
    ]:
        cur = start_day
        while cur <= date(2026, 10, 21):
            y, m, dd = cur.strftime("%Y"), cur.strftime("%m"), cur.strftime("%d")
            ds = cur.strftime("%Y-%m-%d")
            tasks.append((
                f"{BASE_URL}/v1/csv/{venue}/book_ticker/{y}/{m}/{dd}/{quote(sym, safe='')}.csv.gz",
                DATA_DIR / venue / "book_ticker" / sym / f"{ds}_{sym}.csv.gz",
            ))
            cur += timedelta(days=1)

    print(f"Starting 6-month Polymarket (+early L1) download: {len(tasks)} files (8 workers, resumable)...", flush=True)
    t0 = time.time()
    ok = skip = f404 = err = 0
    tot_mb = 0.0

    with ThreadPoolExecutor(max_workers=8) as ex:
        futs = [ex.submit(download_one, u, p, hdr) for u, p in tasks]
        for i, fut in enumerate(as_completed(futs), 1):
            st, p, mb = fut.result()
            if st == "OK":
                ok += 1
                tot_mb += mb
            elif st == "SKIP":
                skip += 1
            elif st in ("404", "403"):
                f404 += 1
            else:
                err += 1
                print(f"  [{i}/{len(tasks)}] {st}  {p.name}", flush=True)
            if i % 15 == 0 or i == len(tasks):
                el = max(time.time() - t0, 0.1)
                print(
                    f"  [{i}/{len(tasks)}] OK={ok} SKIP={skip} 404={f404} ERR={err} | "
                    f"downloaded={tot_mb/1024:.2f} GB ({tot_mb/el:.1f} MB/s) | elapsed={el/60:.1f}m",
                    flush=True,
                )

    print(f"ALL POLYMARKET 6M DOWNLOADS DONE in {(time.time()-t0)/60:.1f} min | OK={ok} SKIP={skip} 404={f404} ERR={err} | {tot_mb/1024:.2f} GB", flush=True)


if __name__ == "__main__":
    main()
