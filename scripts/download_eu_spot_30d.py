"""探测并下载 30 天（2026-10-22..2026-11-20）欧美低延迟灯塔逐笔成交数据（Deribit + Coinbase + Kraken）。"""

from __future__ import annotations

import sys
from datetime import date, timedelta
from pathlib import Path
from urllib.parse import quote

import requests

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
from download_data import BASE_URL, DATA_DIR, load_api_key, run_downloads  # noqa: E402


def probe() -> None:
    hdr = {"api_key": load_api_key(), "User-Agent": "beta-download-client/1"}
    cands = [
        ("deribit_futures", "trades", "BTC-PERPETUAL"),
        ("deribit_futures", "book_ticker", "BTC-PERPETUAL"),
        ("coinbase_spot", "trades", "BTC-USD"),
        ("coinbase_spot", "book_ticker", "BTC-USD"),
        ("kraken_spot", "trades", "BTC/USD"),
        ("kraken_spot", "trades", "XBT/USD"),
        ("kraken_spot", "trades", "BTC-USD"),
        ("bitstamp_spot", "trades", "btcusd"),
        ("bitstamp_spot", "trades", "BTCUSD"),
        ("binance_um", "trades", "BTCUSDT"),
    ]
    for venue, dt, sym in cands:
        u = f"{BASE_URL}/v1/csv/{venue}/{dt}/2026/11/10/{quote(sym, safe='')}.csv.gz"
        r = requests.head(u, headers=hdr, timeout=12)
        sz = int(r.headers.get("Content-Length", 0)) / (1024 * 1024)
        print(f"{venue:16s} {dt:11s} {sym:15s} -> HTTP {r.status_code} ({sz:.2f} MB)")


def download_30d() -> None:
    d0 = date(2026, 10, 22)
    days = [d0 + timedelta(days=i) for i in range(30)]
    specs = [
        ("deribit_futures", "trades", "BTC-PERPETUAL", "BTC-PERPETUAL"),
        ("deribit_futures", "book_ticker", "BTC-PERPETUAL", "BTC-PERPETUAL"),
        ("coinbase_spot", "trades", "BTC-USD", "BTC-USD"),
        ("coinbase_spot", "book_ticker", "BTC-USD", "BTC-USD"),
        ("kraken_spot", "trades", "BTC-USD", "BTC-USD"),
    ]
    tasks = []
    for venue, dt, sym, fn_sym in specs:
        for d in days:
            y, m, dd = d.strftime("%Y"), d.strftime("%m"), d.strftime("%d")
            ds = d.strftime("%Y-%m-%d")
            url = f"{BASE_URL}/v1/csv/{venue}/{dt}/{y}/{m}/{dd}/{quote(sym, safe='')}.csv.gz"
            dest = DATA_DIR / venue / dt / fn_sym / f"{ds}_{fn_sym}.csv.gz"
            tasks.append((url, dest))
    print(f"Downloading {len(tasks)} EU/US lighthouse files (Deribit + Coinbase + Kraken) across 30 days...")
    run_downloads(tasks, workers=12)


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "download":
        download_30d()
    else:
        probe()
