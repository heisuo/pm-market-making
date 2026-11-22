"""精确探测当前 API Key 在 download.tickid.link 上各核心数据源的最早与最晚可用日期（是否覆盖半年/3个月）。"""

from __future__ import annotations

import sys
from pathlib import Path
from urllib.parse import quote

import requests

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
from download_data import BASE_URL, load_api_key  # noqa: E402


def head_ok(hdr: dict, url: str) -> tuple[int, float]:
    r = requests.head(url, headers=hdr, timeout=10)
    sz = int(r.headers.get("Content-Length", 0)) / (1024 * 1024)
    return r.status_code, sz


def main() -> None:
    hdr = {"api_key": load_api_key(), "User-Agent": "beta-download-client/1"}
    test_dates = [
        "2026-05-22",
        "2026-06-15",
        "2026-07-15",
        "2026-08-01",
        "2026-08-18",
        "2026-08-25",
        "2026-09-01",
        "2026-09-15",
        "2026-10-01",
        "2026-10-13",
        "2026-10-15",
        "2026-10-21",
        "2026-11-21",
    ]

    targets = [
        ("poly_l2_btc15m", lambda y, m, d: f"{BASE_URL}/v1/3rdparty/polymarket/l2/{y}/{m}/{d}/btc-15m.zip"),
        ("poly_tr_btc15m", lambda y, m, d: f"{BASE_URL}/v1/3rdparty/polymarket/trades/{y}/{m}/{d}/btc-15m.zip"),
        ("poly_l2_sol15m", lambda y, m, d: f"{BASE_URL}/v1/3rdparty/polymarket/l2/{y}/{m}/{d}/sol-15m.zip"),
        ("bn_spot_btcusdt", lambda y, m, d: f"{BASE_URL}/v1/csv/binance_spot/trades/{y}/{m}/{d}/BTCUSDT.csv.gz"),
        ("bn_spot_bt_btcusdt", lambda y, m, d: f"{BASE_URL}/v1/csv/binance_spot/book_ticker/{y}/{m}/{d}/BTCUSDT.csv.gz"),
        ("deribit_bt_perp", lambda y, m, d: f"{BASE_URL}/v1/csv/deribit_futures/book_ticker/{y}/{m}/{d}/BTC-PERPETUAL.csv.gz"),
        ("coinbase_bt_btc", lambda y, m, d: f"{BASE_URL}/v1/csv/coinbase_spot/book_ticker/{y}/{m}/{d}/BTC-USD.csv.gz"),
    ]

    from concurrent.futures import ThreadPoolExecutor

    print(f"{'Dataset':20s} | " + " | ".join(d[5:] for d in test_dates))
    print("-" * (22 + 8 * len(test_dates)))
    jobs = [(name, ds, fn(*ds.split("-"))) for name, fn in targets for ds in test_dates]
    res: dict[tuple[str, str], int] = {}
    with ThreadPoolExecutor(max_workers=15) as ex:
        futs = [(n, ds, ex.submit(head_ok, hdr, u)) for n, ds, u in jobs]
        for n, ds, f in futs:
            code, _ = f.result()
            res[(n, ds)] = code
    for name, _ in targets:
        row = [f"{'OK' if res[(name, ds)] == 200 else str(res[(name, ds)]):>5s}" for ds in test_dates]
        print(f"{name:20s} | " + " | ".join(row))

    print("\n--- 6-Month Polymarket Sizes + Binance Vision Public Archive Check ---")
    for ds in ["2026-05-22", "2026-06-15", "2026-07-15", "2026-08-10", "2026-08-18", "2026-09-15", "2026-10-15"]:
        y, m, d = ds.split("-")
        c1, s1 = head_ok(hdr, f"{BASE_URL}/v1/3rdparty/polymarket/l2/{y}/{m}/{d}/btc-15m.zip")
        c2, s2 = head_ok(hdr, f"{BASE_URL}/v1/3rdparty/polymarket/trades/{y}/{m}/{d}/btc-15m.zip")
        r3 = requests.head(f"https://data.binance.vision/data/spot/daily/aggTrades/BTCUSDT/BTCUSDT-aggTrades-{ds}.zip", timeout=10)
        s3 = int(r3.headers.get("Content-Length", 0)) / (1024 * 1024)
        print(f"{ds} | poly_l2={c1}({s1:5.1f}MB) | poly_tr={c2}({s2:4.1f}MB) | bn_vision={r3.status_code}({s3:5.1f}MB)")


if __name__ == "__main__":
    main()
