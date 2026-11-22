"""
安全、支持断点续传与并发下载的 tickid.link 行情数据下载器。
严格遵循 CLIENT_THIRDPARTY_GUIDE.md 与 CLIENT_USAGE_GUIDE_v1_20261030.md 规范：
- 从本地 .env 或环境变量读取 BETA_API_KEY（不硬编码、不打印 key）
- 显式设置 User-Agent: beta-download-client/1 与 Accept-Encoding: identity
- 先下载到 .part + 保存 .etag，完整校验 Content-Length 后原子改名
- 支持 Range + If-Match 断点续传与 404/临时错误优雅重试
"""

from __future__ import annotations

import argparse
import os
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, timedelta
from pathlib import Path
from typing import Iterable
from urllib.parse import quote

import requests

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"
BASE_URL = "https://download.tickid.link"
USER_AGENT = "beta-download-client/1"


def load_api_key() -> str:
    key = os.environ.get("BETA_API_KEY", "").strip()
    if key:
        return key
    env_file = ROOT / ".env"
    if env_file.exists():
        for line in env_file.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            if k.strip() == "BETA_API_KEY":
                return v.strip().strip('"').strip("'")
    raise RuntimeError("未找到 BETA_API_KEY，请在 .env 或环境变量中配置。")


def date_range(start_str: str, end_str: str) -> list[date]:
    s = date.fromisoformat(start_str)
    e = date.fromisoformat(end_str)
    days = []
    cur = s
    while cur <= e:
        days.append(cur)
        cur += timedelta(days=1)
    return days


def download_one(url: str, dest: Path, api_key: str, retries: int = 3) -> tuple[str, str, int]:
    """返回 (status, rel_path, size_bytes)"""
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists() and dest.stat().st_size > 0:
        return ("SKIP", str(dest.relative_to(ROOT)), dest.stat().st_size)

    part = Path(str(dest) + ".part")
    etag_file = Path(str(dest) + ".etag")
    base_headers = {
        "api_key": api_key,
        "User-Agent": USER_AGENT,
        "Accept-Encoding": "identity",
    }

    last_err = ""
    for attempt in range(1, retries + 1):
        try:
            headers = dict(base_headers)
            mode = "wb"
            offset = 0
            if part.exists() and etag_file.exists() and part.stat().st_size > 0:
                offset = part.stat().st_size
                etag = etag_file.read_text(encoding="utf-8").strip()
                if etag:
                    headers["Range"] = f"bytes={offset}-"
                    headers["If-Match"] = etag
                    mode = "ab"

            with requests.get(
                url, headers=headers, stream=True, allow_redirects=False, timeout=(15, 180)
            ) as resp:
                if resp.status_code == 404:
                    return ("404", str(dest.relative_to(ROOT)), 0)
                if resp.status_code == 412:
                    # 文件版本变化，重新下载
                    part.unlink(missing_ok=True)
                    etag_file.unlink(missing_ok=True)
                    continue
                if resp.status_code == 416:
                    # 检查 HEAD 确认是否已完整
                    h = requests.head(url, headers=base_headers, timeout=15)
                    if h.status_code == 200 and int(h.headers.get("Content-Length", -1)) == offset:
                        part.replace(dest)
                        etag_file.unlink(missing_ok=True)
                        return ("OK", str(dest.relative_to(ROOT)), dest.stat().st_size)
                    part.unlink(missing_ok=True)
                    etag_file.unlink(missing_ok=True)
                    continue

                if resp.status_code == 200:
                    mode = "wb"
                    offset = 0
                    if "ETag" in resp.headers:
                        etag_file.write_text(resp.headers["ETag"], encoding="utf-8")
                elif resp.status_code == 206:
                    cr = resp.headers.get("Content-Range", "")
                    if not cr.startswith(f"bytes {offset}-"):
                        part.unlink(missing_ok=True)
                        etag_file.unlink(missing_ok=True)
                        continue
                else:
                    resp.raise_for_status()

                received = 0
                with part.open(mode) as f:
                    for chunk in resp.iter_content(chunk_size=1024 * 1024):
                        if chunk:
                            f.write(chunk)
                            received += len(chunk)

                expected = resp.headers.get("Content-Length")
                if expected is not None and received != int(expected):
                    raise IOError(f"Incomplete chunk: got {received}, expected {expected}")

            part.replace(dest)
            etag_file.unlink(missing_ok=True)
            return ("OK", str(dest.relative_to(ROOT)), dest.stat().st_size)

        except Exception as e:
            last_err = str(e)
            if attempt < retries:
                time.sleep(1.5 * attempt)

    return (f"ERR({last_err[:60]})", str(dest.relative_to(ROOT)), 0)


def build_tasks(
    days: list[date],
    poly_series: list[str],
    poly_types: list[str],
    predict_lifecycle: bool,
    chainlink_symbols: list[str],
    binance_spot_book: list[str],
    binance_spot_trades: list[str] | None = None,
) -> list[tuple[str, Path]]:
    tasks: list[tuple[str, Path]] = []
    for d in days:
        y, m, dd = f"{d.year:04d}", f"{d.month:02d}", f"{d.day:02d}"
        ds = f"{y}-{m}-{dd}"
        for series in poly_series:
            for dt in poly_types:
                url = f"{BASE_URL}/v1/3rdparty/polymarket/{dt}/{y}/{m}/{dd}/{quote(series, safe='')}.zip"
                dest = DATA_DIR / "polymarket" / dt / series / f"{ds}_{series}.zip"
                tasks.append((url, dest))
        if predict_lifecycle:
            url = f"{BASE_URL}/v1/3rdparty/predict_fun/lifecycle/{y}/{m}/{dd}/markets_lifecycle.parquet"
            dest = DATA_DIR / "predict_fun" / "lifecycle" / f"{ds}_markets_lifecycle.parquet"
            tasks.append((url, dest))
        for sym in chainlink_symbols:
            url = f"{BASE_URL}/v1/3rdparty/chainlink/streams/{y}/{m}/{dd}/{quote(sym, safe='')}.parquet"
            dest = DATA_DIR / "chainlink" / "streams" / sym / f"{ds}_{sym}.parquet"
            tasks.append((url, dest))
        for sym in binance_spot_book:
            url = f"{BASE_URL}/v1/csv/binance_spot/book_ticker/{y}/{m}/{dd}/{quote(sym, safe='')}.csv.gz"
            dest = DATA_DIR / "binance_spot" / "book_ticker" / sym / f"{ds}_{sym}.csv.gz"
            tasks.append((url, dest))
        for sym in (binance_spot_trades or []):
            url = f"{BASE_URL}/v1/csv/binance_spot/trades/{y}/{m}/{dd}/{quote(sym, safe='')}.csv.gz"
            dest = DATA_DIR / "binance_spot" / "trades" / sym / f"{ds}_{sym}.csv.gz"
            tasks.append((url, dest))
    return tasks


def run_downloads(tasks: Iterable[tuple[str, Path]], workers: int = 6) -> None:
    api_key = load_api_key()
    task_list = list(tasks)
    t0 = time.time()
    ok = skip = nf = err = 0
    total_bytes = 0
    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = {ex.submit(download_one, u, p, api_key): (u, p) for u, p in task_list}
        for i, fut in enumerate(as_completed(futs), 1):
            st, rel, sz = fut.result()
            total_bytes += sz
            if st == "OK":
                ok += 1
            elif st == "SKIP":
                skip += 1
            elif st == "404":
                nf += 1
            else:
                err += 1
            if st not in ("SKIP",) or i % 20 == 0 or i == len(task_list):
                print(f"[{i}/{len(task_list)}] {st:6s} {sz/1048576:7.2f} MB  {rel}", flush=True)
    dt = max(time.time() - t0, 1e-6)
    print(
        f"Done in {dt:.1f}s | OK={ok}, SKIP={skip}, 404={nf}, ERR={err} | "
        f"Total={total_bytes/1048576:.1f} MB ({total_bytes/1048576/dt:.1f} MB/s)",
        flush=True,
    )


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", default="2026-10-22")
    ap.add_argument("--end", default="2026-11-20")
    ap.add_argument("--poly-series", nargs="*", default=[])
    ap.add_argument("--poly-types", nargs="*", default=["l2", "trades"])
    ap.add_argument("--predict-lifecycle", action="store_true")
    ap.add_argument("--chainlink", nargs="*", default=[])
    ap.add_argument("--binance-spot", nargs="*", default=[])
    ap.add_argument("--binance-spot-trades", nargs="*", default=[])
    ap.add_argument("--workers", type=int, default=6)
    args = ap.parse_args()

    days = date_range(args.start, args.end)
    tasks = build_tasks(
        days=days,
        poly_series=args.poly_series,
        poly_types=args.poly_types,
        predict_lifecycle=args.predict_lifecycle,
        chainlink_symbols=args.chainlink,
        binance_spot_book=args.binance_spot,
        binance_spot_trades=args.binance_spot_trades,
    )
    print(f"Prepared {len(tasks)} download tasks ({args.start} .. {args.end})", flush=True)
    run_downloads(tasks, workers=args.workers)


if __name__ == "__main__":
    main()
