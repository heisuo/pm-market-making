"""
30 天 100% 全量无抽样（Zero-Sampling）12 核高并发回测脚本（带分日断点缓存 & 内存峰值限流）：

遍历本地 data/ 下 2026-10-22 .. 2026-11-20 全部 30 天、连续 720 小时的每一场市场：
  - Polymarket btc-15m：全量 ~2,869 场（一场不漏，13 组配置！）
  - Polymarket sol-15m：全量 ~2,868 场（一场不漏，5 组旧/新费率对照！）

输出：
  outputs/v3_full30d_btc15m.parquet
  outputs/v3_full30d_sol15m.parquet
"""

from __future__ import annotations

import gc
import multiprocessing as mp
import os

os.environ["POLARS_MAX_THREADS"] = "1"
os.environ["RAYON_NUM_THREADS"] = "1"
os.environ["NUMBA_NUM_THREADS"] = "1"

import re
import sys
import time
import warnings
import zipfile
from concurrent.futures import ProcessPoolExecutor, as_completed
from pathlib import Path

import numpy as np
import polars as pl

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"
OUT_DIR = ROOT / "outputs"
CACHE_DIR = OUT_DIR / "_cache_full30d"
OUT_DIR.mkdir(parents=True, exist_ok=True)
CACHE_DIR.mkdir(parents=True, exist_ok=True)
SLUG_TS_RE = re.compile(r"-(\d+)\.parquet$")
IS_CUTOFF = "2026-11-05"

_IO_SEM = None
_WORKER_READY = False


def _init_worker(io_sem) -> None:
    global _IO_SEM
    _IO_SEM = io_sem
    warnings.filterwarnings("ignore", category=RuntimeWarning)
    sys.path.insert(0, str(ROOT / "scripts"))


def _process_one_day(args: tuple[str, str, str, float]) -> tuple[str, str, str, int]:
    """单进程处理某系列完整 1 天（全部 ~96 场 15m 市场，零抽样），并落盘日级缓存。"""
    global _WORKER_READY
    series, day, bn_sym, base_sig = args
    cache_path = CACHE_DIR / f"{series}_{day}.parquet"
    if cache_path.exists():
        df_c = pl.read_parquet(cache_path)
        n_m = df_c["market_id"].n_unique() if len(df_c) > 0 else 0
        return (series, day, str(cache_path), n_m)

    # 限制同时做 LLVM JIT / 解压大 CSV.gz 的进程数，避免 Windows 虚拟内存提交峰值超限
    if _IO_SEM is not None:
        with _IO_SEM:
            from binance_leadlag_mm import load_binance_trades_50ms
            from hftbacktest import polymarket_to_hbt
            from leadlag_mm_v3 import MMV3Config, run_v3_market

            l2_zp = DATA_DIR / "polymarket" / "l2" / series / f"{day}_{series}.zip"
            tr_zp = DATA_DIR / "polymarket" / "trades" / series / f"{day}_{series}.zip"
            bn_path = DATA_DIR / "binance_spot" / "trades" / bn_sym / f"{day}_{bn_sym}.csv.gz"
            if not (l2_zp.exists() and bn_path.exists()):
                return (series, day, "", 0)
            bn_ts, bn_px, bn_imb = load_binance_trades_50ms(bn_path, step_ms=50)
            gc.collect()
    else:
        from binance_leadlag_mm import load_binance_trades_50ms
        from hftbacktest import polymarket_to_hbt
        from leadlag_mm_v3 import MMV3Config, run_v3_market

        l2_zp = DATA_DIR / "polymarket" / "l2" / series / f"{day}_{series}.zip"
        tr_zp = DATA_DIR / "polymarket" / "trades" / series / f"{day}_{series}.zip"
        bn_path = DATA_DIR / "binance_spot" / "trades" / bn_sym / f"{day}_{bn_sym}.csv.gz"
        if not (l2_zp.exists() and bn_path.exists()):
            return (series, day, "", 0)
        bn_ts, bn_px, bn_imb = load_binance_trades_50ms(bn_path, step_ms=50)

    p1 = MMV3Config(
        name="P1_PureMaker_TTL",
        mode=1,
        shield_bn_250=0.0018,
        shield_bn_500=0.0032,
        shield_poly_500=0.0075,
        cooldown_ms=700,
        maker_entry_sig=0.0065,
        maker_entry_ttl_ms=450,
        tp_base=0.016,
        skew_linear=0.030,
        skew_quad=0.025,
        base_qty=20.0,
        boost_qty=35.0,
        max_pos=80.0,
        gamma_cutoff_sec=75.0,
        hard_unwind_sec=0.0,
    )
    p2 = MMV3Config(
        name="P2_TakerToMaker_Pro",
        mode=2,
        shield_bn_250=0.0018,
        shield_bn_500=0.0032,
        shield_poly_500=0.0075,
        cooldown_ms=650,
        snipe_sig_th=0.0095,
        snipe_edge_min=0.0060,
        snipe_cooldown_ms=1200,
        tp_base=0.018,
        skew_linear=0.030,
        skew_quad=0.025,
        base_qty=20.0,
        boost_qty=35.0,
        max_pos=80.0,
        gamma_cutoff_sec=75.0,
        hard_unwind_sec=20.0,
    )
    p3 = MMV3Config(
        name="P3_Hybrid_MM_Pro",
        mode=3,
        shield_bn_250=0.0018,
        shield_bn_500=0.0032,
        shield_poly_500=0.0075,
        cooldown_ms=700,
        maker_entry_sig=0.0075,
        maker_entry_ttl_ms=450,
        snipe_sig_th=0.0105,
        snipe_edge_min=0.0065,
        snipe_cooldown_ms=1200,
        tp_base=0.018,
        skew_linear=0.030,
        skew_quad=0.025,
        base_qty=20.0,
        boost_qty=35.0,
        max_pos=80.0,
        gamma_cutoff_sec=75.0,
        hard_unwind_sec=20.0,
    )

    split = "IS" if day <= IS_CUTOFF else "OOS"
    rows: list[dict] = []
    mkts_ok = 0

    if series == "btc-15m":
        specs = [
            (p1, 50, 0.0, 0.05, "0pct_reb", "power2"),
            (p1, 50, 0.0, 0.05, "0pct_reb", "risk_adverse"),
            (p1, 100, 0.0, 0.05, "0pct_reb", "power2"),
            (p2, 20, 0.0, 0.05, "0pct_reb", "power2"),
            (p2, 50, 0.0, 0.05, "0pct_reb", "power2"),
            (p2, 50, 0.0, 0.05, "0pct_reb", "risk_adverse"),
            (p2, 50, -0.0125, 0.05, "25pct_reb", "power2"),
            (p2, 100, 0.0, 0.05, "0pct_reb", "power2"),
            (p2, 100, 0.0, 0.05, "0pct_reb", "risk_adverse"),
            (p2, 150, 0.0, 0.05, "0pct_reb", "power2"),
            (p3, 50, 0.0, 0.05, "0pct_reb", "power2"),
            (p3, 50, 0.0, 0.05, "0pct_reb", "risk_adverse"),
            (p3, 100, 0.0, 0.05, "0pct_reb", "power2"),
        ]
    else:
        p2_sol = MMV3Config(
            name="P2_SOL_1.2c",
            mode=2,
            shield_bn_250=0.0020,
            shield_bn_500=0.0035,
            shield_poly_500=0.0080,
            cooldown_ms=650,
            snipe_sig_th=0.0120,
            snipe_edge_min=0.0070,
            snipe_cooldown_ms=1200,
            tp_base=0.020,
            skew_linear=0.030,
            skew_quad=0.025,
            base_qty=20.0,
            boost_qty=35.0,
            max_pos=80.0,
            gamma_cutoff_sec=75.0,
            hard_unwind_sec=20.0,
        )
        specs = [
            (p2, 50, 0.0, 0.05, "old_fee_0.05", "power2"),
            (p2, 50, 0.0, 0.01, "new_fee_0.01", "power2"),
            (p2, 50, 0.0, 0.01, "new_fee_0.01", "risk_adverse"),
            (p2_sol, 50, 0.0, 0.01, "new_fee_0.01", "risk_adverse"),
            (p2_sol, 100, 0.0, 0.01, "new_fee_0.01", "risk_adverse"),
        ]

    with zipfile.ZipFile(l2_zp) as zf_l2:
        zf_tr = zipfile.ZipFile(tr_zp) if tr_zp.exists() else None
        tr_names = set(zf_tr.namelist()) if zf_tr else set()
        members = sorted([n for n in zf_l2.namelist() if n.endswith(".parquet")])

        for name in members:
            m = SLUG_TS_RE.search(name)
            if not m:
                continue
            ws = int(m.group(1))
            we = ws + 900
            hour_utc = (ws % 86400) // 3600
            try:
                l2_df = pl.read_parquet(zf_l2.open(name))
                rr = l2_df.filter(pl.col("event_type") == "market_resolved")
                if len(rr) == 0:
                    continue
                wo = str(rr["winning_outcome"][0]).lower()
                settle = 1.0 if wo in ("yes", "up") else (0.0 if wo in ("no", "down") else 0.5)
                tr_df = pl.read_parquet(zf_tr.open(name)) if (zf_tr and name in tr_names) else None
                ev = polymarket_to_hbt(l2_df, tr_df, settle_price=settle)
                if len(ev) < 20:
                    continue
            except Exception:
                continue

            mkts_ok += 1
            for cfg, lat, mfee, tfee, reg, qm in specs:
                if (not _WORKER_READY) and (_IO_SEM is not None):
                    # 首次调用触发 Numba LLVM 编译时也错峰执行，杜绝 OOM
                    with _IO_SEM:
                        r = run_v3_market(
                            events=ev,
                            venue="polymarket",
                            cfg=cfg,
                            settle_price=settle,
                            window_start_ns=ws * 1_000_000_000,
                            window_end_ns=we * 1_000_000_000,
                            latency_ms=lat,
                            maker_fee_rate=mfee,
                            taker_fee_rate=tfee,
                            bn_ts_ns=bn_ts,
                            bn_px=bn_px,
                            bn_imb=bn_imb,
                            base_sigma_s=base_sig,
                            queue_model=qm,
                        )
                    _WORKER_READY = True
                else:
                    r = run_v3_market(
                        events=ev,
                        venue="polymarket",
                        cfg=cfg,
                        settle_price=settle,
                        window_start_ns=ws * 1_000_000_000,
                        window_end_ns=we * 1_000_000_000,
                        latency_ms=lat,
                        maker_fee_rate=mfee,
                        taker_fee_rate=tfee,
                        bn_ts_ns=bn_ts,
                        bn_px=bn_px,
                        bn_imb=bn_imb,
                        base_sigma_s=base_sig,
                        queue_model=qm,
                    )
                r.update(
                    series=series,
                    date=day,
                    split=split,
                    market_id=name[:-8],
                    start_epoch=ws,
                    hour_utc=hour_utc,
                    regime=reg,
                )
                rows.append(r)

        if zf_tr:
            zf_tr.close()

    if rows:
        pl.DataFrame(rows).write_parquet(cache_path)
    del bn_ts, bn_px, bn_imb, rows
    gc.collect()
    return (series, day, str(cache_path), mkts_ok)


def main() -> None:
    t0 = time.time()
    workers = 12
    print(f"Starting 100% FULL UNSAMPLED 30-day backtest with {workers} parallel workers (IO/JIT Semaphore=4)...", flush=True)

    tasks: list[tuple[str, str, str, float]] = []
    for series, bn_sym, base_sig in [
        ("btc-15m", "BTCUSDT", 0.00028),
        ("sol-15m", "SOLUSDT", 0.00050),
    ]:
        l2_dir = DATA_DIR / "polymarket" / "l2" / series
        days = sorted([p.name[:10] for p in l2_dir.glob("*.zip")])
        for d in days:
            tasks.append((series, d, bn_sym, base_sig))

    per_series_files: dict[str, list[str]] = {"btc-15m": [], "sol-15m": []}
    per_series_mkts: dict[str, int] = {"btc-15m": 0, "sol-15m": 0}
    done_cnt = 0

    with mp.Manager() as mgr:
        io_sem = mgr.Semaphore(4)
        with ProcessPoolExecutor(max_workers=workers, initializer=_init_worker, initargs=(io_sem,)) as ex:
            futs = [ex.submit(_process_one_day, t) for t in tasks]
            for fut in as_completed(futs):
                ser, day, cpath, mk = fut.result()
                done_cnt += 1
                if cpath:
                    per_series_files[ser].append(cpath)
                per_series_mkts[ser] += mk
                if done_cnt % 5 == 0 or done_cnt == len(tasks):
                    print(
                        f"  Progress {done_cnt}/{len(tasks)} days | "
                        f"btc-15m={per_series_mkts['btc-15m']} mkts | "
                        f"sol-15m={per_series_mkts['sol-15m']} mkts | "
                        f"elapsed={time.time() - t0:.1f}s",
                        flush=True,
                    )

    for ser, out_name in [("btc-15m", "v3_full30d_btc15m.parquet"), ("sol-15m", "v3_full30d_sol15m.parquet")]:
        files = sorted(per_series_files[ser])
        df = pl.concat([pl.read_parquet(f) for f in files]).sort(["start_epoch", "strategy", "regime", "queue_model", "latency_ms"])
        out_path = OUT_DIR / out_name
        df.write_parquet(out_path)
        print(f"Saved {len(df):,} rows ({per_series_mkts[ser]} markets) to {out_path}", flush=True)

    print(f"\nALL 100% FULL UNSAMPLED BACKTESTS DONE in {time.time() - t0:.1f}s!", flush=True)


if __name__ == "__main__":
    main()
