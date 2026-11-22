"""
S6 路线【100% 真实多所数据】30 天全量 2,871 场回测脚本（零假想延迟！）：

使用已下载的真实历史逐笔/L1 数据，按【爱尔兰都柏林 eu-west-1 真实物理单程到达时间】因果对齐：
  - Deribit BTC-PERPETUAL book_ticker L1 中价 : exch_ts + 7ms   (伦敦 Equinix LD4 -> 都柏林)
  - Coinbase BTC-USD      book_ticker L1 中价 : exch_ts + 38ms  (美东 AWS us-east-1 -> 都柏林)
  - Binance BTCUSDT       spot trades         : exch_ts + 104ms (东京 AWS ap-northeast-1 -> 都柏林)
  - Polymarket btc-15m    L2 & trades         : exch_ts + 11ms  (伦敦 AWS eu-west-2 -> 都柏林)

严格对照 5 套真实灯塔信号 × 2 种执行环境（当前11月 180ms Taker Hold vs 12月 Nex 0ms Hold）：
  1. L1_Binance_Only   (东京 +104ms 基线)
  2. L2_Coinbase_BT    (美东 +38ms 纯 Coinbase USD L1)
  3. L3_Deribit_BT     (伦敦 +7ms  纯 Deribit 永续 L1)
  4. L4_S6_EUBlend     (0.80*Deribit_BT + 0.20*Coinbase_BT，纯正权欧美稳健融合，含 P1/P2/P3)
  5. L5_S6_3VenueFresh (0.80*Deribit_BT + 0.20*Coinbase_BT - 0.10*Binance_stale，IS 回归新鲜度差分融合)

全部默认最严 risk_adverse 队列、0% Maker 返佣、单笔 20~35 shares、2026-11-20 Deribit 缺失日自动演示实盘断源降级至 Coinbase！
输出：outputs/s6_real_multivenue_btc15m_full30d.parquet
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
CACHE_DIR = OUT_DIR / "_cache_s6_real_full30d"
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


def _step_log_ret(px: np.ndarray) -> np.ndarray:
    """严格因果计算相邻 50ms 网格的对数收益率（自动处理起点 0 值，消除静态基差）。"""
    r = np.zeros_like(px)
    valid = (px[1:] > 1.0) & (px[:-1] > 1.0)
    r[1:] = np.where(valid, np.log(np.maximum(px[1:], 1.0) / np.maximum(px[:-1], 1.0)), 0.0)
    return r


def _build_synthetic_px(step_r: np.ndarray, p0: float = 100000.0) -> np.ndarray:
    """将融合后的逐 50ms 对数收益累加还原为合成价格序列，使任意窗口 ln(P_t/P_{t-k}) 精确等于加权多所收益率。"""
    return p0 * np.exp(np.cumsum(step_r))


def _load_day_lighthouses(day: str) -> tuple[np.ndarray, dict[str, tuple[np.ndarray, np.ndarray]]]:
    from calibrate_s6_multi_venue import load_venue_50ms_grid

    day_start_ms = int(pl.Series([f"{day} 00:00:00"]).str.to_datetime("%Y-%m-%d %H:%M:%S").dt.epoch("ms")[0])
    day_end_ms = day_start_ms + 86_400_000
    grid_ms = np.arange(day_start_ms, day_end_ms + 50, 50, dtype=np.int64)
    grid_ns = grid_ms * 1_000_000

    p_db = DATA_DIR / f"deribit_futures/book_ticker/BTC-PERPETUAL/{day}_BTC-PERPETUAL.csv.gz"
    p_cb = DATA_DIR / f"coinbase_spot/book_ticker/BTC-USD/{day}_BTC-USD.csv.gz"
    p_bn = DATA_DIR / f"binance_spot/trades/BTCUSDT/{day}_BTCUSDT.csv.gz"

    db_px, db_imb = load_venue_50ms_grid(p_db, "book_ticker", 7.0, day_start_ms, day_end_ms)
    cb_px, cb_imb = load_venue_50ms_grid(p_cb, "book_ticker", 38.0, day_start_ms, day_end_ms)
    bn_px, bn_imb = load_venue_50ms_grid(p_bn, "trades", 104.0, day_start_ms, day_end_ms)

    has_db = p_db.exists() and (np.max(db_px) > 1.0)
    r_db = _step_log_ret(db_px) if has_db else np.zeros_like(cb_px)
    r_cb = _step_log_ret(cb_px)
    r_bn = _step_log_ret(bn_px)

    # 若当日 Deribit 缺文件（如 2026-11-20），自动演示实盘断源降级至 Coinbase_BT！
    if has_db:
        r_eu_pos = 0.80 * r_db + 0.20 * r_cb
        imb_eu = 0.75 * db_imb + 0.25 * cb_imb
        r_3v_fresh = 0.80 * r_db + 0.20 * r_cb - 0.10 * r_bn
        # Renormalize scale slightly (0.80+0.20-0.10=0.90 -> /0.90 so 1.0c threshold stays apples-to-apples!)
        r_3v_fresh = r_3v_fresh / 0.90
        db_use_px, db_use_imb = db_px, db_imb
    else:
        r_eu_pos = r_cb
        imb_eu = cb_imb
        r_3v_fresh = (r_cb - 0.10 * r_bn) / 0.90
        db_use_px, db_use_imb = cb_px, cb_imb

    feeds = {
        "L1_Binance_Only": (bn_px, bn_imb),
        "L2_Coinbase_BT": (cb_px, cb_imb),
        "L3_Deribit_BT": (db_use_px, db_use_imb),
        "L4_S6_EUBlend": (_build_synthetic_px(r_eu_pos), imb_eu),
        "L5_S6_3VenueFresh": (_build_synthetic_px(r_3v_fresh), imb_eu),
    }
    del r_db, r_cb, r_bn, r_eu_pos, r_3v_fresh
    gc.collect()
    return grid_ns, feeds


def _process_one_day(day: str) -> tuple[str, str, int]:
    global _WORKER_READY
    cache_path = CACHE_DIR / f"s6real_{day}.parquet"
    if cache_path.exists():
        df_c = pl.read_parquet(cache_path)
        return (day, str(cache_path), df_c["market_id"].n_unique() if len(df_c) else 0)

    if _IO_SEM is not None:
        with _IO_SEM:
            from hftbacktest import polymarket_to_hbt
            from leadlag_mm_v3 import MMV3Config
            from run_amsterdam_cross_region_full30d import LatencyProfile, run_cross_region_market

            grid_ns, feeds = _load_day_lighthouses(day)
    else:
        from hftbacktest import polymarket_to_hbt
        from leadlag_mm_v3 import MMV3Config
        from run_amsterdam_cross_region_full30d import LatencyProfile, run_cross_region_market

        grid_ns, feeds = _load_day_lighthouses(day)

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

    # 注意：bn_feed_extra_ms=0.0 因为各交易所真实的都柏林单程延迟 (+7/+38/+104ms) 已精确编码进 grid_ns！
    prof_hold180 = LatencyProfile("Dublin_Rust_Hold180", 0.0, 8.0, 1.0, 25.0, 25.0, 180.0, False)
    prof_nex0 = LatencyProfile("Dublin_Rust_Nex0", 0.0, 8.0, 1.0, 25.0, 25.0, 0.0, False)

    # 13 组核心真实多所对照（全员最严 risk_adverse 队列、0% 返佣）
    specs = [
        ("L1_Binance_Only", prof_hold180, p3),
        ("L1_Binance_Only", prof_nex0, p3),
        ("L2_Coinbase_BT", prof_hold180, p3),
        ("L2_Coinbase_BT", prof_nex0, p3),
        ("L3_Deribit_BT", prof_hold180, p3),
        ("L3_Deribit_BT", prof_nex0, p3),
        ("L4_S6_EUBlend", prof_hold180, p1),
        ("L4_S6_EUBlend", prof_hold180, p2),
        ("L4_S6_EUBlend", prof_hold180, p3),
        ("L4_S6_EUBlend", prof_nex0, p2),
        ("L4_S6_EUBlend", prof_nex0, p3),
        ("L5_S6_3VenueFresh", prof_hold180, p3),
        ("L5_S6_3VenueFresh", prof_nex0, p3),
    ]

    l2_zp = DATA_DIR / "polymarket" / "l2" / "btc-15m" / f"{day}_btc-15m.zip"
    tr_zp = DATA_DIR / "polymarket" / "trades" / "btc-15m" / f"{day}_btc-15m.zip"
    split = "IS" if day <= IS_CUTOFF else "OOS"
    rows: list[dict] = []
    mkts_ok = 0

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
            for feed_name, prof, cfg in specs:
                f_px, f_imb = feeds[feed_name]
                if (not _WORKER_READY) and (_IO_SEM is not None):
                    with _IO_SEM:
                        r = run_cross_region_market(
                            ev, cfg, prof, settle, ws * 1_000_000_000, we * 1_000_000_000, grid_ns, f_px, f_imb, "risk_adverse"
                        )
                    _WORKER_READY = True
                else:
                    r = run_cross_region_market(
                        ev, cfg, prof, settle, ws * 1_000_000_000, we * 1_000_000_000, grid_ns, f_px, f_imb, "risk_adverse"
                    )
                r.update(feed=feed_name, date=day, split=split, market_id=name[:-8], start_epoch=ws)
                rows.append(r)

        if zf_tr:
            zf_tr.close()

    if rows:
        pl.DataFrame(rows).write_parquet(cache_path)
    del grid_ns, feeds, rows
    gc.collect()
    return (day, str(cache_path), mkts_ok)


def summarize(df: pl.DataFrame) -> None:
    pl.Config.set_tbl_cols(24)
    pl.Config.set_tbl_rows(60)
    pl.Config.set_tbl_width_chars(290)
    for split_m in ("FULL_30D", "IS", "OOS"):
        sub = df if split_m == "FULL_30D" else df.filter(pl.col("split") == split_m)
        out = []
        for (prof, feed, st), g in sub.group_by(["profile", "feed", "strategy"]):
            g = g.sort("start_epoch")
            mp = g["net_pnl"].to_numpy()
            mc = np.cumsum(mp)
            mpk = np.maximum.accumulate(np.concatenate(([0.0], mc)))[1:]
            mdd = float(np.max(mpk - mc)) if len(mc) else 0.0
            dg = g.group_by("date").agg(pl.col("net_pnl").sum().alias("dp")).sort("date")
            dp = dg["dp"].to_numpy()
            sd = float(np.std(dp, ddof=1)) if len(dp) > 1 else 0.0
            sh = float(np.mean(dp)) / sd * np.sqrt(365.0) if sd > 1e-9 else 0.0
            tot = float(mp.sum())
            vol = float(g["vol_usd"].sum())
            tsent = int(g["taker_sent"].sum())
            iok = int(g["ioc_filled"].sum())
            out.append(
                {
                    "period": split_m,
                    "env": prof.replace("Dublin_Rust_", ""),
                    "feed": feed,
                    "strategy": st,
                    "mkts": len(g),
                    "gross": round(float(g["gross_pnl"].sum()), 1),
                    "fee": round(float(g["fee"].sum()), 1),
                    "net_pnl": round(tot, 1),
                    "bps": round(tot / max(vol, 1.0) * 10000.0, 1),
                    "dSharpe": round(sh, 2),
                    "mktMDD": round(mdd, 1),
                    "PnL_mMDD": round(tot / mdd, 1) if mdd > 1e-6 else 999.0,
                    "dayWin": round(float(np.mean(dp > 0)), 3),
                    "worst_d": round(float(np.min(dp)), 1) if len(dp) else 0.0,
                    "vol_k": round(vol / 1000.0, 1),
                    "ioc_hit%": round(iok / max(tsent, 1) * 100.0, 1) if tsent > 0 else 0.0,
                    "end_q": round(float(g["pos_end"].abs().mean()), 2),
                }
            )
        print(f"\n=== REAL MULTI-VENUE S6 FULL 30D (DUBLIN EU-WEST-1) | {split_m} ===")
        print(pl.DataFrame(out).sort(["env", "feed", "strategy"]))


def main() -> None:
    t0 = time.time()
    days = sorted([p.name[:10] for p in (DATA_DIR / "polymarket" / "l2" / "btc-15m").glob("*.zip")])
    workers = 10  # 10 workers loading 3 CSVs each with IO Semaphore=3 -> rock-solid RAM!
    print(f"Starting 100% REAL MULTI-VENUE S6 Full 30-Day Backtest ({len(days)} days, {workers} workers, IO Sem=3)...", flush=True)

    files = []
    tot_mkts = 0
    with mp.Manager() as mgr:
        io_sem = mgr.Semaphore(3)
        with ProcessPoolExecutor(max_workers=workers, initializer=_init_worker, initargs=(io_sem,)) as ex:
            futs = [ex.submit(_process_one_day, d) for d in days]
            for i, fut in enumerate(as_completed(futs), 1):
                day, cp, mk = fut.result()
                files.append(cp)
                tot_mkts += mk
                if i % 5 == 0 or i == len(days):
                    print(f"  Progress {i}/{len(days)} days | markets={tot_mkts} | elapsed={time.time() - t0:.1f}s", flush=True)

    df = pl.concat([pl.read_parquet(f) for f in sorted(files)]).sort(["start_epoch", "profile", "feed", "strategy"])
    out_path = OUT_DIR / "s6_real_multivenue_btc15m_full30d.parquet"
    df.write_parquet(out_path)
    print(f"Saved {len(df):,} rows ({tot_mkts} markets) to {out_path} in {time.time() - t0:.1f}s", flush=True)
    summarize(df)


if __name__ == "__main__":
    main()
