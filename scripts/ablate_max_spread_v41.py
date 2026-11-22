"""
V4.1 IOC 吃单 max_spread 硬风控约束全量消融实验：
  Part A: 100% 真实单源 Deribit L1 (book_ticker) 全部 38 天 (2026-10-13 ~ 2026-11-19, ~3,630 场)
          分别按【理想 +7ms】与【爱尔兰 9950X 实测延迟: Deribit +24ms / Poly WS +14ms / 180ms Hold】测试
          max_spread_ioc = [1.00(无限制), 0.04(4c), 0.03(3c), 0.02(2c), 0.01(1c)]
  Part B: 半年 183 天全量 17,558 场 (2026-05-22 ~ 2026-11-20, 含 8~9 月高波风暴期)
          V4.1 S6Proxy15 + 180ms Hold (+8h 门控) 测试同组 max_spread_ioc 约束！

输出：outputs/ablate_max_spread_deribit38d.parquet & outputs/ablate_max_spread_6m183d.parquet
"""

from __future__ import annotations

import gc
import math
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
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import polars as pl
from hftbacktest import (
    BUY,
    CANCELED,
    EXPIRED,
    FILLED,
    GTX,
    LIMIT,
    SELL,
    BacktestAssetPoly,
    ROIVectorMarketDepthBacktest,
    init_orderbook,
)
from hftbacktest.order import IOC
from numba import njit

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"
OUT_DIR = ROOT / "outputs"
OUT_DIR.mkdir(parents=True, exist_ok=True)
SLUG_TS_RE = re.compile(r"-(\d+)\.parquet$")

_IO_SEM = None
_WORKER_READY = False


@njit
def _norm_pdf_from_p(p: float) -> float:
    if p <= 0.005 or p >= 0.995:
        return 0.015
    q = p if p < 0.5 else (1.0 - p)
    t = math.sqrt(-2.0 * math.log(q))
    c0, c1, c2 = 2.515517, 0.802853, 0.010328
    d1, d2, d3 = 1.432788, 0.189269, 0.001308
    z = t - (c0 + c1 * t + c2 * t * t) / (1.0 + d1 * t + d2 * t * t + d3 * t * t * t)
    return 0.3989422804014327 * math.exp(-0.5 * z * z)


@njit
def _cancel_all(hbt, asset_no: int) -> None:
    orders = hbt.orders(asset_no)
    ov = orders.values()
    while ov.has_next():
        o = ov.get()
        if o.cancellable:
            hbt.cancel(asset_no, o.order_id, False)


@njit
def _run_v41_maxspread_numba(
    hbt,
    window_start_ns: int,
    window_end_ns: int,
    taker_extra_hold_ns: int,
    bn_ts_ns: np.ndarray,
    bn_px: np.ndarray,
    bn_imb: np.ndarray,
    eff_sig_arr: np.ndarray,
    max_spread_ioc: float,
):
    asset_no = 0
    if not init_orderbook(hbt, asset_no, 200000):
        return (0.0, 0.0, 0.0, 0, 0.0, 0.0, 0.0, 0, 0, 0)

    next_oid = 100
    n_bn = len(bn_ts_ns)
    bn_i = 0

    hist_cap = 30
    hist_mid = np.zeros(hist_cap, dtype=np.float64)
    hist_ts = np.zeros(hist_cap, dtype=np.int64)
    h_idx = 0
    h_cnt = 0

    bid_pause_until = 0
    ask_pause_until = 0
    last_snipe_ts = 0
    bid_submit_ts = 0
    ask_submit_ts = 0
    bid_is_entry = False
    ask_is_entry = False

    pend_ioc_active = False
    pend_ioc_release_ts = 0
    pend_ioc_side = 0
    pend_ioc_px = 0.0
    pend_ioc_qty = 0.0

    max_abs_pos = 0.0
    taker_sent = 0
    wide_blocked = 0
    ioc_oid_min = 1000000
    next_ioc_oid = ioc_oid_min

    step_ns = 50_000_000
    cooldown_ns = 700_000_000
    maker_entry_ttl_ns = 450_000_000
    snipe_cooldown_ns = 1_200_000_000
    gamma_cutoff_ns = 75_000_000_000
    hard_unwind_ns = 20_000_000_000
    base_qty = 20.0
    boost_qty = 35.0
    max_pos = 80.0

    while True:
        cur_t = hbt.current_timestamp
        if pend_ioc_active and pend_ioc_release_ts > cur_t and (pend_ioc_release_ts - cur_t) < step_ns:
            dt = pend_ioc_release_ts - cur_t
        else:
            dt = step_ns

        if hbt.elapse(dt) != 0:
            break
        now = hbt.current_timestamp

        if pend_ioc_active and now >= pend_ioc_release_ts:
            oid = next_ioc_oid
            next_ioc_oid += 1
            if pend_ioc_side == 1:
                hbt.submit_buy_order(asset_no, oid, pend_ioc_px, pend_ioc_qty, IOC, LIMIT, False)
            else:
                hbt.submit_sell_order(asset_no, oid, pend_ioc_px, pend_ioc_qty, IOC, LIMIT, False)
            pend_ioc_active = False
            taker_sent += 1

        if now < window_start_ns + 3_000_000_000:
            continue
        if now >= window_end_ns - 2_000_000_000:
            _cancel_all(hbt, asset_no)
            pend_ioc_active = False
            break

        depth = hbt.depth(asset_no)
        best_bid = depth.best_bid
        best_ask = depth.best_ask
        if math.isnan(best_bid) or math.isnan(best_ask) or best_bid <= 0.0 or best_ask <= best_bid:
            continue

        spread = best_ask - best_bid
        mid = 0.5 * (best_bid + best_ask)
        pos = hbt.position(asset_no)
        if abs(pos) > max_abs_pos:
            max_abs_pos = abs(pos)

        rem_ns = window_end_ns - now
        rem_sec = rem_ns * 1e-9

        hist_mid[h_idx] = mid
        hist_ts[h_idx] = now
        h_idx = (h_idx + 1) % hist_cap
        if h_cnt < hist_cap:
            h_cnt += 1

        dp_poly_500 = 0.0
        target_t500 = now - 500_000_000
        for k in range(1, h_cnt):
            j = (h_idx - 1 - k) % hist_cap
            if hist_ts[j] <= target_t500:
                dp_poly_500 = mid - hist_mid[j]
                break

        while bn_i + 1 < n_bn and bn_ts_ns[bn_i + 1] <= now:
            bn_i += 1
        cur_bn_px = bn_px[bn_i] if n_bn > 0 else 0.0
        cur_bn_imb = bn_imb[bn_i] if n_bn > 0 else 0.0
        cur_sig_s = eff_sig_arr[bn_i] if n_bn > 0 else 0.00028

        r_bn_250 = 0.0
        r_bn_500 = 0.0
        r_bn_1000 = 0.0
        if bn_i >= 5 and bn_px[bn_i - 5] > 0.0:
            r_bn_250 = math.log(cur_bn_px / bn_px[bn_i - 5])
        if bn_i >= 10 and bn_px[bn_i - 10] > 0.0:
            r_bn_500 = math.log(cur_bn_px / bn_px[bn_i - 10])
        if bn_i >= 20 and bn_px[bn_i - 20] > 0.0:
            r_bn_1000 = math.log(cur_bn_px / bn_px[bn_i - 20])

        p_clip = min(0.95, max(0.05, mid))
        phi_z = _norm_pdf_from_p(p_clip)
        sigma_rem = cur_sig_s * math.sqrt(max(rem_sec, 10.0))
        bin_delta = phi_z / max(sigma_rem, 1e-5)

        sig_bn_250 = bin_delta * r_bn_250
        sig_bn_500 = bin_delta * r_bn_500
        sig_bn_1000 = bin_delta * r_bn_1000

        fair = min(0.99, max(0.01, mid + 1.15 * sig_bn_500 + 0.45 * sig_bn_250 + 0.65 * dp_poly_500))

        # 临期硬清仓不受 max_spread 限制（保命优先）
        if rem_ns <= hard_unwind_ns:
            _cancel_all(hbt, asset_no)
            if abs(pos) >= 1.0 and (not pend_ioc_active) and (now - last_snipe_ts >= 500_000_000):
                slip = 0.03 if rem_ns <= 5_000_000_000 else 0.01
                if taker_extra_hold_ns <= 0:
                    oid = next_ioc_oid
                    next_ioc_oid += 1
                    if pos > 0.0:
                        hbt.submit_sell_order(asset_no, oid, max(0.01, best_bid - slip), pos, IOC, LIMIT, False)
                    else:
                        hbt.submit_buy_order(asset_no, oid, min(0.99, best_ask + slip), -pos, IOC, LIMIT, False)
                    taker_sent += 1
                else:
                    pend_ioc_active = True
                    pend_ioc_release_ts = now + taker_extra_hold_ns
                    if pos > 0.0:
                        pend_ioc_side = -1
                        pend_ioc_px = max(0.01, best_bid - slip)
                        pend_ioc_qty = pos
                    else:
                        pend_ioc_side = 1
                        pend_ioc_px = min(0.99, best_ask + slip)
                        pend_ioc_qty = -pos
                last_snipe_ts = now
            continue

        bid_alive = False
        ask_alive = False
        bid_pending = False
        ask_pending = False
        active_bid_oid = -1
        active_ask_oid = -1
        active_bid_px = 0.0
        active_ask_px = 0.0

        ov = hbt.orders(asset_no).values()
        while ov.has_next():
            o = ov.get()
            if o.status == FILLED or o.status == CANCELED or o.status == EXPIRED or o.order_id >= ioc_oid_min:
                continue
            if o.side == BUY:
                if o.cancellable:
                    bid_alive = True
                    active_bid_oid = o.order_id
                    active_bid_px = o.price
                else:
                    bid_pending = True
            elif o.side == SELL:
                if o.cancellable:
                    ask_alive = True
                    active_ask_oid = o.order_id
                    active_ask_px = o.price
                else:
                    ask_pending = True

        ask_danger = (sig_bn_250 > 0.0018) or (sig_bn_500 > 0.0032) or (dp_poly_500 > 0.0075)
        bid_danger = (sig_bn_250 < -0.0018) or (sig_bn_500 < -0.0032) or (dp_poly_500 < -0.0075)

        if ask_danger:
            ask_pause_until = now + cooldown_ns
            if ask_alive:
                hbt.cancel(asset_no, active_ask_oid, False)
                ask_alive = False
                ask_pending = True
        if bid_danger:
            bid_pause_until = now + cooldown_ns
            if bid_alive:
                hbt.cancel(asset_no, active_bid_oid, False)
                bid_alive = False
                bid_pending = True

        if bid_alive and bid_is_entry and (now - bid_submit_ts >= maker_entry_ttl_ns):
            hbt.cancel(asset_no, active_bid_oid, False)
            bid_alive = False
            bid_pending = True
        if ask_alive and ask_is_entry and (now - ask_submit_ts >= maker_entry_ttl_ns):
            hbt.cancel(asset_no, active_ask_oid, False)
            ask_alive = False
            ask_pending = True

        cur_fee = hbt.state_values(asset_no).fee
        cb_hard = cur_fee >= 25.0
        cb_soft = cur_fee >= 15.0
        eff_cd = 4_000_000_000 if cb_soft else snipe_cooldown_ns
        q_scale = 0.5 if cb_soft else 1.0

        if (not cb_hard) and (not pend_ioc_active) and rem_ns > gamma_cutoff_ns and (0.12 <= mid <= 0.88):
            if now - last_snipe_ts >= eff_cd:
                fee_b = 0.05 * best_ask * (1.0 - best_ask)
                fee_s = 0.05 * best_bid * (1.0 - best_bid)
                b_edge = fair - best_ask - fee_b
                s_edge = best_bid - fair - fee_s
                b_th = 0.0065 * 0.60 if pos < -base_qty else 0.0065
                s_th = 0.0065 * 0.60 if pos > base_qty else 0.0065

                f_side = 0
                f_px = 0.0
                f_qty = 0.0
                if sig_bn_500 >= 0.0105 and sig_bn_250 > 0.0 and sig_bn_1000 > 0.0 and cur_bn_imb > -0.15 and b_edge >= b_th and best_ask <= 0.88:
                    qty = (boost_qty if sig_bn_500 >= 0.0189 else base_qty) * q_scale
                    qty = min(qty, max_pos - pos)
                    if qty >= 5.0:
                        f_side, f_px, f_qty = 1, best_ask, qty
                elif sig_bn_500 <= -0.0105 and sig_bn_250 < 0.0 and sig_bn_1000 < 0.0 and cur_bn_imb < 0.15 and s_edge >= s_th and best_bid >= 0.12:
                    qty = (boost_qty if sig_bn_500 <= -0.0189 else base_qty) * q_scale
                    qty = min(qty, max_pos + pos)
                    if qty >= 5.0:
                        f_side, f_px, f_qty = -1, best_bid, qty

                if f_side != 0:
                    # 新增核心风控约束：超过 max_spread_ioc 宽价差禁止主动 IOC 吃单！
                    if spread > max_spread_ioc + 1e-9:
                        wide_blocked += 1
                    else:
                        if taker_extra_hold_ns <= 0:
                            oid = next_ioc_oid
                            next_ioc_oid += 1
                            if f_side == 1:
                                hbt.submit_buy_order(asset_no, oid, f_px, f_qty, IOC, LIMIT, False)
                            else:
                                hbt.submit_sell_order(asset_no, oid, f_px, f_qty, IOC, LIMIT, False)
                            taker_sent += 1
                        else:
                            pend_ioc_active = True
                            pend_ioc_release_ts = now + taker_extra_hold_ns
                            pend_ioc_side = f_side
                            pend_ioc_px = f_px
                            pend_ioc_qty = f_qty
                        last_snipe_ts = now
                        continue

        q_tick = 0.01
        bin_var_w = max(0.25, 4.0 * p_clip * (1.0 - p_clip))
        q_norm = max(-1.5, min(1.5, pos / max_pos))
        sgn = 1.0 if q_norm > 0.0 else (-1.0 if q_norm < 0.0 else 0.0)
        skew = bin_var_w * (0.030 * q_norm + 0.025 * sgn * (q_norm * q_norm))
        tp_dyn = 0.018 * max(0.35, min(1.0, rem_sec / 240.0))

        want_bid = False
        want_ask = False
        target_bid = 0.0
        target_ask = 0.0
        bid_qty = base_qty
        ask_qty = base_qty
        next_bid_entry = False
        next_ask_entry = False

        if pos > 0.5:
            t_ask = (best_bid + q_tick) if sig_bn_500 < -0.004 else max(fair + tp_dyn - skew, best_bid + q_tick)
            target_ask = min(0.99, math.ceil(t_ask / q_tick) * q_tick)
            ask_qty = pos
            want_ask = (now >= ask_pause_until) and (0.02 <= target_ask <= 0.99)
        if pos < -0.5:
            t_bid = (best_ask - q_tick) if sig_bn_500 > 0.004 else min(fair - tp_dyn - skew, best_ask - q_tick)
            target_bid = max(0.01, math.floor(t_bid / q_tick) * q_tick)
            bid_qty = -pos
            want_bid = (now >= bid_pause_until) and (0.01 <= target_bid <= 0.98)

        if (not cb_hard) and rem_ns > gamma_cutoff_ns and (0.12 <= mid <= 0.88):
            if (not want_bid) and pos < max_pos - base_qty * 0.5:
                if sig_bn_500 >= 0.0075 and sig_bn_250 > 0.0 and cur_bn_imb > -0.10 and now >= bid_pause_until:
                    target_bid = max(0.01, math.floor(min(best_ask - q_tick, best_bid) / q_tick) * q_tick)
                    bid_qty = min((boost_qty if sig_bn_500 >= 0.0135 else base_qty) * q_scale, max_pos - pos)
                    want_bid = (bid_qty >= 5.0) and (0.01 <= target_bid <= 0.98)
                    next_bid_entry = True
            if (not want_ask) and pos > -max_pos + base_qty * 0.5:
                if sig_bn_500 <= -0.0075 and sig_bn_250 < 0.0 and cur_bn_imb < 0.10 and now >= ask_pause_until:
                    target_ask = min(0.99, math.ceil(max(best_bid + q_tick, best_ask) / q_tick) * q_tick)
                    ask_qty = min((boost_qty if sig_bn_500 <= -0.0135 else base_qty) * q_scale, max_pos + pos)
                    want_ask = (ask_qty >= 5.0) and (0.02 <= target_ask <= 0.99)
                    next_ask_entry = True

        if not bid_pending:
            if not want_bid:
                if bid_alive:
                    hbt.cancel(asset_no, active_bid_oid, False)
            else:
                if bid_alive:
                    if abs(active_bid_px - target_bid) >= 0.009:
                        hbt.cancel(asset_no, active_bid_oid, False)
                else:
                    oid = next_oid
                    next_oid += 1
                    hbt.submit_buy_order(asset_no, oid, target_bid, bid_qty, GTX, LIMIT, False)
                    bid_submit_ts = now
                    bid_is_entry = next_bid_entry

        if not ask_pending:
            if not want_ask:
                if ask_alive:
                    hbt.cancel(asset_no, active_ask_oid, False)
            else:
                if ask_alive:
                    if abs(active_ask_px - target_ask) >= 0.009:
                        hbt.cancel(asset_no, active_ask_oid, False)
                else:
                    oid = next_oid
                    next_oid += 1
                    hbt.submit_sell_order(asset_no, oid, target_ask, ask_qty, GTX, LIMIT, False)
                    ask_submit_ts = now
                    ask_is_entry = next_ask_entry

    _cancel_all(hbt, asset_no)
    sv = hbt.state_values(asset_no)
    ioc_ok = 0
    ov2 = hbt.orders(asset_no).values()
    while ov2.has_next():
        o = ov2.get()
        if o.order_id >= ioc_oid_min and (o.qty - o.leaves_qty) > 1e-6:
            ioc_ok += 1

    return (sv.position, sv.balance, sv.fee, sv.num_trades, sv.trading_volume, sv.trading_value, max_abs_pos, taker_sent, ioc_ok, wide_blocked)


def _init_worker(io_sem) -> None:
    global _IO_SEM
    _IO_SEM = io_sem
    warnings.filterwarnings("ignore", category=RuntimeWarning)
    sys.path.insert(0, str(ROOT / "scripts"))


def _process_deribit_day(day: str) -> list[dict]:
    global _WORKER_READY
    l2_zp = DATA_DIR / "polymarket" / "l2" / "btc-15m" / f"{day}_btc-15m.zip"
    tr_zp = DATA_DIR / "polymarket" / "trades" / "btc-15m" / f"{day}_btc-15m.zip"
    p_db = DATA_DIR / f"deribit_futures/book_ticker/BTC-PERPETUAL/{day}_BTC-PERPETUAL.csv.gz"
    if not (l2_zp.exists() and tr_zp.exists() and p_db.exists()):
        return []

    def _load():
        from calibrate_s6_multi_venue import load_venue_50ms_grid
        from run_v41_adaptive_6m import _compute_causal_eff_sigma_50ms

        day_start_ms = int(pl.Series([f"{day} 00:00:00"]).str.to_datetime("%Y-%m-%d %H:%M:%S").dt.epoch("ms")[0])
        day_end_ms = day_start_ms + 86_400_000
        grid_ms = np.arange(day_start_ms, day_end_ms + 50, 50, dtype=np.int64)
        grid_ns = grid_ms * 1_000_000
        db7_px, db7_imb = load_venue_50ms_grid(p_db, "book_ticker", 7.0, day_start_ms, day_end_ms)
        db24_px, db24_imb = load_venue_50ms_grid(p_db, "book_ticker", 24.0, day_start_ms, day_end_ms)
        sig7 = _compute_causal_eff_sigma_50ms(db7_px)
        sig24 = _compute_causal_eff_sigma_50ms(db24_px)
        return grid_ns, db7_px, db7_imb, sig7, db24_px, db24_imb, sig24

    if _IO_SEM is not None:
        with _IO_SEM:
            from hftbacktest import polymarket_to_hbt
            grid_ns, db7_px, db7_imb, sig7, db24_px, db24_imb, sig24 = _load()
    else:
        from hftbacktest import polymarket_to_hbt
        grid_ns, db7_px, db7_imb, sig7, db24_px, db24_imb, sig24 = _load()

    if np.max(db7_px) <= 1.0:
        return []

    spreads = [("NoCap", 1.00), ("Max4c", 0.04), ("Max3c", 0.03), ("Max2c", 0.02), ("Max1c", 0.01)]
    profiles = [
        ("DB_L1_7ms_Hold180", db7_px, db7_imb, sig7, 8_000_000),
        ("DB_L1_IE24ms_Hold180", db24_px, db24_imb, sig24, 14_000_000),
    ]
    entry_ns = 26_000_000
    resp_ns = 25_000_000
    hold_ns = 180_000_000
    rows: list[dict] = []

    with zipfile.ZipFile(l2_zp) as zf_l2, zipfile.ZipFile(tr_zp) as zf_tr:
        tr_names = set(zf_tr.namelist())
        members = sorted([n for n in zf_l2.namelist() if n.endswith(".parquet")])
        for name in members:
            m = SLUG_TS_RE.search(name)
            if not m:
                continue
            ws = int(m.group(1))
            we = ws + 900
            ws_ns, we_ns = ws * 1_000_000_000, we * 1_000_000_000
            try:
                l2_df = pl.read_parquet(zf_l2.open(name))
                rr = l2_df.filter(pl.col("event_type") == "market_resolved")
                if len(rr) == 0:
                    continue
                wo = str(rr["winning_outcome"][0]).lower()
                settle = 1.0 if wo in ("yes", "up") else (0.0 if wo in ("no", "down") else 0.5)
                tr_df = pl.read_parquet(zf_tr.open(name)) if name in tr_names else None
                ev_base = polymarket_to_hbt(l2_df, tr_df, settle_price=settle)
                if len(ev_base) < 20:
                    continue
            except Exception:
                continue

            i0 = max(0, int(np.searchsorted(grid_ns, ws_ns - 60_000_000_000)) - 1)
            i1 = min(len(grid_ns), int(np.searchsorted(grid_ns, we_ns + 10_000_000_000)) + 1)
            g_win = grid_ns[i0:i1]

            for pname, fpx, fimb, fsig, poly_extra in profiles:
                ev = ev_base.copy()
                ev["local_ts"] += poly_extra
                for sname, ms in spreads:
                    asset = BacktestAssetPoly().data(ev).constant_order_latency(entry_ns, resp_ns).binary_fee_model(0.0, 0.05)
                    hbt = ROIVectorMarketDepthBacktest([asset])
                    if (not _WORKER_READY) and (_IO_SEM is not None):
                        with _IO_SEM:
                            res = _run_v41_maxspread_numba(hbt, ws_ns, we_ns, hold_ns, g_win, fpx[i0:i1], fimb[i0:i1], fsig[i0:i1], ms)
                        _WORKER_READY = True
                    else:
                        res = _run_v41_maxspread_numba(hbt, ws_ns, we_ns, hold_ns, g_win, fpx[i0:i1], fimb[i0:i1], fsig[i0:i1], ms)
                    hbt.close()
                    pos, bal, fee, ntr, tvol, tval, mpos, t_cnt, ioc_ok, wb = res
                    gp = bal + pos * settle
                    rows.append({
                        "profile": pname, "spread_cap": sname, "date": day, "start_epoch": ws,
                        "net_pnl": float(gp - fee), "fee": float(fee), "vol_usd": float(tval),
                        "taker_sent": int(t_cnt), "ioc_filled": int(ioc_ok), "wide_blocked": int(wb),
                    })
    del grid_ns, db7_px, db7_imb, sig7, db24_px, db24_imb, sig24
    gc.collect()
    return rows


def _process_6m_day(day: str) -> list[dict]:
    global _WORKER_READY
    l2_zp = DATA_DIR / "polymarket" / "l2" / "btc-15m" / f"{day}_btc-15m.zip"
    tr_zp = DATA_DIR / "polymarket" / "trades" / "btc-15m" / f"{day}_btc-15m.zip"
    if not (l2_zp.exists() and tr_zp.exists()):
        return []

    def _load():
        from run_6m_full_unsampled import _load_binance_day_50ms
        from run_v41_adaptive_6m import _compute_causal_eff_sigma_50ms

        day_start_ms = int(pl.Series([f"{day} 00:00:00"]).str.to_datetime("%Y-%m-%d %H:%M:%S").dt.epoch("ms")[0])
        day_end_ms = day_start_ms + 86_400_000
        grid_ns, _, (bn15_px, bn15_imb) = _load_binance_day_50ms(day, day_start_ms, day_end_ms)
        sig15 = _compute_causal_eff_sigma_50ms(bn15_px)
        return grid_ns, bn15_px, bn15_imb, sig15

    if _IO_SEM is not None:
        with _IO_SEM:
            from hftbacktest import polymarket_to_hbt
            grid_ns, bn15_px, bn15_imb, sig15 = _load()
    else:
        from hftbacktest import polymarket_to_hbt
        grid_ns, bn15_px, bn15_imb, sig15 = _load()

    spreads = [("NoCap", 1.00), ("Max4c", 0.04), ("Max3c", 0.03), ("Max2c", 0.02), ("Max1c", 0.01)]
    entry_ns, resp_ns, poly_extra, hold_ns = 26_000_000, 25_000_000, 8_000_000, 180_000_000
    rows: list[dict] = []

    with zipfile.ZipFile(l2_zp) as zf_l2, zipfile.ZipFile(tr_zp) as zf_tr:
        tr_names = set(zf_tr.namelist())
        members = sorted([n for n in zf_l2.namelist() if n.endswith(".parquet")])
        for name in members:
            m = SLUG_TS_RE.search(name)
            if not m:
                continue
            ws = int(m.group(1))
            we = ws + 900
            ws_ns, we_ns = ws * 1_000_000_000, we * 1_000_000_000
            try:
                l2_df = pl.read_parquet(zf_l2.open(name))
                rr = l2_df.filter(pl.col("event_type") == "market_resolved")
                if len(rr) == 0:
                    continue
                wo = str(rr["winning_outcome"][0]).lower()
                settle = 1.0 if wo in ("yes", "up") else (0.0 if wo in ("no", "down") else 0.5)
                tr_df = pl.read_parquet(zf_tr.open(name)) if name in tr_names else None
                ev = polymarket_to_hbt(l2_df, tr_df, settle_price=settle)
                if len(ev) < 20:
                    continue
                ev["local_ts"] += poly_extra
            except Exception:
                continue

            i0 = max(0, int(np.searchsorted(grid_ns, ws_ns - 60_000_000_000)) - 1)
            i1 = min(len(grid_ns), int(np.searchsorted(grid_ns, we_ns + 10_000_000_000)) + 1)
            g_win = grid_ns[i0:i1]

            for sname, ms in spreads:
                asset = BacktestAssetPoly().data(ev).constant_order_latency(entry_ns, resp_ns).binary_fee_model(0.0, 0.05)
                hbt = ROIVectorMarketDepthBacktest([asset])
                if (not _WORKER_READY) and (_IO_SEM is not None):
                    with _IO_SEM:
                        res = _run_v41_maxspread_numba(hbt, ws_ns, we_ns, hold_ns, g_win, bn15_px[i0:i1], bn15_imb[i0:i1], sig15[i0:i1], ms)
                    _WORKER_READY = True
                else:
                    res = _run_v41_maxspread_numba(hbt, ws_ns, we_ns, hold_ns, g_win, bn15_px[i0:i1], bn15_imb[i0:i1], sig15[i0:i1], ms)
                hbt.close()
                pos, bal, fee, ntr, tvol, tval, mpos, t_cnt, ioc_ok, wb = res
                gp = bal + pos * settle
                rows.append({
                    "profile": "V41_6M_S6Proxy15_Hold180", "spread_cap": sname, "date": day, "start_epoch": ws,
                    "net_pnl": float(gp - fee), "fee": float(fee), "vol_usd": float(tval),
                    "taker_sent": int(t_cnt), "ioc_filled": int(ioc_ok), "wide_blocked": int(wb),
                })
    del grid_ns, bn15_px, bn15_imb, sig15
    gc.collect()
    return rows


def summarize(df: pl.DataFrame, use_gate: bool = False) -> pl.DataFrame:
    out = []
    for (prof, scap), g in df.sort("start_epoch").group_by(["profile", "spread_cap"], maintain_order=True):
        pnl = g["net_pnl"].to_numpy().copy()
        vol = g["vol_usd"].to_numpy().copy()
        dates = g["date"].to_list()
        if use_gate:
            win_mkts = 32
            scales = np.ones(len(pnl))
            state = 1.0
            cs = np.concatenate(([0.0], np.cumsum(pnl)))
            for i in range(len(pnl)):
                if i >= win_mkts:
                    pm = (cs[i] - cs[i - win_mkts]) / win_mkts
                    if state > 0.5 and pm < -0.10:
                        state = 0.20
                    elif state <= 0.5 and pm > 0.35:
                        state = 1.0
                scales[i] = state
            pnl = pnl * scales
            vol = vol * scales
        mc = np.cumsum(pnl)
        mdd = float(np.max(np.maximum.accumulate(np.concatenate(([0.0], mc)))[1:] - mc))
        dp = pl.DataFrame({"d": dates, "p": pnl}).group_by("d").agg(pl.col("p").sum()).sort("d")["p"].to_numpy()
        sd = float(np.std(dp, ddof=1)) if len(dp) > 1 else 0.0
        sh = float(np.mean(dp)) / sd * np.sqrt(365.0) if sd > 1e-9 else 0.0
        ts = int(g["taker_sent"].sum())
        ifill = int(g["ioc_filled"].sum())
        wb = int(g["wide_blocked"].sum())
        tot = float(pnl.sum())
        vtot = float(vol.sum())
        out.append({
            "profile": f"{prof}{'+Gate8h' if use_gate else ''}",
            "cap": scap,
            "mkts": len(pnl),
            "net_usd": round(tot, 1),
            "bps": round(tot / max(vtot, 1.0) * 10000.0, 1),
            "dSharpe": round(sh, 2),
            "mktMDD": round(mdd, 1),
            "worst_mkt": round(float(np.min(pnl)), 2),
            "worst_day": round(float(np.min(dp)), 1),
            "ioc_sent": ts,
            "ioc_fill%": round(100.0 * ifill / max(ts, 1), 1),
            "wide_blk": wb,
        })
    return pl.DataFrame(out)


def main() -> None:
    t0 = time.time()
    pl.Config.set_tbl_cols(20)
    pl.Config.set_tbl_rows(40)
    pl.Config.set_tbl_width_chars(240)

    # Part A: All 38 real Deribit L1 days
    db_files = sorted((DATA_DIR / "deribit_futures" / "book_ticker" / "BTC-PERPETUAL").glob("*.csv.gz"))
    db_days = [f.name[:10] for f in db_files]
    print(f"[Part A] Running 100% REAL single-venue Deribit L1 V4.1 max_spread ablation across {len(db_days)} days ({db_days[0]} ~ {db_days[-1]})...", flush=True)
    rows_a = []
    with mp.Manager() as mgr:
        io_sem = mgr.Semaphore(3)
        with ProcessPoolExecutor(max_workers=10, initializer=_init_worker, initargs=(io_sem,)) as ex:
            futs = [ex.submit(_process_deribit_day, d) for d in db_days]
            for fut in as_completed(futs):
                rows_a.extend(fut.result())
    df_a = pl.DataFrame(rows_a)
    df_a.write_parquet(OUT_DIR / "ablate_max_spread_deribit38d.parquet")
    print(f"[Part A done in {time.time()-t0:.1f}s] Real Single-Venue Deribit L1 (38 days, V4.1 Adaptive Vol):", flush=True)
    print(summarize(df_a, use_gate=False), flush=True)

    # Part B: Full 183-day 6-month V4.1
    t1 = time.time()
    days_6m = [(date(2026, 5, 22) + timedelta(days=i)).strftime("%Y-%m-%d") for i in range(183)]
    print(f"\n[Part B] Running FULL 6-Month 183-day V4.1 max_spread ablation ({days_6m[0]} ~ {days_6m[-1]})...", flush=True)
    rows_b = []
    with mp.Manager() as mgr:
        io_sem = mgr.Semaphore(3)
        with ProcessPoolExecutor(max_workers=10, initializer=_init_worker, initargs=(io_sem,)) as ex:
            futs = [ex.submit(_process_6m_day, d) for d in days_6m]
            for idx, fut in enumerate(as_completed(futs), 1):
                rows_b.extend(fut.result())
                if idx % 45 == 0 or idx == len(days_6m):
                    print(f"  [Part B] {idx}/{len(days_6m)} days elapsed={time.time()-t1:.1f}s", flush=True)
    df_b = pl.DataFrame(rows_b)
    df_b.write_parquet(OUT_DIR / "ablate_max_spread_6m183d.parquet")
    print("\n=== FULL 6-MONTH (183 DAYS) V4.1 WITHOUT 8h GATE ===", flush=True)
    print(summarize(df_b, use_gate=False), flush=True)
    print("\n=== FULL 6-MONTH (183 DAYS) V4.1 WITH 8h CAUSAL GATE ===", flush=True)
    print(summarize(df_b, use_gate=True), flush=True)


if __name__ == "__main__":
    main()
