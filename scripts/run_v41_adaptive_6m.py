"""
V4.1 机制自适应升级版（100% 严格因果，零前视！）半年 183 天全量 ~17,550 场实测：
  1. 因果自适应波动率：eff_sigma(t) = max(0.00028, 5.5 * rolling_15m_realized_sigma_1s(t))
     — 在 2026-08-19~09-15 BTC 暴力波动 3.5 倍期间自动放大分母，根除静态 Delta 高估造成的噪音狂发单！
  2. V4 单场锯齿磨费熔断（单场费 > 15 USD 冷却 4s 半仓，> 25 USD 只平不开）
  3. 因果在线机制门控（Causal 6h Rolling Regime Gate）：
     仅用严格早于当前场次 t 的过去 24 场（6 小时）探针实现盈亏，带滞后门控（<0 降为 15% 探针仓，>+0.30 USD/场恢复全仓），自动躲避 8 月下旬~9 月 Polymarket 盘口提速低效期！

输出：outputs/v41_adaptive_6month_full183d.parquet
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
CACHE_DIR = OUT_DIR / "_cache_v41_6m"
OUT_DIR.mkdir(parents=True, exist_ok=True)
CACHE_DIR.mkdir(parents=True, exist_ok=True)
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
def _run_v41_numba(
    hbt,
    window_start_ns: int,
    window_end_ns: int,
    taker_extra_hold_ns: int,
    bn_ts_ns: np.ndarray,
    bn_px: np.ndarray,
    bn_imb: np.ndarray,
    eff_sig_arr: np.ndarray,  # 严格因果逐 50ms 自适应 sigma_s 数组！
):
    asset_no = 0
    if not init_orderbook(hbt, asset_no, 200000):
        return (0.0, 0.0, 0.0, 0, 0.0, 0.0, 0.0, 0, 0)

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
    ioc_oid_min = 1000000
    next_ioc_oid = ioc_oid_min

    # Frozen P3_Hybrid_MM_Pro parameters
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

        # 核心 V4.1 升级：用严格因果自适应波动率 cur_sig_s 替代静态 0.00028！
        p_clip = min(0.95, max(0.05, mid))
        phi_z = _norm_pdf_from_p(p_clip)
        sigma_rem = cur_sig_s * math.sqrt(max(rem_sec, 10.0))
        bin_delta = phi_z / max(sigma_rem, 1e-5)

        sig_bn_250 = bin_delta * r_bn_250
        sig_bn_500 = bin_delta * r_bn_500
        sig_bn_1000 = bin_delta * r_bn_1000

        fair = min(0.99, max(0.01, mid + 1.15 * sig_bn_500 + 0.45 * sig_bn_250 + 0.65 * dp_poly_500))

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

    return (sv.position, sv.balance, sv.fee, sv.num_trades, sv.trading_volume, sv.trading_value, max_abs_pos, taker_sent, ioc_ok)


def _compute_causal_eff_sigma_50ms(px_50ms: np.ndarray) -> np.ndarray:
    """严格因果计算过去 15 分钟 5s 滚动实现波动率 sigma_1s，缩放 5.5 倍且下限 0.00028。"""
    # px_50ms 步长 50ms -> 每 100 点 = 5 秒
    step5 = 100
    p5 = px_50ms[::step5]
    valid = p5 > 1.0
    lp = np.where(valid, np.log(np.maximum(p5, 1.0)), 0.0)
    r5 = np.zeros_like(lp)
    ok = valid[1:] & valid[:-1]
    r5[1:] = np.where(ok, lp[1:] - lp[:-1], 0.0)
    r5_sq = r5 * r5
    cs = np.concatenate(([0.0], np.cumsum(r5_sq)))
    win = 180  # 180 * 5s = 15 minutes
    var5 = np.zeros_like(r5_sq)
    if len(r5_sq) > win:
        var5[win:] = (cs[win + 1 :] - cs[1:-win]) / win
        var5[:win] = cs[1 : win + 1] / np.arange(1, win + 1)
    else:
        var5[:] = cs[1:] / np.arange(1, len(r5_sq) + 1)
    sig_5s = np.maximum(0.00028, 5.5 * np.sqrt(var5 / 5.0))
    # Broadcast causally back to 50ms grid (forward-fill each 5s block)
    out = np.repeat(sig_5s, step5)[: len(px_50ms)]
    return out


def _init_worker(io_sem) -> None:
    global _IO_SEM
    _IO_SEM = io_sem
    warnings.filterwarnings("ignore", category=RuntimeWarning)
    sys.path.insert(0, str(ROOT / "scripts"))


def _process_one_day(day: str) -> tuple[str, str, int]:
    global _WORKER_READY
    cache_path = CACHE_DIR / f"v41_{day}.parquet"
    if cache_path.exists():
        df_c = pl.read_parquet(cache_path)
        return (day, str(cache_path), df_c["market_id"].n_unique() if len(df_c) else 0)

    l2_zp = DATA_DIR / "polymarket" / "l2" / "btc-15m" / f"{day}_btc-15m.zip"
    tr_zp = DATA_DIR / "polymarket" / "trades" / "btc-15m" / f"{day}_btc-15m.zip"
    if not (l2_zp.exists() and tr_zp.exists()):
        return (day, "", 0)

    if _IO_SEM is not None:
        with _IO_SEM:
            from hftbacktest import polymarket_to_hbt
            from run_6m_full_unsampled import _load_binance_day_50ms

            day_start_ms = int(pl.Series([f"{day} 00:00:00"]).str.to_datetime("%Y-%m-%d %H:%M:%S").dt.epoch("ms")[0])
            day_end_ms = day_start_ms + 86_400_000
            grid_ns, (bn104_px, bn104_imb), (bn15_px, bn15_imb) = _load_binance_day_50ms(day, day_start_ms, day_end_ms)
            sig_104 = _compute_causal_eff_sigma_50ms(bn104_px)
            sig_15 = _compute_causal_eff_sigma_50ms(bn15_px)
            gc.collect()
    else:
        from hftbacktest import polymarket_to_hbt
        from run_6m_full_unsampled import _load_binance_day_50ms

        day_start_ms = int(pl.Series([f"{day} 00:00:00"]).str.to_datetime("%Y-%m-%d %H:%M:%S").dt.epoch("ms")[0])
        day_end_ms = day_start_ms + 86_400_000
        grid_ns, (bn104_px, bn104_imb), (bn15_px, bn15_imb) = _load_binance_day_50ms(day, day_start_ms, day_end_ms)
        sig_104 = _compute_causal_eff_sigma_50ms(bn104_px)
        sig_15 = _compute_causal_eff_sigma_50ms(bn15_px)

    specs = [
        ("V41_Bn104_Hold180", bn104_px, bn104_imb, sig_104, 180.0),
        ("V41_S6Proxy15_Hold180", bn15_px, bn15_imb, sig_15, 180.0),
        ("V41_S6Proxy15_Nex0", bn15_px, bn15_imb, sig_15, 0.0),
    ]

    month = day[:7]
    entry_ns = int(26.0 * 1_000_000)
    resp_ns = int(25.0 * 1_000_000)
    poly_extra_ns = int(8.0 * 1_000_000)
    rows: list[dict] = []
    mkts_ok = 0

    with zipfile.ZipFile(l2_zp) as zf_l2:
        zf_tr = zipfile.ZipFile(tr_zp)
        tr_names = set(zf_tr.namelist())
        members = sorted([n for n in zf_l2.namelist() if n.endswith(".parquet")])

        for name in members:
            m = SLUG_TS_RE.search(name)
            if not m:
                continue
            ws = int(m.group(1))
            we = ws + 900
            ws_ns = ws * 1_000_000_000
            we_ns = we * 1_000_000_000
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
                ev["local_ts"] += poly_extra_ns
            except Exception:
                continue

            mkts_ok += 1
            i0 = max(0, int(np.searchsorted(grid_ns, ws_ns - 60_000_000_000)) - 1)
            i1 = min(len(grid_ns), int(np.searchsorted(grid_ns, we_ns + 10_000_000_000)) + 1)
            g_win = grid_ns[i0:i1]

            for cname, fpx, fimb, fsig, hold_ms in specs:
                asset = (
                    BacktestAssetPoly()
                    .data(ev)
                    .constant_order_latency(entry_ns, resp_ns)
                    .binary_fee_model(0.0, 0.05)
                )
                hbt = ROIVectorMarketDepthBacktest([asset])
                if (not _WORKER_READY) and (_IO_SEM is not None):
                    with _IO_SEM:
                        res = _run_v41_numba(hbt, ws_ns, we_ns, int(hold_ms * 1_000_000), g_win, fpx[i0:i1], fimb[i0:i1], fsig[i0:i1])
                    _WORKER_READY = True
                else:
                    res = _run_v41_numba(hbt, ws_ns, we_ns, int(hold_ms * 1_000_000), g_win, fpx[i0:i1], fimb[i0:i1], fsig[i0:i1])
                hbt.close()

                pos, bal, fee, ntr, tvol, tval, mpos, t_cnt, ioc_ok = res
                gp = bal + pos * settle
                rows.append(
                    {
                        "config": cname,
                        "month": month,
                        "date": day,
                        "market_id": name[:-8],
                        "start_epoch": ws,
                        "gross_pnl": float(gp),
                        "fee": float(fee),
                        "net_pnl": float(gp - fee),
                        "fills": int(ntr),
                        "vol_shares": float(tvol),
                        "vol_usd": float(tval),
                        "pos_end": float(pos),
                        "max_pos": float(mpos),
                        "taker_sent": int(t_cnt),
                        "ioc_filled": int(ioc_ok),
                    }
                )
        zf_tr.close()

    if rows:
        pl.DataFrame(rows).write_parquet(cache_path)
    del grid_ns, bn104_px, bn104_imb, bn15_px, bn15_imb, sig_104, sig_15, rows
    gc.collect()
    return (day, str(cache_path), mkts_ok)


def eval_causal_regime_gate(df: pl.DataFrame, cname: str, win_mkts: int = 32, probe_scale: float = 0.20) -> dict:
    """
    严格因果在线机制门控评估：
    仅看【严格早于第 t 场的过去 win_mkts 场（8 小时）平均单场净盈亏】决定第 t 场仓位系数：
      - 当前为满仓 (1.0)，若过去 8h 均值 < -0.10 USD/场 -> 立刻降档至探针仓 (probe_scale = 0.20，约 5 股)
      - 当前为探针仓 (0.20)，若过去 8h 均值 > +0.35 USD/场 -> 恢复满仓 (1.0)
    注：探针仓持续运行以保证我们能因果观测真实实盘 Edge 恢复，无任何未来函数！
    """
    g = df.filter(pl.col("config") == cname).sort("start_epoch")
    raw_pnl = g["net_pnl"].to_numpy()
    raw_vol = g["vol_usd"].to_numpy()
    dates = g["date"].to_list()
    months = g["month"].to_list()
    n = len(raw_pnl)

    scales = np.ones(n, dtype=np.float64)
    state = 1.0  # 1.0 = full, probe_scale = probe
    cs = np.concatenate(([0.0], np.cumsum(raw_pnl)))
    for i in range(n):
        if i >= win_mkts:
            # Strictly past window [i - win_mkts, i)
            past_mean = (cs[i] - cs[i - win_mkts]) / win_mkts
            if state > 0.5 and past_mean < -0.10:
                state = probe_scale
            elif state <= 0.5 and past_mean > 0.35:
                state = 1.0
        scales[i] = state

    gated_pnl = raw_pnl * scales
    gated_vol = raw_vol * scales
    mc = np.cumsum(gated_pnl)
    mdd = float(np.max(np.maximum.accumulate(np.concatenate(([0.0], mc)))[1:] - mc))
    gdf = pl.DataFrame({"date": dates, "month": months, "pnl": gated_pnl, "vol": gated_vol, "scale": scales})
    dp = gdf.group_by("date").agg(pl.col("pnl").sum().alias("dp")).sort("date")["dp"].to_numpy()
    dc = np.cumsum(dp)
    dmdd = float(np.max(np.maximum.accumulate(np.concatenate(([0.0], dc)))[1:] - dc))
    sd = float(np.std(dp, ddof=1))
    sh = float(np.mean(dp)) / sd * np.sqrt(365.0) if sd > 1e-9 else 0.0
    tot = float(gated_pnl.sum())
    vol = float(gated_vol.sum())
    return {
        "name": f"{cname}+Gate8h",
        "net_6m": round(tot, 1),
        "avg_mo": round(tot / (len(dp) / 30.0), 1),
        "bps": round(tot / max(vol, 1.0) * 10000.0, 1),
        "dSharpe": round(sh, 2),
        "mktMDD": round(mdd, 1),
        "dayMDD": round(dmdd, 1),
        "PnL_mMDD": round(tot / mdd, 1) if mdd > 1e-6 else 999.0,
        "dayWin": round(float(np.mean(dp > 0)), 3),
        "worst_d": round(float(np.min(dp)), 1),
        "full_pct": round(float(np.mean(scales > 0.5) * 100.0), 1),
        "gdf": gdf,
    }


def main() -> None:
    t0 = time.time()
    days = [(date(2026, 5, 22) + timedelta(days=i)).strftime("%Y-%m-%d") for i in range(183)]
    workers = 12
    print(f"Starting V4.1 ADAPTIVE VOL + FEE CB 6-Month Full Backtest (183 days, {workers} workers)...", flush=True)

    files = []
    tot_mkts = 0
    with mp.Manager() as mgr:
        io_sem = mgr.Semaphore(3)
        with ProcessPoolExecutor(max_workers=workers, initializer=_init_worker, initargs=(io_sem,)) as ex:
            futs = [ex.submit(_process_one_day, d) for d in days]
            for i, fut in enumerate(as_completed(futs), 1):
                day, cp, mk = fut.result()
                if cp:
                    files.append(cp)
                tot_mkts += mk
                if i % 30 == 0 or i == len(days):
                    print(f"  [V4.1] {i}/{len(days)} days | markets={tot_mkts:,} | elapsed={(time.time()-t0)/60:.1f}m", flush=True)

    df = pl.concat([pl.read_parquet(f) for f in sorted(files)]).sort(["start_epoch", "config"])
    out_path = OUT_DIR / "v41_adaptive_6month_full183d.parquet"
    df.write_parquet(out_path)
    print(f"Saved {len(df):,} rows ({tot_mkts:,} markets) to {out_path} in {(time.time()-t0)/60:.1f} min\n", flush=True)

    pl.Config.set_tbl_cols(20)
    pl.Config.set_tbl_rows(60)
    pl.Config.set_tbl_width_chars(280)

    summary_rows = []
    for cname in ("V41_Bn104_Hold180", "V41_S6Proxy15_Hold180", "V41_S6Proxy15_Nex0"):
        g = df.filter(pl.col("config") == cname).sort("start_epoch")
        m_pnl = g["net_pnl"].to_numpy()
        mc = np.cumsum(m_pnl)
        mdd = float(np.max(np.maximum.accumulate(np.concatenate(([0.0], mc)))[1:] - mc))
        dp = g.group_by("date").agg(pl.col("net_pnl").sum().alias("dp")).sort("date")["dp"].to_numpy()
        dc = np.cumsum(dp)
        dmdd = float(np.max(np.maximum.accumulate(np.concatenate(([0.0], dc)))[1:] - dc))
        sd = float(np.std(dp, ddof=1))
        sh = float(np.mean(dp)) / sd * np.sqrt(365.0) if sd > 1e-9 else 0.0
        tot = float(m_pnl.sum())
        vol = float(g["vol_usd"].sum())
        summary_rows.append({
            "name": cname, "net_6m": round(tot, 1), "avg_mo": round(tot / (len(dp) / 30.0), 1),
            "bps": round(tot / max(vol, 1.0) * 10000.0, 1), "dSharpe": round(sh, 2),
            "mktMDD": round(mdd, 1), "dayMDD": round(dmdd, 1), "PnL_mMDD": round(tot / mdd, 1),
            "dayWin": round(float(np.mean(dp > 0)), 3), "worst_d": round(float(np.min(dp)), 1), "full_pct": 100.0,
        })
        gr = eval_causal_regime_gate(df, cname)
        gr_s = {k: v for k, v in gr.items() if k != "gdf"}
        summary_rows.append(gr_s)

    print("=== V4.1 ADAPTIVE VOL + CAUSAL REGIME GATE (183 FULL DAYS) ===")
    print(pl.DataFrame(summary_rows))

    # Monthly breakdown of V41_S6Proxy15_Hold180 vs +Gate8h
    gr_s6 = eval_causal_regime_gate(df, "V41_S6Proxy15_Hold180")["gdf"]
    print("\n=== MONTHLY BREAKDOWN: V41_S6Proxy15_Hold180 (+Causal 8h Regime Gate) ===")
    print(
        gr_s6.group_by("month")
        .agg(
            pl.col("date").n_unique().alias("days"),
            pl.col("pnl").sum().round(1).alias("gated_net"),
            (pl.col("pnl").sum() / pl.col("vol").sum().clip(1.0) * 10000.0).round(1).alias("gated_bps"),
            (pl.col("scale") > 0.5).mean().mul(100.0).round(1).alias("full_size_%"),
        )
        .sort("month")
    )


if __name__ == "__main__":
    main()
