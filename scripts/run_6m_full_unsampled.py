"""
半年 183 天（2026-05-22 ~ 2026-11-20）100% 一天不漏全量回测脚本（~17,500 场 btc-15m！）：

全程 12 进程并行 + 分日 Parquet 断点缓存（outputs/_cache_6m_full/），支持任意中断零损耗续跑。
统一按【爱尔兰都柏林 eu-west-1 + Rust 执行核心 + 最严 risk_adverse 队列 + 当前 11/20 新费率 (taker 0.05, maker 0%)】评估 7 组核心方案：
  1. C1_Bn104_Hold180          : 100% 真实 Binance (+104ms) + 180ms Hold（纯东京基线）
  2. C2_Bn104_Nex0             : 100% 真实 Binance (+104ms) + 0ms Hold（Nex 升级后）
  3. C3_DbTr7_Hold180          : 100% 真实 Deribit API 逐笔 trades (+7ms) + 180ms Hold（半年真伦敦源！）
  4. C4_DbTr7_Nex0             : 100% 真实 Deribit API 逐笔 trades (+7ms) + 0ms Hold（半年真伦敦源 Nex）
  5. C5_DbTrIdxBn_Hold180      : 100% 真实 Deribit trades+index (+7ms) 去陈旧币安融合 + 180ms Hold
  6. C6_S6Proxy15_Hold180      : S6 欧美 L1 等效代理 (+15ms，30天实证略保守于真 Deribit L1) + 180ms Hold
  7. C7_S6Proxy15_Hold180_V4CB : C6 + V4 单场锯齿磨费熔断器（15 USD 降频减半 / 25 USD 只平不开）

输出：outputs/v4_6month_btc15m_full183d.parquet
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
CACHE_DIR = OUT_DIR / "_cache_6m_full"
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
def _run_v4_6m_numba(
    hbt,
    mode: int,
    shield_bn_250: float,
    shield_bn_500: float,
    shield_poly_500: float,
    cooldown_ns: int,
    alpha_bn_500: float,
    alpha_bn_250: float,
    alpha_poly_500: float,
    maker_entry_sig: float,
    maker_entry_ttl_ns: int,
    snipe_sig_th: float,
    snipe_edge_min: float,
    snipe_cooldown_ns: int,
    tp_base: float,
    skew_linear: float,
    skew_quad: float,
    base_qty: float,
    boost_qty: float,
    max_pos: float,
    window_start_ns: int,
    window_end_ns: int,
    gamma_cutoff_ns: int,
    hard_unwind_ns: int,
    deadband: float,
    step_ns: int,
    min_quote_p: float,
    max_quote_p: float,
    taker_fee_rate: float,
    taker_extra_hold_ns: int,
    fee_cb_soft: float,  # >0 时启用 V4 锯齿磨费软熔断（冷却拉宽 4s + 半仓）
    fee_cb_hard: float,  # >0 时启用 V4 锯齿磨费硬熔断（停开新仓，只平不开）
    bn_ts_ns: np.ndarray,
    bn_px: np.ndarray,
    bn_imb: np.ndarray,
    base_sigma_s: float,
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

    while True:
        cur_t = hbt.current_timestamp
        if pend_ioc_active and pend_ioc_release_ts > cur_t and (pend_ioc_release_ts - cur_t) < step_ns:
            dt = pend_ioc_release_ts - cur_t
        else:
            dt = step_ns

        status = hbt.elapse(dt)
        if status != 0:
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
        ap = abs(pos)
        if ap > max_abs_pos:
            max_abs_pos = ap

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
        sigma_rem = base_sigma_s * math.sqrt(max(rem_sec, 10.0))
        bin_delta = phi_z / max(sigma_rem, 1e-5)

        sig_bn_250 = bin_delta * r_bn_250
        sig_bn_500 = bin_delta * r_bn_500
        sig_bn_1000 = bin_delta * r_bn_1000

        fair_shift = alpha_bn_500 * sig_bn_500 + alpha_bn_250 * sig_bn_250 + alpha_poly_500 * dp_poly_500
        fair = min(0.99, max(0.01, mid + fair_shift))

        # 临期硬清仓（T-20s；若 T-5s 仍有仓位放宽至 3c 兜底）
        if hard_unwind_ns > 0 and rem_ns <= hard_unwind_ns:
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

        orders = hbt.orders(asset_no)
        ov = orders.values()
        while ov.has_next():
            o = ov.get()
            if o.status == FILLED or o.status == CANCELED or o.status == EXPIRED:
                continue
            if o.order_id >= ioc_oid_min:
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

        ask_danger = (sig_bn_250 > shield_bn_250) or (sig_bn_500 > shield_bn_500) or (dp_poly_500 > shield_poly_500)
        bid_danger = (sig_bn_250 < -shield_bn_250) or (sig_bn_500 < -shield_bn_500) or (dp_poly_500 < -shield_poly_500)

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

        # V4 单场锯齿磨费熔断检查
        cur_fee = hbt.state_values(asset_no).fee
        cb_hard_tripped = (fee_cb_hard > 0.0) and (cur_fee >= fee_cb_hard)
        cb_soft_tripped = (fee_cb_soft > 0.0) and (cur_fee >= fee_cb_soft)
        eff_snipe_cd = 4_000_000_000 if cb_soft_tripped else snipe_cooldown_ns
        qty_scale = 0.5 if cb_soft_tripped else 1.0

        # Mode 2 / 3 IOC 入场
        if (
            (mode == 2 or mode == 3)
            and (not cb_hard_tripped)
            and (not pend_ioc_active)
            and rem_ns > gamma_cutoff_ns
            and (min_quote_p <= mid <= max_quote_p)
        ):
            if now - last_snipe_ts >= eff_snipe_cd:
                fee_buy = taker_fee_rate * best_ask * (1.0 - best_ask)
                fee_sell = taker_fee_rate * best_bid * (1.0 - best_bid)
                buy_edge = fair - best_ask - fee_buy
                sell_edge = best_bid - fair - fee_sell

                b_th = snipe_edge_min * 0.60 if pos < -base_qty else snipe_edge_min
                s_th = snipe_edge_min * 0.60 if pos > base_qty else snipe_edge_min

                fire_side = 0
                fire_px = 0.0
                fire_qty = 0.0
                if (
                    sig_bn_500 >= snipe_sig_th
                    and sig_bn_250 > 0.0
                    and sig_bn_1000 > 0.0
                    and cur_bn_imb > -0.15
                    and buy_edge >= b_th
                    and best_ask <= max_quote_p
                ):
                    qty = (boost_qty if sig_bn_500 >= 1.8 * snipe_sig_th else base_qty) * qty_scale
                    qty = min(qty, max_pos - pos)
                    if qty >= 5.0:
                        fire_side = 1
                        fire_px = best_ask
                        fire_qty = qty
                elif (
                    sig_bn_500 <= -snipe_sig_th
                    and sig_bn_250 < 0.0
                    and sig_bn_1000 < 0.0
                    and cur_bn_imb < 0.15
                    and sell_edge >= s_th
                    and best_bid >= min_quote_p
                ):
                    qty = (boost_qty if sig_bn_500 <= -1.8 * snipe_sig_th else base_qty) * qty_scale
                    qty = min(qty, max_pos + pos)
                    if qty >= 5.0:
                        fire_side = -1
                        fire_px = best_bid
                        fire_qty = qty

                if fire_side != 0:
                    if taker_extra_hold_ns <= 0:
                        oid = next_ioc_oid
                        next_ioc_oid += 1
                        if fire_side == 1:
                            hbt.submit_buy_order(asset_no, oid, fire_px, fire_qty, IOC, LIMIT, False)
                        else:
                            hbt.submit_sell_order(asset_no, oid, fire_px, fire_qty, IOC, LIMIT, False)
                        taker_sent += 1
                    else:
                        pend_ioc_active = True
                        pend_ioc_release_ts = now + taker_extra_hold_ns
                        pend_ioc_side = fire_side
                        pend_ioc_px = fire_px
                        pend_ioc_qty = fire_qty
                    last_snipe_ts = now
                    continue

        # 被动 GTX 止盈与顺势入场层
        q_tick = 0.01
        bin_var_w = max(0.25, 4.0 * p_clip * (1.0 - p_clip))
        q_norm = max(-1.5, min(1.5, pos / max_pos))
        sgn = 1.0 if q_norm > 0.0 else (-1.0 if q_norm < 0.0 else 0.0)
        skew = bin_var_w * (skew_linear * q_norm + skew_quad * sgn * (q_norm * q_norm))
        tp_dyn = tp_base * max(0.35, min(1.0, rem_sec / 240.0))

        want_bid = False
        want_ask = False
        target_bid = 0.0
        target_ask = 0.0
        bid_qty = base_qty
        ask_qty = base_qty
        next_bid_entry = False
        next_ask_entry = False

        if pos > 0.5:
            if sig_bn_500 < -0.004:
                t_ask = best_bid + q_tick
            else:
                t_ask = max(fair + tp_dyn - skew, best_bid + q_tick)
            target_ask = min(0.99, math.ceil(t_ask / q_tick) * q_tick)
            ask_qty = pos
            want_ask = (now >= ask_pause_until) and (0.02 <= target_ask <= 0.99)
            next_ask_entry = False

        if pos < -0.5:
            if sig_bn_500 > 0.004:
                t_bid = best_ask - q_tick
            else:
                t_bid = min(fair - tp_dyn - skew, best_ask - q_tick)
            target_bid = max(0.01, math.floor(t_bid / q_tick) * q_tick)
            bid_qty = -pos
            want_bid = (now >= bid_pause_until) and (0.01 <= target_bid <= 0.98)
            next_bid_entry = False

        if (
            (mode == 1 or mode == 3)
            and (not cb_hard_tripped)
            and rem_ns > gamma_cutoff_ns
            and (min_quote_p <= mid <= max_quote_p)
        ):
            if (not want_bid) and pos < max_pos - base_qty * 0.5:
                if sig_bn_500 >= maker_entry_sig and sig_bn_250 > 0.0 and cur_bn_imb > -0.10 and now >= bid_pause_until:
                    t_b = min(best_ask - q_tick, best_bid)
                    target_bid = max(0.01, math.floor(t_b / q_tick) * q_tick)
                    bid_qty = min((boost_qty if sig_bn_500 >= 1.8 * maker_entry_sig else base_qty) * qty_scale, max_pos - pos)
                    want_bid = (bid_qty >= 5.0) and (0.01 <= target_bid <= 0.98)
                    next_bid_entry = True
            if (not want_ask) and pos > -max_pos + base_qty * 0.5:
                if sig_bn_500 <= -maker_entry_sig and sig_bn_250 < 0.0 and cur_bn_imb < 0.10 and now >= ask_pause_until:
                    t_a = max(best_bid + q_tick, best_ask)
                    target_ask = min(0.99, math.ceil(t_a / q_tick) * q_tick)
                    ask_qty = min((boost_qty if sig_bn_500 <= -1.8 * maker_entry_sig else base_qty) * qty_scale, max_pos + pos)
                    want_ask = (ask_qty >= 5.0) and (0.02 <= target_ask <= 0.99)
                    next_ask_entry = True

        if not bid_pending:
            if not want_bid:
                if bid_alive:
                    hbt.cancel(asset_no, active_bid_oid, False)
            else:
                if bid_alive:
                    if abs(active_bid_px - target_bid) >= deadband:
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
                    if abs(active_ask_px - target_ask) >= deadband:
                        hbt.cancel(asset_no, active_ask_oid, False)
                else:
                    oid = next_oid
                    next_oid += 1
                    hbt.submit_sell_order(asset_no, oid, target_ask, ask_qty, GTX, LIMIT, False)
                    ask_submit_ts = now
                    ask_is_entry = next_ask_entry

    _cancel_all(hbt, asset_no)
    sv = hbt.state_values(asset_no)

    ioc_filled_cnt = 0
    ov2 = hbt.orders(asset_no).values()
    while ov2.has_next():
        o = ov2.get()
        if o.order_id >= ioc_oid_min and (o.qty - o.leaves_qty) > 1e-6:
            ioc_filled_cnt += 1

    return (
        sv.position,
        sv.balance,
        sv.fee,
        sv.num_trades,
        sv.trading_volume,
        sv.trading_value,
        max_abs_pos,
        taker_sent,
        ioc_filled_cnt,
    )


def _init_worker(io_sem) -> None:
    global _IO_SEM
    _IO_SEM = io_sem
    warnings.filterwarnings("ignore", category=RuntimeWarning)
    sys.path.insert(0, str(ROOT / "scripts"))


def _step_log_ret(px: np.ndarray) -> np.ndarray:
    r = np.zeros_like(px)
    valid = (px[1:] > 1.0) & (px[:-1] > 1.0)
    r[1:] = np.where(valid, np.log(np.maximum(px[1:], 1.0) / np.maximum(px[:-1], 1.0)), 0.0)
    return r


def _load_binance_day_50ms(day: str, day_start_ms: int, day_end_ms: int) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """统一读取 tickid.link (10-22..11-20) 或 data.binance.vision (05-22..10-21)，返回 (exch_ts_ms, px, signed_usd, abs_usd) 对齐到 50ms。"""
    p_tick = DATA_DIR / "binance_spot" / "trades" / "BTCUSDT" / f"{day}_BTCUSDT.csv.gz"
    p_vis = DATA_DIR / "binance_vision" / "aggTrades" / "BTCUSDT" / f"{day}_BTCUSDT.zip"

    if p_tick.exists():
        df = pl.read_csv(p_tick, columns=["timestamp", "side", "price", "amount"])
        ts_raw = df["timestamp"].to_numpy()
        ts_ms = ts_raw // 1000 if (len(ts_raw) and ts_raw[0] > 10**14) else ts_raw
        px = df["price"].to_numpy().astype(np.float64)
        amt = df["amount"].to_numpy().astype(np.float64)
        sgn = np.where(df["side"].to_numpy() == "buy", 1.0, -1.0)
        del df
    elif p_vis.exists():
        with zipfile.ZipFile(p_vis) as zf:
            cname = zf.namelist()[0]
            df = pl.read_csv(zf.open(cname), has_header=False, columns=[1, 2, 5, 6])
        # columns=[1,2,5,6] -> series 0: price, 1: qty, 2: timestamp_us, 3: is_buyer_maker
        px = df.to_series(0).to_numpy().astype(np.float64)
        amt = df.to_series(1).to_numpy().astype(np.float64)
        ts_raw = df.to_series(2).to_numpy().astype(np.int64)
        ts_ms = ts_raw // 1000 if (len(ts_raw) and ts_raw[0] > 10**14) else ts_raw
        is_bm = df.to_series(3).to_numpy()
        sgn = np.where(is_bm, -1.0, 1.0)  # is_buyer_maker=True => sell taker (-1)
        del df
    else:
        raise FileNotFoundError(f"Missing Binance trades for {day}")

    order = np.argsort(ts_ms, kind="mergesort")
    ts_ms = ts_ms[order]
    px = px[order]
    signed_usd = (sgn * px * amt)[order]
    abs_usd = (px * amt)[order]
    cs_s = np.concatenate(([0.0], np.cumsum(signed_usd)))
    cs_a = np.concatenate(([0.0], np.cumsum(abs_usd)))

    grid_ms = np.arange(day_start_ms, day_end_ms + 50, 50, dtype=np.int64)

    def _project(delay_ms: int) -> tuple[np.ndarray, np.ndarray]:
        arr_ms = ts_ms + delay_ms
        idx = np.searchsorted(arr_ms, grid_ms, side="right") - 1
        g_px = np.where(idx >= 0, px[np.maximum(idx, 0)], 0.0)
        ip = np.searchsorted(arr_ms, grid_ms - 500, side="right")
        ic = np.maximum(idx + 1, 0)
        num = cs_s[ic] - cs_s[ip]
        den = cs_a[ic] - cs_a[ip]
        g_imb = np.divide(num, den, out=np.zeros_like(num), where=den > 1e-6)
        return g_px, g_imb

    px_104, imb_104 = _project(104)
    px_15, imb_15 = _project(15)
    del ts_ms, px, signed_usd, abs_usd, cs_s, cs_a
    return grid_ms * 1_000_000, (px_104, imb_104), (px_15, imb_15)


def _load_deribit_api_50ms(day: str, day_start_ms: int, day_end_ms: int) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    p_db = DATA_DIR / "deribit_api" / "trades" / "BTC-PERPETUAL" / f"{day}_BTC-PERPETUAL.parquet"
    grid_ms = np.arange(day_start_ms, day_end_ms + 50, 50, dtype=np.int64)
    if not p_db.exists():
        z = np.zeros(len(grid_ms), dtype=np.float64)
        return z, z, z
    df = pl.read_parquet(p_db)
    arr_ms = df["timestamp_ms"].to_numpy().astype(np.int64) + 7  # London LD4 -> Dublin +7ms
    px = df["price"].to_numpy().astype(np.float64)
    idx_px = df["index_price"].to_numpy().astype(np.float64)
    amt = df["amount_usd"].to_numpy().astype(np.float64)
    sgn = df["side"].to_numpy().astype(np.float64)
    del df

    order = np.argsort(arr_ms, kind="mergesort")
    arr_ms = arr_ms[order]
    px = px[order]
    idx_px = idx_px[order]
    signed_usd = (sgn * amt)[order]
    abs_usd = amt[order]

    idx = np.searchsorted(arr_ms, grid_ms, side="right") - 1
    g_px = np.where(idx >= 0, px[np.maximum(idx, 0)], 0.0)
    g_idx_px = np.where(idx >= 0, idx_px[np.maximum(idx, 0)], 0.0)
    cs_s = np.concatenate(([0.0], np.cumsum(signed_usd)))
    cs_a = np.concatenate(([0.0], np.cumsum(abs_usd)))
    ip = np.searchsorted(arr_ms, grid_ms - 500, side="right")
    ic = np.maximum(idx + 1, 0)
    num = cs_s[ic] - cs_s[ip]
    den = cs_a[ic] - cs_a[ip]
    g_imb = np.divide(num, den, out=np.zeros_like(num), where=den > 1e-6)
    return g_px, g_idx_px, g_imb


def _process_one_day(day: str) -> tuple[str, str, int]:
    global _WORKER_READY
    cache_path = CACHE_DIR / f"m6_{day}.parquet"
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

            day_start_ms = int(pl.Series([f"{day} 00:00:00"]).str.to_datetime("%Y-%m-%d %H:%M:%S").dt.epoch("ms")[0])
            day_end_ms = day_start_ms + 86_400_000
            grid_ns, (bn104_px, bn104_imb), (bn15_px, bn15_imb) = _load_binance_day_50ms(day, day_start_ms, day_end_ms)
            db_px, db_idx_px, db_imb = _load_deribit_api_50ms(day, day_start_ms, day_end_ms)
            gc.collect()
    else:
        from hftbacktest import polymarket_to_hbt

        day_start_ms = int(pl.Series([f"{day} 00:00:00"]).str.to_datetime("%Y-%m-%d %H:%M:%S").dt.epoch("ms")[0])
        day_end_ms = day_start_ms + 86_400_000
        grid_ns, (bn104_px, bn104_imb), (bn15_px, bn15_imb) = _load_binance_day_50ms(day, day_start_ms, day_end_ms)
        db_px, db_idx_px, db_imb = _load_deribit_api_50ms(day, day_start_ms, day_end_ms)

    has_db = np.max(db_px) > 1.0
    if has_db:
        r_blend = 0.35 * _step_log_ret(db_px) + 0.65 * _step_log_ret(bn104_px)
        blend_px = 100000.0 * np.exp(np.cumsum(r_blend))
        blend_imb = 0.35 * db_imb + 0.65 * bn104_imb
        db_use_px, db_use_imb = db_px, db_imb
    else:
        blend_px, blend_imb = bn104_px, bn104_imb
        db_use_px, db_use_imb = bn104_px, bn104_imb

    feeds = {
        "bn104": (bn104_px, bn104_imb),
        "bn15": (bn15_px, bn15_imb),
        "db7": (db_use_px, db_use_imb),
        "db_blend": (blend_px, blend_imb),
    }

    # 7 组核心方案（全员 P3_Hybrid_MM_Pro 冻结参数、Dublin Rust、最严 risk_adverse、0% 返佣）
    # (config_name, feed_key, hold_ms, cb_soft, cb_hard)
    specs = [
        ("C1_Bn104_Hold180", "bn104", 180.0, 0.0, 0.0),
        ("C2_Bn104_Nex0", "bn104", 0.0, 0.0, 0.0),
        ("C3_DbTr7_Hold180", "db7", 180.0, 0.0, 0.0),
        ("C4_DbTr7_Nex0", "db7", 0.0, 0.0, 0.0),
        ("C5_DbTrIdxBn_Hold180", "db_blend", 180.0, 0.0, 0.0),
        ("C6_S6Proxy15_Hold180", "bn15", 180.0, 0.0, 0.0),
        ("C7_S6Proxy15_Hold180_V4CB", "bn15", 180.0, 15.0, 25.0),
    ]

    month = day[:7]
    entry_ns = int(26.0 * 1_000_000)  # 1ms Rust compute + 25ms Dublin->London Maker
    resp_ns = int(25.0 * 1_000_000)
    poly_extra_ns = int(8.0 * 1_000_000)  # +8ms London->Dublin WS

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
            ws_ns = ws * 1_000_000_000
            we_ns = we * 1_000_000_000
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
                ev["local_ts"] += poly_extra_ns
            except Exception:
                continue

            mkts_ok += 1
            i0 = max(0, int(np.searchsorted(grid_ns, ws_ns - 60_000_000_000)) - 1)
            i1 = min(len(grid_ns), int(np.searchsorted(grid_ns, we_ns + 10_000_000_000)) + 1)
            g_win = grid_ns[i0:i1]

            for cname, fkey, hold_ms, cbs, cbh in specs:
                fpx, fimb = feeds[fkey]
                asset = (
                    BacktestAssetPoly()
                    .data(ev)
                    .constant_order_latency(entry_ns, resp_ns)
                    .binary_fee_model(0.0, 0.05)
                )
                hbt = ROIVectorMarketDepthBacktest([asset])

                def _call():
                    return _run_v4_6m_numba(
                        hbt, 3,
                        0.0018, 0.0032, 0.0075, 700_000_000,
                        1.15, 0.45, 0.65,
                        0.0075, 450_000_000,
                        0.0105, 0.0065, 1_200_000_000,
                        0.018, 0.030, 0.025,
                        20.0, 35.0, 80.0,
                        ws_ns, we_ns,
                        75_000_000_000, 20_000_000_000,
                        0.009, 50_000_000,
                        0.12, 0.88,
                        0.05, int(hold_ms * 1_000_000),
                        cbs, cbh,
                        g_win, fpx[i0:i1], fimb[i0:i1], 0.00028,
                    )

                if (not _WORKER_READY) and (_IO_SEM is not None):
                    with _IO_SEM:
                        res = _call()
                    _WORKER_READY = True
                else:
                    res = _call()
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

        if zf_tr:
            zf_tr.close()

    if rows:
        pl.DataFrame(rows).write_parquet(cache_path)
    del grid_ns, feeds, rows
    gc.collect()
    return (day, str(cache_path), mkts_ok)


def summarize(df: pl.DataFrame) -> None:
    pl.Config.set_tbl_cols(22)
    pl.Config.set_tbl_rows(80)
    pl.Config.set_tbl_width_chars(280)

    print("\n==================== 6-MONTH (183 DAYS) FULL UNSAMPLED SUMMARY ====================")
    out = []
    for (cname,), g in df.group_by(["config"]):
        g = g.sort("start_epoch")
        mp = g["net_pnl"].to_numpy()
        mc = np.cumsum(mp)
        mpk = np.maximum.accumulate(np.concatenate(([0.0], mc)))[1:]
        mdd = float(np.max(mpk - mc)) if len(mc) else 0.0
        dg = g.group_by("date").agg(pl.col("net_pnl").sum().alias("dp")).sort("date")
        dp = dg["dp"].to_numpy()
        dc = np.cumsum(dp)
        dpk = np.maximum.accumulate(np.concatenate(([0.0], dc)))[1:]
        d_mdd = float(np.max(dpk - dc)) if len(dc) else 0.0
        sd = float(np.std(dp, ddof=1)) if len(dp) > 1 else 0.0
        sh = float(np.mean(dp)) / sd * np.sqrt(365.0) if sd > 1e-9 else 0.0
        tot = float(mp.sum())
        vol = float(g["vol_usd"].sum())
        tsent = int(g["taker_sent"].sum())
        iok = int(g["ioc_filled"].sum())
        out.append(
            {
                "config": cname,
                "days": len(dp),
                "mkts": len(g),
                "gross": round(float(g["gross_pnl"].sum()), 1),
                "fee": round(float(g["fee"].sum()), 1),
                "net_6m": round(tot, 1),
                "avg_mo": round(tot / (len(dp) / 30.0), 1),
                "bps": round(tot / max(vol, 1.0) * 10000.0, 1),
                "dSharpe": round(sh, 2),
                "mktMDD": round(mdd, 1),
                "dayMDD": round(d_mdd, 1),
                "PnL_mMDD": round(tot / mdd, 1) if mdd > 1e-6 else 999.0,
                "dayWin": round(float(np.mean(dp > 0)), 3),
                "worst_d": round(float(np.min(dp)), 1),
                "worst_m": round(float(np.min(mp)), 1),
                "vol_M": round(vol / 1e6, 2),
                "ioc_hit%": round(iok / max(tsent, 1) * 100.0, 1) if tsent else 0.0,
                "end_q": round(float(g["pos_end"].abs().mean()), 2),
            }
        )
    print(pl.DataFrame(out).sort("config"))

    print("\n==================== MONTH-BY-MONTH BREAKDOWN (MAY ~ NOV 2026) ====================")
    m_rows = []
    for (cname, mo), g in df.group_by(["config", "month"]):
        if cname not in ("C1_Bn104_Hold180", "C3_DbTr7_Hold180", "C5_DbTrIdxBn_Hold180", "C6_S6Proxy15_Hold180", "C7_S6Proxy15_Hold180_V4CB"):
            continue
        g = g.sort("start_epoch")
        mp = g["net_pnl"].to_numpy()
        mc = np.cumsum(mp)
        mdd = float(np.max(np.maximum.accumulate(np.concatenate(([0.0], mc)))[1:] - mc)) if len(mc) else 0.0
        dg = g.group_by("date").agg(pl.col("net_pnl").sum().alias("dp"))
        dp = dg["dp"].to_numpy()
        tot = float(mp.sum())
        vol = float(g["vol_usd"].sum())
        m_rows.append(
            {
                "config": cname,
                "month": mo,
                "days": len(dp),
                "mkts": len(g),
                "net_pnl": round(tot, 1),
                "bps": round(tot / max(vol, 1.0) * 10000.0, 1),
                "mktMDD": round(mdd, 1),
                "dayWin": round(float(np.mean(dp > 0)), 3),
                "vol_k": round(vol / 1000.0, 1),
                "ioc_hit%": round(int(g["ioc_filled"].sum()) / max(int(g["taker_sent"].sum()), 1) * 100.0, 1),
            }
        )
    print(pl.DataFrame(m_rows).sort(["config", "month"]))


def main() -> None:
    t0 = time.time()
    days = [(date(2026, 5, 22) + timedelta(days=i)).strftime("%Y-%m-%d") for i in range(183)]
    workers = 12
    print(f"Starting 6-MONTH (183 DAYS) 100% FULL UNSAMPLED BACKTEST ({workers} workers, IO Sem=3)...", flush=True)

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
                if i % 15 == 0 or i == len(days):
                    print(
                        f"  Progress {i}/{len(days)} days | markets={tot_mkts:,} | elapsed={(time.time()-t0)/60:.1f}m",
                        flush=True,
                    )

    df = pl.concat([pl.read_parquet(f) for f in sorted(files)]).sort(["start_epoch", "config"])
    out_path = OUT_DIR / "v4_6month_btc15m_full183d.parquet"
    df.write_parquet(out_path)
    print(f"Saved {len(df):,} rows ({tot_mkts:,} markets) to {out_path} in {(time.time()-t0)/60:.1f} min", flush=True)
    summarize(df)


if __name__ == "__main__":
    main()
