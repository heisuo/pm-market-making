"""
V4.2 实盘微结构修复全量消融实验（38 天真实 Deribit L1, 爱尔兰 +24ms, 180ms Hold, 50% L1 竞争, 真实有限 L2 深度, 5/8/15 微仓）

核心验证：
1. 加入真实 Polygon 2.0s 买单链上结算锁定期后，原版 V4.1 真实收益如何变化？
2. 逐项验证 3 个针对实盘尸检根因的改进：
   - A: 强信号 FAK 智能让价缓冲（+1c / +2c，但保证扣让价与费率后净优势仍 >= 0.85c）
   - B: 收紧止盈目标（tp_dyn: 1.8c -> 0.9c，顺风不触发 700ms 禁卖自撤）
   - C: 持仓超时 / 反转止损 FAK 出场（杜绝 108s 被动抗单）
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
def _avail_ask_up_to(depth, limit_px: float) -> float:
    ts = depth.tick_size
    if ts <= 0.0:
        return 0.0
    max_tick = int(math.floor(limit_px / ts + 1e-6))
    best_t = depth.best_ask_tick
    if best_t <= 0 or best_t > max_tick:
        return 0.0
    total = 0.0
    hi = min(max_tick, best_t + 10)
    for tk in range(best_t, hi + 1):
        q = depth.ask_qty_at_tick(tk)
        if q > 0.0:
            total += q
    return total


@njit
def _avail_bid_down_to(depth, limit_px: float) -> float:
    ts = depth.tick_size
    if ts <= 0.0:
        return 0.0
    min_tick = int(math.ceil(limit_px / ts - 1e-6))
    best_t = depth.best_bid_tick
    if best_t <= 0 or best_t < min_tick:
        return 0.0
    total = 0.0
    lo = max(min_tick, best_t - 10)
    for tk in range(best_t, lo - 1, -1):
        q = depth.bid_qty_at_tick(tk)
        if q > 0.0:
            total += q
    return total


@njit
def _run_v42_numba(
    hbt,
    window_start_ns: int,
    window_end_ns: int,
    taker_extra_hold_ns: int,
    bn_ts_ns: np.ndarray,
    bn_px: np.ndarray,
    bn_imb: np.ndarray,
    eff_sig_arr: np.ndarray,
    settle_lock_ns: int,      # 0 = 理想回测; 2_000_000_000 = 真实 Polygon 2s 结算锁定期
    max_fak_slip_c: int,      # 0 = 原版无让价; 1 = 强信号最多让 +1c; 2 = 最多让 +2c
    tp_base: float,           # 0.018 = 原版; 0.009 = 收紧止盈
    no_tp_shield_ban: bool,   # True = 持仓止盈单不被防毒盾 700ms 禁卖锁死
    max_hold_ns: int,         # 0 = 关闭超时出场; >0 = 持仓超过该时长主动 FAK 平仓
    stop_loss_c: float,       # 0.0 = 关闭反转止损; >0 = 浮亏 >= stop_loss_c 且外盘反转时 FAK 止损
):
    asset_no = 0
    if not init_orderbook(hbt, asset_no, 200000):
        return (0.0, 0.0, 0.0, 0, 0.0, 0.0, 0, 0, 0)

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
    pend_ioc_is_unwind = False

    eaten_ask_tick = -1
    eaten_ask_ts = 0
    eaten_ask_qty = 0.0
    eaten_bid_tick = -1
    eaten_bid_ts = 0
    eaten_bid_qty = 0.0

    # 真实持仓入场时间 & 入场均价 & 结算锁定到期时间
    prev_pos = 0.0
    pos_open_ts = 0
    pos_entry_px = 0.5
    settle_until = 0
    stop_exits = 0

    taker_sent = 0
    ioc_oid_min = 1000000
    next_ioc_oid = ioc_oid_min

    step_ns = 50_000_000
    cooldown_ns = 700_000_000
    maker_entry_ttl_ns = 450_000_000
    snipe_cooldown_ns = 1_200_000_000
    gamma_cutoff_ns = 75_000_000_000
    hard_unwind_ns = 20_000_000_000

    # 严格对齐实盘微仓 5 / 8 / 15 + DynL1_50% + Max3c + 50% L1 竞争
    base_qty = 5.0
    boost_qty = 8.0
    max_pos = 15.0
    dyn_l1_frac = 0.50
    take_share_cap = 0.50
    max_spread_open = 0.03
    cb_soft_th = 4.0
    cb_hard_th = 6.0

    while True:
        cur_t = hbt.current_timestamp
        if pend_ioc_active and pend_ioc_release_ts > cur_t and (pend_ioc_release_ts - cur_t) < step_ns:
            dt = pend_ioc_release_ts - cur_t
        else:
            dt = step_ns

        if hbt.elapse(dt) != 0:
            break
        now = hbt.current_timestamp

        depth = hbt.depth(asset_no)
        best_bid = depth.best_bid
        best_ask = depth.best_ask

        if pend_ioc_active and now >= pend_ioc_release_ts:
            pend_ioc_active = False
            if not (math.isnan(best_bid) or math.isnan(best_ask) or best_bid <= 0.0 or best_ask <= best_bid):
                cap_frac = 1.0 if pend_ioc_is_unwind else take_share_cap
                if pend_ioc_side == 1:
                    avail = _avail_ask_up_to(depth, pend_ioc_px)
                    cur_atick = depth.best_ask_tick
                    if cur_atick == eaten_ask_tick and (now - eaten_ask_ts) < 1_500_000_000:
                        avail = max(0.0, avail - eaten_ask_qty)
                    else:
                        eaten_ask_qty = 0.0
                    exec_q = min(pend_ioc_qty, math.floor(avail * cap_frac))
                    taker_sent += 1
                    if exec_q >= 1.0:
                        oid = next_ioc_oid
                        next_ioc_oid += 1
                        hbt.submit_buy_order(asset_no, oid, pend_ioc_px, exec_q, IOC, LIMIT, False)
                        eaten_ask_tick = cur_atick
                        eaten_ask_ts = now
                        eaten_ask_qty += exec_q
                else:
                    avail = _avail_bid_down_to(depth, pend_ioc_px)
                    cur_btick = depth.best_bid_tick
                    if cur_btick == eaten_bid_tick and (now - eaten_bid_ts) < 1_500_000_000:
                        avail = max(0.0, avail - eaten_bid_qty)
                    else:
                        eaten_bid_qty = 0.0
                    exec_q = min(pend_ioc_qty, math.floor(avail * cap_frac))
                    taker_sent += 1
                    if exec_q >= 1.0:
                        oid = next_ioc_oid
                        next_ioc_oid += 1
                        hbt.submit_sell_order(asset_no, oid, pend_ioc_px, exec_q, IOC, LIMIT, False)
                        eaten_bid_tick = cur_btick
                        eaten_bid_ts = now
                        eaten_bid_qty += exec_q

        if now < window_start_ns + 3_000_000_000:
            continue
        if now >= window_end_ns - 2_000_000_000:
            _cancel_all(hbt, asset_no)
            pend_ioc_active = False
            break

        if math.isnan(best_bid) or math.isnan(best_ask) or best_bid <= 0.0 or best_ask <= best_bid:
            continue

        bq1 = depth.bid_qty_at_tick(depth.best_bid_tick)
        aq1 = depth.ask_qty_at_tick(depth.best_ask_tick)
        spread = best_ask - best_bid
        mid = 0.5 * (best_bid + best_ask)
        pos = hbt.position(asset_no)

        # 检测开仓/加仓变化，记录真实入场价、入场时间与 Polygon 结算锁定期
        if abs(pos) > abs(prev_pos) + 0.5:
            if abs(prev_pos) < 0.5:
                pos_open_ts = now
                pos_entry_px = best_ask if pos > 0.0 else best_bid
            if settle_lock_ns > 0:
                settle_until = now + settle_lock_ns
        elif abs(pos) < 0.5:
            pos_open_ts = 0
            settle_until = 0
        prev_pos = pos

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

        # 1. 最后 20s 硬平仓
        if rem_ns <= hard_unwind_ns:
            _cancel_all(hbt, asset_no)
            if abs(pos) >= 1.0 and now >= settle_until and (not pend_ioc_active) and (now - last_snipe_ts >= 500_000_000):
                slip = 0.03 if rem_ns <= 5_000_000_000 else 0.01
                pend_ioc_active = True
                pend_ioc_release_ts = now + taker_extra_hold_ns
                pend_ioc_is_unwind = True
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

        # 读取活跃挂单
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
                # 若 no_tp_shield_ban=True 且是止盈单，仅当当前挂价 < fair 时撤单上移，不加 700ms 禁卖
                if (not no_tp_shield_ban) or ask_is_entry or (active_ask_px < fair - 0.005):
                    hbt.cancel(asset_no, active_ask_oid, False)
                    ask_alive = False
                    ask_pending = True
        if bid_danger:
            bid_pause_until = now + cooldown_ns
            if bid_alive:
                if (not no_tp_shield_ban) or bid_is_entry or (active_bid_px > fair + 0.005):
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

        # 2b. 新增：超时 / 反转止损 FAK 主动平仓（必须在结算锁定期之后！）
        if abs(pos) >= 1.0 and now >= settle_until and (not pend_ioc_active) and (now - last_snipe_ts >= 500_000_000):
            held_ns = (now - pos_open_ts) if pos_open_ts > 0 else 0
            unreal_loss = (pos_entry_px - best_bid) if pos > 0.0 else (best_ask - pos_entry_px)
            reversing = (sig_bn_500 < -0.004) if pos > 0.0 else (sig_bn_500 > 0.004)
            trig_time = (max_hold_ns > 0) and (held_ns >= max_hold_ns)
            trig_stop = (stop_loss_c > 0.0) and (unreal_loss >= stop_loss_c) and reversing
            if trig_time or trig_stop:
                _cancel_all(hbt, asset_no)
                pend_ioc_active = True
                pend_ioc_release_ts = now + taker_extra_hold_ns
                pend_ioc_is_unwind = True
                if pos > 0.0:
                    pend_ioc_side = -1
                    pend_ioc_px = max(0.01, best_bid - 0.01)
                    pend_ioc_qty = pos
                else:
                    pend_ioc_side = 1
                    pend_ioc_px = min(0.99, best_ask + 0.01)
                    pend_ioc_qty = -pos
                last_snipe_ts = now
                stop_exits += 1
                continue

        # 3. 强信号 FAK 吃单
        cur_fee = hbt.state_values(asset_no).fee
        cb_hard = cur_fee >= cb_hard_th
        cb_soft = cur_fee >= cb_soft_th
        eff_cd = 4_000_000_000 if cb_soft else snipe_cooldown_ns
        q_scale = 0.5 if cb_soft else 1.0

        if (not cb_hard) and (not pend_ioc_active) and rem_ns > gamma_cutoff_ns and (0.12 <= mid <= 0.88):
            if now - last_snipe_ts >= eff_cd:
                fee_b = 0.05 * best_ask * (1.0 - best_ask)
                fee_s = 0.05 * best_bid * (1.0 - best_bid)
                b_edge = fair - best_ask - fee_b
                s_edge = best_bid - fair - fee_s
                b_reducing = pos < -0.5
                s_reducing = pos > 0.5
                b_th = 0.0065 * 0.60 if b_reducing else 0.0065
                s_th = 0.0065 * 0.60 if s_reducing else 0.0065
                b_spread_ok = b_reducing or (spread <= max_spread_open + 1e-9)
                s_spread_ok = s_reducing or (spread <= max_spread_open + 1e-9)
                # 减仓卖出现有持仓需等 Polygon 结算完毕
                b_settle_ok = (not b_reducing) or (now >= settle_until)
                s_settle_ok = (not s_reducing) or (now >= settle_until)

                f_side = 0
                f_px = 0.0
                f_qty = 0.0
                if (
                    sig_bn_500 >= 0.0105 and sig_bn_250 > 0.0 and sig_bn_1000 > 0.0
                    and cur_bn_imb > -0.15 and b_edge >= b_th and best_ask <= 0.88
                    and b_spread_ok and b_settle_ok
                ):
                    qty = (boost_qty if sig_bn_500 >= 0.0189 else base_qty) * q_scale
                    if dyn_l1_frac > 0.0 and aq1 > 0.0 and (not b_reducing):
                        qty = min(qty, math.floor(aq1 * dyn_l1_frac))
                    qty = min(qty, max_pos - pos)
                    if qty >= 5.0:
                        # 智能让价缓冲（仅当扣让价与费率后净优势仍 >= 0.85c）
                        lim_px = best_ask
                        if max_fak_slip_c > 0:
                            for sc in range(max_fak_slip_c, 0, -1):
                                cand = min(0.89, best_ask + sc * 0.01)
                                cand_fee = 0.05 * cand * (1.0 - cand)
                                if fair - cand - cand_fee >= 0.0085:
                                    lim_px = cand
                                    break
                        f_side, f_px, f_qty = 1, lim_px, qty
                elif (
                    sig_bn_500 <= -0.0105 and sig_bn_250 < 0.0 and sig_bn_1000 < 0.0
                    and cur_bn_imb < 0.15 and s_edge >= s_th and best_bid >= 0.12
                    and s_spread_ok and s_settle_ok
                ):
                    qty = (boost_qty if sig_bn_500 <= -0.0189 else base_qty) * q_scale
                    if dyn_l1_frac > 0.0 and bq1 > 0.0 and (not s_reducing):
                        qty = min(qty, math.floor(bq1 * dyn_l1_frac))
                    qty = min(qty, max_pos + pos)
                    if qty >= 5.0:
                        lim_px = best_bid
                        if max_fak_slip_c > 0:
                            for sc in range(max_fak_slip_c, 0, -1):
                                cand = max(0.11, best_bid - sc * 0.01)
                                cand_fee = 0.05 * cand * (1.0 - cand)
                                if cand - fair - cand_fee >= 0.0085:
                                    lim_px = cand
                                    break
                        f_side, f_px, f_qty = -1, lim_px, qty

                if f_side != 0:
                    pend_ioc_active = True
                    pend_ioc_release_ts = now + taker_extra_hold_ns
                    pend_ioc_side = f_side
                    pend_ioc_px = f_px
                    pend_ioc_qty = f_qty
                    pend_ioc_is_unwind = False
                    last_snipe_ts = now
                    continue

        # 4. 0% 费率动态止盈挂单（卖出平仓必须等 Polygon 结算完成）
        q_tick = 0.01
        bin_var_w = max(0.25, 4.0 * p_clip * (1.0 - p_clip))
        q_norm = max(-1.5, min(1.5, pos / max_pos))
        sgn = 1.0 if q_norm > 0.0 else (-1.0 if q_norm < 0.0 else 0.0)
        skew = bin_var_w * (0.030 * q_norm + 0.025 * sgn * (q_norm * q_norm))
        tp_dyn = tp_base * max(0.35, min(1.0, rem_sec / 240.0))

        want_bid = False
        want_ask = False
        target_bid = 0.0
        target_ask = 0.0
        bid_qty = base_qty
        ask_qty = base_qty
        next_bid_entry = False
        next_ask_entry = False

        if pos >= 5.0 and now >= settle_until:
            t_ask = (best_bid + q_tick) if sig_bn_500 < -0.004 else max(fair + tp_dyn - skew, best_bid + q_tick)
            target_ask = min(0.99, math.ceil(t_ask / q_tick) * q_tick)
            ask_qty = pos
            want_ask = (no_tp_shield_ban or (now >= ask_pause_until)) and (0.02 <= target_ask <= 0.99)
        if pos <= -5.0 and now >= settle_until:
            t_bid = (best_ask - q_tick) if sig_bn_500 > 0.004 else min(fair - tp_dyn - skew, best_ask - q_tick)
            target_bid = max(0.01, math.floor(t_bid / q_tick) * q_tick)
            bid_qty = -pos
            want_bid = (no_tp_shield_ban or (now >= bid_pause_until)) and (0.01 <= target_bid <= 0.98)

        # 5. 0% 费率中等信号进场
        if (not cb_hard) and rem_ns > gamma_cutoff_ns and (0.12 <= mid <= 0.88):
            if (not want_bid) and pos < max_pos - base_qty * 0.5 and pos >= -0.5:
                if sig_bn_500 >= 0.0075 and sig_bn_250 > 0.0 and cur_bn_imb > -0.10 and now >= bid_pause_until:
                    target_bid = max(0.01, math.floor(min(best_ask - q_tick, best_bid) / q_tick) * q_tick)
                    bid_qty = min(base_qty * q_scale, max_pos - pos)
                    if dyn_l1_frac > 0.0 and bq1 > 0.0:
                        bid_qty = min(bid_qty, math.floor(bq1 * dyn_l1_frac))
                    want_bid = (bid_qty >= 5.0) and (0.01 <= target_bid <= 0.98)
                    next_bid_entry = True
            if (not want_ask) and pos > -max_pos + base_qty * 0.5 and pos <= 0.5:
                if sig_bn_500 <= -0.0075 and sig_bn_250 < 0.0 and cur_bn_imb < 0.10 and now >= ask_pause_until:
                    target_ask = min(0.99, math.ceil(max(best_bid + q_tick, best_ask) / q_tick) * q_tick)
                    ask_qty = min(base_qty * q_scale, max_pos + pos)
                    if dyn_l1_frac > 0.0 and aq1 > 0.0:
                        ask_qty = min(ask_qty, math.floor(aq1 * dyn_l1_frac))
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

    return (sv.position, sv.balance, sv.fee, sv.num_trades, sv.trading_volume, sv.trading_value, taker_sent, ioc_ok, stop_exits)


def _init_worker(io_sem) -> None:
    global _IO_SEM
    _IO_SEM = io_sem
    warnings.filterwarnings("ignore", category=RuntimeWarning)
    sys.path.insert(0, str(ROOT / "scripts"))


def _process_day(day: str) -> list[dict]:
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
        db_px, db_imb = load_venue_50ms_grid(p_db, "book_ticker", 24.0, day_start_ms, day_end_ms)
        sig_arr = _compute_causal_eff_sigma_50ms(db_px)
        return grid_ns, db_px, db_imb, sig_arr

    if _IO_SEM is not None:
        with _IO_SEM:
            from hftbacktest import polymarket_to_hbt
            grid_ns, db_px, db_imb, sig_arr = _load()
    else:
        from hftbacktest import polymarket_to_hbt
        grid_ns, db_px, db_imb, sig_arr = _load()

    if np.max(db_px) <= 1.0:
        return []

    # (name, settle_lock_ns, max_fak_slip_c, tp_base, no_tp_shield_ban, max_hold_ns, stop_loss_c)
    variants = [
        ("0_V41_Ideal_0sSettle",       0,             0, 0.018, False, 0,              0.0),
        ("1_V41_Real_2sSettle",        2_000_000_000, 0, 0.018, False, 0,              0.0),
        ("2_A_Slip1c_2sSettle",        2_000_000_000, 1, 0.018, False, 0,              0.0),
        ("3_A2_Slip2c_2sSettle",       2_000_000_000, 2, 0.018, False, 0,              0.0),
        ("4_B_TightTP09_NoBan",        2_000_000_000, 0, 0.009, True,  0,              0.0),
        ("5_C_Hold25s_Stop4c",         2_000_000_000, 0, 0.018, False, 25_000_000_000, 0.04),
        ("6_AB_Slip1c_TightTP",        2_000_000_000, 1, 0.009, True,  0,              0.0),
        ("7_ABC_Slip1c_TP09_Stop",     2_000_000_000, 1, 0.009, True,  25_000_000_000, 0.04),
        ("8_A2BC_Slip2c_TP09_Stop",    2_000_000_000, 2, 0.009, True,  25_000_000_000, 0.04),
        ("9_A2B_Slip2c_TP09_NoStop",   2_000_000_000, 2, 0.009, True,  0,              0.0),
    ]

    entry_ns, resp_ns, poly_extra = 26_000_000, 25_000_000, 14_000_000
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
                ev = polymarket_to_hbt(l2_df, tr_df, settle_price=settle)
                if len(ev) < 20:
                    continue
                ev["local_ts"] += poly_extra
            except Exception:
                continue

            i0 = max(0, int(np.searchsorted(grid_ns, ws_ns - 60_000_000_000)) - 1)
            i1 = min(len(grid_ns), int(np.searchsorted(grid_ns, we_ns + 10_000_000_000)) + 1)
            g_win = grid_ns[i0:i1]
            p_win = db_px[i0:i1]
            imb_win = db_imb[i0:i1]
            sig_win = sig_arr[i0:i1]

            for vname, s_lock, slip_c, tp_b, no_ban, m_hold, sl_c in variants:
                asset = (
                    BacktestAssetPoly()
                    .data(ev)
                    .constant_order_latency(entry_ns, resp_ns)
                    .binary_fee_model(0.0, 0.05)
                )
                hbt = ROIVectorMarketDepthBacktest([asset])
                if (not _WORKER_READY) and (_IO_SEM is not None):
                    with _IO_SEM:
                        pos, bal, fee, ntr, tvol, tval, t_sent, ioc_ok, st_ex = _run_v42_numba(
                            hbt, ws_ns, we_ns, hold_ns, g_win, p_win, imb_win, sig_win,
                            s_lock, slip_c, tp_b, no_ban, m_hold, sl_c,
                        )
                    _WORKER_READY = True
                else:
                    pos, bal, fee, ntr, tvol, tval, t_sent, ioc_ok, st_ex = _run_v42_numba(
                        hbt, ws_ns, we_ns, hold_ns, g_win, p_win, imb_win, sig_win,
                        s_lock, slip_c, tp_b, no_ban, m_hold, sl_c,
                    )
                hbt.close()
                net_pnl = bal + pos * settle - fee
                rows.append({
                    "variant": vname,
                    "date": day,
                    "start_epoch": ws,
                    "net_pnl": float(net_pnl),
                    "fee": float(fee),
                    "vol_usd": float(tval),
                    "fills": int(ntr),
                    "taker_sent": int(t_sent),
                    "ioc_filled": int(ioc_ok),
                    "stop_exits": int(st_ex),
                    "pos_end": float(pos),
                })

    del db_px, db_imb, sig_arr, grid_ns
    gc.collect()
    return rows


def main():
    t0 = time.time()
    d0, d1 = date(2026, 10, 13), date(2026, 11, 19)
    days = []
    cur = d0
    while cur <= d1:
        days.append(cur.strftime("%Y-%m-%d"))
        cur += timedelta(days=1)

    n_workers = min(4, os.cpu_count() or 4)
    print(f"Running V4.2 execution ablation across {len(days)} days ({n_workers} workers)...")
    mgr = mp.Manager()
    io_sem = mgr.Semaphore(1)
    all_rows = []
    with ProcessPoolExecutor(max_workers=n_workers, initializer=_init_worker, initargs=(io_sem,)) as ex:
        futs = {ex.submit(_process_day, d): d for d in days}
        done = 0
        for fut in as_completed(futs):
            done += 1
            res = fut.result()
            all_rows.extend(res)
            if done % 10 == 0 or done == len(days):
                print(f"  completed {done}/{len(days)} days ({len(all_rows)} rows, {time.time()-t0:.1f}s)")

    df = pl.DataFrame(all_rows)
    out_p = OUT_DIR / "ablate_live_exec_v42_deribit38d.parquet"
    df.write_parquet(out_p)
    print(f"\nSaved {out_p} ({len(df)} rows) in {time.time()-t0:.1f}s\n")

    pdf = df.to_pandas()
    print(f"{'Variant':28s} | {'Mkts':>4s} | {'Net PnL':>9s} | {'Fee':>7s} | {'Vol USD':>9s} | {'bps':>7s} | {'MDD':>7s} | {'WorstMkt':>8s} | {'IOC Fill%':>9s} | {'Stops':>5s} | {'WinD%':>6s} | {'SR':>5s}")
    print("-" * 132)
    for vname, g in pdf.groupby("variant"):
        g = g.sort_values("start_epoch")
        net = g["net_pnl"].sum()
        fee = g["fee"].sum()
        vol = g["vol_usd"].sum()
        bps = net / max(vol, 1.0) * 10000
        eq = g["net_pnl"].cumsum()
        mdd = (eq.cummax() - eq).max()
        worst = g["net_pnl"].min()
        ts = g["taker_sent"].sum()
        ifill = g["ioc_filled"].sum()
        fr = ifill / max(ts, 1) * 100
        stops = g["stop_exits"].sum()
        daily = g.groupby("date")["net_pnl"].sum()
        wind = (daily > 0).mean() * 100
        sr = daily.mean() / daily.std() * np.sqrt(365) if len(daily) > 1 and daily.std() > 0 else 0
        print(f"{vname:28s} | {len(g):4d} | {net:+9.2f} | {fee:7.2f} | {vol:9.0f} | {bps:+7.1f} | {mdd:7.2f} | {worst:+8.2f} | {fr:8.1f}% | {stops:5d} | {wind:5.1f}% | {sr:5.2f}")


if __name__ == "__main__":
    main()
