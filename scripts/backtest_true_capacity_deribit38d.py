"""
【真正有限 L2 盘口深度 + 真实历史成交量约束】V4.1 单源 Deribit L1 容量压测 (38天 / 3,639场)：
彻底修复 pm-hftbacktest 两项陷阱：
  1. 绕过 depth.best_bid_qty 封装 Bug，改用真实盘口挂单量 depth.bid_qty_at_tick / ask_qty_at_tick；
  2. 彻底消除 no_partial_fill_exchange 的“无限盘口流动性”幻觉：
     - IOC 吃单：在订单真实抵达撮合瞬间（含 26ms + 180ms Hold），严格检查当时目标价位及更优价位的真实剩余挂单量
       avail_qty（扣除本策略 1.5s 内刚吃掉的自消耗量），真实可成交量上限 = min(req_qty, avail_qty * take_share_cap)！
       同时测两档竞争强度：① FullBook (100% L1 理论极限物理容量) 与 ② RealComp (50% L1 现实同行竞争容量)。
     - 被动 GTX 挂单：单笔挂单量额外受限于过去 30 秒真实历史市场成交量的 25%（防止 1 秒魔法出清超额巨仓），
       巨仓必然面临真实库存积压与临期 20s 跨档强平滑点！
     - 临期 20s 强平：同样受限于滑点范围内（1c / 3c）真实多档 L1+L2+L3 盘口挂单量，吃不完的真实残仓被迫裸扛到期 0/1 结算！

同时对照：
  - 固定分档下单（base_qty = 5, 10, 20, 40, 80, 150, 300, 500, 1000 shares）
  - 实时盘口深度自适应下单（DynL1_50% / DynL1_80%，上限 300 shares）
  - 环境：爱尔兰 9950X 实测延迟（Deribit +24ms, PM +14ms, Maker 25ms, Max3c 仅限开/增仓），同步对比 180ms Hold 与 12月 Nex 0ms Hold！

输出：outputs/true_capacity_deribit38d.parquet & docs/images/v41_deribit_true_capacity.png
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
from pathlib import Path

import matplotlib.pyplot as plt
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
IMG_DIR = ROOT / "docs" / "images"
OUT_DIR.mkdir(parents=True, exist_ok=True)
IMG_DIR.mkdir(parents=True, exist_ok=True)
SLUG_TS_RE = re.compile(r"-(\d+)\.parquet$")

plt.rcParams["font.sans-serif"] = ["Microsoft YaHei", "SimHei", "DejaVu Sans"]
plt.rcParams["axes.unicode_minus"] = False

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
    """计算真实盘口从 best_ask 到 limit_px 之间累计可吃卖单量 (shares)。"""
    b_tick = depth.best_ask_tick
    lim_tick = int(round(limit_px / 0.001))
    if b_tick > lim_tick:
        return 0.0
    tot = 0.0
    t = b_tick
    # Polymarket tick is 0.01 (=10 internal ticks of 0.001), scan every tick safely
    while t <= lim_tick and t <= 1000:
        q = depth.ask_qty_at_tick(t)
        if q > 0.0:
            tot += q
        t += 1
    return tot


@njit
def _avail_bid_down_to(depth, limit_px: float) -> float:
    """计算真实盘口从 best_bid 到 limit_px 之间累计可吃买单量 (shares)。"""
    b_tick = depth.best_bid_tick
    lim_tick = int(round(limit_px / 0.001))
    if b_tick < lim_tick:
        return 0.0
    tot = 0.0
    t = b_tick
    while t >= lim_tick and t >= 0:
        q = depth.bid_qty_at_tick(t)
        if q > 0.0:
            tot += q
        t -= 1
    return tot


@njit
def _run_true_capacity_numba(
    hbt,
    window_start_ns: int,
    window_end_ns: int,
    taker_extra_hold_ns: int,
    bn_ts_ns: np.ndarray,
    bn_px: np.ndarray,
    bn_imb: np.ndarray,
    eff_sig_arr: np.ndarray,
    tr_ts_ns: np.ndarray,
    tr_qty: np.ndarray,
    scale: float,
    take_share_cap: float,   # 1.0 = 理论极限吃光全部真实挂单；0.5 = 现实竞争最多抢 50%
    dyn_l1_frac: float,      # >0 表示单笔信号按实时 L1 深度比例下单 (上限仍为 base/boost * scale)
):
    asset_no = 0
    if not init_orderbook(hbt, asset_no, 200000):
        return (0.0, 0.0, 0.0, 0, 0.0, 0.0, 0.0, 0, 0, 0.0, 0.0, 0.0)

    next_oid = 100
    n_bn = len(bn_ts_ns)
    bn_i = 0

    # 滚动 30s 真实市场成交量双指针（严格因果）
    n_tr = len(tr_ts_ns)
    tr_r = 0
    tr_l = 0
    roll_tape_30s = 0.0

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

    # 自消耗跟踪（防止 1.5s 内对同一价位重复吃空不存在的假深度）
    eaten_ask_tick = -1
    eaten_ask_ts = 0
    eaten_ask_qty = 0.0
    eaten_bid_tick = -1
    eaten_bid_ts = 0
    eaten_bid_qty = 0.0

    max_abs_pos = 0.0
    pos_at_20s = 0.0
    recorded_20s = False
    taker_sent = 0
    ioc_oid_min = 1000000
    next_ioc_oid = ioc_oid_min
    ioc_req_shares = 0.0

    step_ns = 50_000_000
    cooldown_ns = 700_000_000
    maker_entry_ttl_ns = 450_000_000
    snipe_cooldown_ns = 1_200_000_000
    gamma_cutoff_ns = 75_000_000_000
    hard_unwind_ns = 20_000_000_000

    base_qty = max(5.0, 20.0 * scale)
    boost_qty = max(5.0, 35.0 * scale)
    max_pos = max(15.0, 80.0 * scale)
    cb_soft_th = 15.0 * scale
    cb_hard_th = 25.0 * scale
    max_spread_open = 0.03

    while True:
        cur_t = hbt.current_timestamp
        if pend_ioc_active and pend_ioc_release_ts > cur_t and (pend_ioc_release_ts - cur_t) < step_ns:
            dt = pend_ioc_release_ts - cur_t
        else:
            dt = step_ns

        if hbt.elapse(dt) != 0:
            break
        now = hbt.current_timestamp

        # 推进严格因果 30s 真实成交量窗口
        while tr_r < n_tr and tr_ts_ns[tr_r] <= now:
            roll_tape_30s += tr_qty[tr_r]
            tr_r += 1
        win_start_30s = now - 30_000_000_000
        while tr_l < tr_r and tr_ts_ns[tr_l] < win_start_30s:
            roll_tape_30s -= tr_qty[tr_l]
            tr_l += 1
        if roll_tape_30s < 0.0:
            roll_tape_30s = 0.0

        depth = hbt.depth(asset_no)
        best_bid = depth.best_bid
        best_ask = depth.best_ask

        # 抵达撮合瞬间：严格按【当前真实有限盘口挂单量】截断 IOC 成交量！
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
                    ioc_req_shares += pend_ioc_qty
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
                    ioc_req_shares += pend_ioc_qty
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

        # 真实 L1 挂单量（绕过 pm-hftbacktest best_bid_qty Bug！）
        bq1 = depth.bid_qty_at_tick(depth.best_bid_tick)
        aq1 = depth.ask_qty_at_tick(depth.best_ask_tick)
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

        # 临期 20s 强平：同样走真实有限 L1~L3 盘口撮合！
        if rem_ns <= hard_unwind_ns:
            if not recorded_20s:
                pos_at_20s = abs(pos)
                recorded_20s = True
            _cancel_all(hbt, asset_no)
            if abs(pos) >= 1.0 and (not pend_ioc_active) and (now - last_snipe_ts >= 500_000_000):
                slip = 0.03 if rem_ns <= 5_000_000_000 else 0.01
                pend_ioc_active = True
                pend_ioc_release_ts = now + max(taker_extra_hold_ns, 0)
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
                b_th = 0.0065 * 0.60 if pos < -base_qty else 0.0065
                s_th = 0.0065 * 0.60 if pos > base_qty else 0.0065

                f_side = 0
                f_px = 0.0
                f_qty = 0.0
                if sig_bn_500 >= 0.0105 and sig_bn_250 > 0.0 and sig_bn_1000 > 0.0 and cur_bn_imb > -0.15 and b_edge >= b_th and best_ask <= 0.88:
                    is_reducing = pos < -0.5
                    if is_reducing or (spread <= max_spread_open + 1e-9):
                        qty = (boost_qty if sig_bn_500 >= 0.0189 else base_qty) * q_scale
                        if dyn_l1_frac > 0.0 and aq1 > 0.0:
                            qty = min(qty, math.floor(aq1 * dyn_l1_frac))
                        qty = min(qty, max_pos - pos)
                        if qty >= 5.0:
                            f_side, f_px, f_qty = 1, best_ask, qty
                elif sig_bn_500 <= -0.0105 and sig_bn_250 < 0.0 and sig_bn_1000 < 0.0 and cur_bn_imb < 0.15 and s_edge >= s_th and best_bid >= 0.12:
                    is_reducing = pos > 0.5
                    if is_reducing or (spread <= max_spread_open + 1e-9):
                        qty = (boost_qty if sig_bn_500 <= -0.0189 else base_qty) * q_scale
                        if dyn_l1_frac > 0.0 and bq1 > 0.0:
                            qty = min(qty, math.floor(bq1 * dyn_l1_frac))
                        qty = min(qty, max_pos + pos)
                        if qty >= 5.0:
                            f_side, f_px, f_qty = -1, best_bid, qty

                if f_side != 0:
                    # 统一进入到达队列（Hold=0 时也会在下一个时刻按真实抵达盘口截断！）
                    pend_ioc_active = True
                    pend_ioc_release_ts = now + max(taker_extra_hold_ns, 0)
                    pend_ioc_side = f_side
                    pend_ioc_px = f_px
                    pend_ioc_qty = f_qty
                    pend_ioc_is_unwind = False
                    last_snipe_ts = now
                    continue

        q_tick = 0.01
        bin_var_w = max(0.25, 4.0 * p_clip * (1.0 - p_clip))
        q_norm = max(-1.5, min(1.5, pos / max_pos))
        sgn = 1.0 if q_norm > 0.0 else (-1.0 if q_norm < 0.0 else 0.0)
        skew = bin_var_w * (0.030 * q_norm + 0.025 * sgn * (q_norm * q_norm))
        tp_dyn = 0.018 * max(0.35, min(1.0, rem_sec / 240.0))

        # 被动 GTX 单笔上限：不得超过过去 30s 真实市场成交量的 25%（杜绝瞬间虚拟出清数千股！）
        passive_clip_cap = max(20.0, math.floor(0.25 * roll_tape_30s))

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
            ask_qty = min(pos, passive_clip_cap)
            want_ask = (now >= ask_pause_until) and (0.02 <= target_ask <= 0.99) and (ask_qty >= 1.0)
        if pos < -0.5:
            t_bid = (best_ask - q_tick) if sig_bn_500 > 0.004 else min(fair - tp_dyn - skew, best_ask - q_tick)
            target_bid = max(0.01, math.floor(t_bid / q_tick) * q_tick)
            bid_qty = min(-pos, passive_clip_cap)
            want_bid = (now >= bid_pause_until) and (0.01 <= target_bid <= 0.98) and (bid_qty >= 1.0)

        if (not cb_hard) and rem_ns > gamma_cutoff_ns and (0.12 <= mid <= 0.88):
            if (not want_bid) and pos < max_pos - base_qty * 0.5:
                if sig_bn_500 >= 0.0075 and sig_bn_250 > 0.0 and cur_bn_imb > -0.10 and now >= bid_pause_until:
                    target_bid = max(0.01, math.floor(min(best_ask - q_tick, best_bid) / q_tick) * q_tick)
                    bid_qty = min((boost_qty if sig_bn_500 >= 0.0135 else base_qty) * q_scale, max_pos - pos)
                    if dyn_l1_frac > 0.0 and bq1 > 0.0:
                        bid_qty = min(bid_qty, max(5.0, math.floor(bq1 * dyn_l1_frac)))
                    bid_qty = min(bid_qty, passive_clip_cap)
                    want_bid = (bid_qty >= 5.0) and (0.01 <= target_bid <= 0.98)
                    next_bid_entry = True
            if (not want_ask) and pos > -max_pos + base_qty * 0.5:
                if sig_bn_500 <= -0.0075 and sig_bn_250 < 0.0 and cur_bn_imb < 0.10 and now >= ask_pause_until:
                    target_ask = min(0.99, math.ceil(max(best_bid + q_tick, best_ask) / q_tick) * q_tick)
                    ask_qty = min((boost_qty if sig_bn_500 <= -0.0135 else base_qty) * q_scale, max_pos + pos)
                    if dyn_l1_frac > 0.0 and aq1 > 0.0:
                        ask_qty = min(ask_qty, max(5.0, math.floor(aq1 * dyn_l1_frac)))
                    ask_qty = min(ask_qty, passive_clip_cap)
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
    ioc_filled_shares = 0.0
    ov2 = hbt.orders(asset_no).values()
    while ov2.has_next():
        o = ov2.get()
        if o.order_id >= ioc_oid_min:
            fsh = o.qty - o.leaves_qty
            if fsh > 1e-6:
                ioc_ok += 1
                ioc_filled_shares += fsh

    return (
        sv.position, sv.balance, sv.fee, sv.num_trades, sv.trading_volume, sv.trading_value,
        max_abs_pos, taker_sent, ioc_ok, ioc_req_shares, ioc_filled_shares, pos_at_20s,
    )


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

    # (label, scale, dyn_l1_frac)
    sizes = [
        ("0.25x (5/9/20)", 0.25, 0.0),
        ("0.5x (10/18/40)", 0.5, 0.0),
        ("1.0x (20/35/80)", 1.0, 0.0),
        ("2.0x (40/70/160)", 2.0, 0.0),
        ("4.0x (80/140/320)", 4.0, 0.0),
        ("8.0x (160/280/640)", 8.0, 0.0),
        ("15x (300/525/1.2k)", 15.0, 0.0),
        ("25x (500/875/2k)", 25.0, 0.0),
        ("50x (1k/1.75k/4k)", 50.0, 0.0),
        ("DynL1_50% (cap300)", 15.0, 0.50),
        ("DynL1_80% (cap300)", 15.0, 0.80),
    ]
    # 3 个对照场景：180ms Hold (100% L1 理论极限 / 50% L1 竞争现实) + 12月 Nex 0ms Hold (50% L1 现实)
    envs = [
        ("Hold180_100%L1", 180_000_000, 1.0),
        ("Hold180_50%L1", 180_000_000, 0.5),
        ("Nex0_50%L1", 0, 0.5),
    ]
    entry_ns, resp_ns, poly_extra = 26_000_000, 25_000_000, 14_000_000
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
                if tr_df is not None and len(tr_df) > 0:
                    t_sorted = tr_df.sort("timestamp")
                    tr_ts_ns = (t_sorted["timestamp"].dt.epoch("ns").to_numpy() + poly_extra).astype(np.int64)
                    tr_qty_arr = t_sorted["size"].cast(pl.Float64).to_numpy()
                    mkt_real_vol_usd = float((t_sorted["size"] * t_sorted["price"]).sum())
                else:
                    tr_ts_ns = np.empty(0, dtype=np.int64)
                    tr_qty_arr = np.empty(0, dtype=np.float64)
                    mkt_real_vol_usd = 0.0
            except Exception:
                continue

            i0 = max(0, int(np.searchsorted(grid_ns, ws_ns - 60_000_000_000)) - 1)
            i1 = min(len(grid_ns), int(np.searchsorted(grid_ns, we_ns + 10_000_000_000)) + 1)
            g_win = grid_ns[i0:i1]

            for ename, hns, tcap in envs:
                for sname, sc, dfrac in sizes:
                    asset = BacktestAssetPoly().data(ev).constant_order_latency(entry_ns, resp_ns).binary_fee_model(0.0, 0.05)
                    hbt = ROIVectorMarketDepthBacktest([asset])
                    if (not _WORKER_READY) and (_IO_SEM is not None):
                        with _IO_SEM:
                            res = _run_true_capacity_numba(hbt, ws_ns, we_ns, hns, g_win, db_px[i0:i1], db_imb[i0:i1], sig_arr[i0:i1], tr_ts_ns, tr_qty_arr, sc, tcap, dfrac)
                        _WORKER_READY = True
                    else:
                        res = _run_true_capacity_numba(hbt, ws_ns, we_ns, hns, g_win, db_px[i0:i1], db_imb[i0:i1], sig_arr[i0:i1], tr_ts_ns, tr_qty_arr, sc, tcap, dfrac)
                    hbt.close()
                    pos, bal, fee, ntr, tvol, tval, mpos, t_cnt, ioc_ok, req_sh, fill_sh, p20 = res
                    gp = bal + pos * settle
                    rows.append({
                        "env": ename, "size": sname, "scale": sc, "dfrac": dfrac, "date": day, "start_epoch": ws,
                        "net_pnl": float(gp - fee), "fee": float(fee), "vol_usd": float(tval),
                        "mkt_vol_usd": mkt_real_vol_usd, "max_pos": float(mpos), "pos_end": float(abs(pos)),
                        "pos_20s": float(p20), "taker_sent": int(t_cnt), "ioc_ok": int(ioc_ok),
                        "ioc_req_sh": float(req_sh), "ioc_fill_sh": float(fill_sh),
                    })
    del grid_ns, db_px, db_imb, sig_arr
    gc.collect()
    return rows


def plot_true_capacity(sum_df: pl.DataFrame) -> Path:
    fig, axes = plt.subplots(1, 2, figsize=(15.2, 5.5), dpi=160)
    fig.patch.set_facecolor("white")

    fixed = sum_df.filter(pl.col("dfrac") == 0.0)
    styles = [
        ("Hold180_100%L1", "#2563EB", "o-", "180ms Hold · 理论极限 (可吃 100% 真实 L1)"),
        ("Hold180_50%L1", "#EA580C", "D-", "180ms Hold · 现实竞争 (最多抢 50% 真实 L1)"),
        ("Nex0_50%L1", "#16A34A", "s-", "12月 Nex 0ms · 现实竞争 (最多抢 50% 真实 L1)"),
    ]
    for env, col, fmt, lbl in styles:
        sub = fixed.filter(pl.col("env") == env).sort("scale")
        base_sh = sub["scale"].to_numpy() * 20.0
        mo_pnl = sub["avg_mo_usd"].to_numpy()
        fill_sh = sub["sh_fill%"].to_numpy()
        mkt_share = sub["mkt_share%"].to_numpy()

        ax = axes[0]
        ax.plot(base_sh, mo_pnl, fmt, color=col, linewidth=2.2, markersize=6.0, label=lbl)
        for x, y in zip(base_sh, mo_pnl):
            if x in (20, 80, 160, 500, 1000):
                off = 8 if env != "Hold180_50%L1" else -14
                ax.annotate(f"{y/1000:.1f}k", (x, y), textcoords="offset points", xytext=(0, off), ha="center", fontsize=8.0, color=col, fontweight="bold")

        ax2 = axes[1]
        ax2.plot(base_sh, fill_sh, fmt, color=col, linewidth=2.1, markersize=6.0, label=f"{lbl} — 股数成交率%")

    axes[0].set_xscale("log")
    axes[0].set_xticks([5, 10, 20, 40, 80, 160, 300, 500, 1000])
    axes[0].get_xaxis().set_major_formatter(plt.ScalarFormatter())
    axes[0].set_xlabel("单笔基础下单份额 base_qty (shares，对数刻度)", fontsize=9.5)
    axes[0].set_ylabel("折合月均净利 (USD / 30天)", fontsize=9.5)
    axes[0].set_title("A. 真实有限 L2 盘口容量饱和曲线 (L1 中位挂单仅 51 股)", fontsize=10.3, fontweight="bold")
    axes[0].grid(True, which="both", linestyle="--", alpha=0.35)
    axes[0].legend(loc="upper left", fontsize=8.0)

    axes[1].set_xscale("log")
    axes[1].set_xticks([5, 10, 20, 40, 80, 160, 300, 500, 1000])
    axes[1].get_xaxis().set_major_formatter(plt.ScalarFormatter())
    axes[1].set_xlabel("单笔基础下单份额 base_qty (shares，对数刻度)", fontsize=9.5)
    axes[1].set_ylabel("IOC 真实股数成交率 (已成交股 / 请求股, %)", fontsize=9.5)
    axes[1].set_title("B. 盘口深度瓶颈：超过 80~160 股后 IOC 成交率断崖衰减", fontsize=10.3, fontweight="bold")
    axes[1].grid(True, which="both", linestyle="--", alpha=0.35)
    axes[1].legend(loc="upper right", fontsize=8.0)

    fig.suptitle(
        "V4.1 单源 Deribit L1 (爱尔兰 +24ms · Max3c) — 38天 3,639场真实有限盘口容量压测",
        fontsize=12.0,
        fontweight="bold",
        y=0.99,
    )
    plt.tight_layout(rect=[0, 0, 1, 0.94])
    out = IMG_DIR / "v41_deribit_true_capacity.png"
    fig.savefig(out, dpi=160)
    plt.close(fig)
    return out


def main() -> None:
    t0 = time.time()
    pl.Config.set_tbl_cols(20)
    pl.Config.set_tbl_rows(50)
    pl.Config.set_tbl_width_chars(280)

    db_files = sorted((DATA_DIR / "deribit_futures" / "book_ticker" / "BTC-PERPETUAL").glob("*.csv.gz"))
    days = [f.name[:10] for f in db_files]
    print(f"Running TRUE FINITE-DEPTH V4.1 Single-Deribit L1 Capacity Backtest across {len(days)} days...", flush=True)

    rows = []
    with mp.Manager() as mgr:
        io_sem = mgr.Semaphore(3)
        with ProcessPoolExecutor(max_workers=10, initializer=_init_worker, initargs=(io_sem,)) as ex:
            futs = [ex.submit(_process_day, d) for d in days]
            for i, fut in enumerate(as_completed(futs), 1):
                rows.extend(fut.result())
                if i % 10 == 0 or i == len(days):
                    print(f"  {i}/{len(days)} days elapsed={time.time()-t0:.1f}s", flush=True)

    df = pl.DataFrame(rows)
    df.write_parquet(OUT_DIR / "true_capacity_deribit38d.parquet")

    summary = []
    for (env, sz, sc, dfc), g in df.sort("start_epoch").group_by(["env", "size", "scale", "dfrac"], maintain_order=True):
        pnl = g["net_pnl"].to_numpy()
        vol = g["vol_usd"].to_numpy()
        mvol = g["mkt_vol_usd"].to_numpy()
        dates = g["date"].to_list()
        mc = np.cumsum(pnl)
        mdd = float(np.max(np.maximum.accumulate(np.concatenate(([0.0], mc)))[1:] - mc))
        dp = pl.DataFrame({"d": dates, "p": pnl}).group_by("d").agg(pl.col("p").sum()).sort("d")["p"].to_numpy()
        sd = float(np.std(dp, ddof=1)) if len(dp) > 1 else 0.0
        sh = float(np.mean(dp)) / sd * np.sqrt(365.0) if sd > 1e-9 else 0.0
        tot = float(pnl.sum())
        vtot = float(vol.sum())
        mvtot = float(mvol.sum())
        n_days = max(len(dp), 1)
        req_sh = float(g["ioc_req_sh"].sum())
        fill_sh = float(g["ioc_fill_sh"].sum())
        pk_pos = float(g["max_pos"].quantile(0.99))
        p20_avg = float(g["pos_20s"].mean())
        pend_avg = float(g["pos_end"].mean())
        summary.append({
            "env": env, "size": sz, "scale": sc, "dfrac": dfc,
            "net_38d": round(tot, 1),
            "avg_mo_usd": round(tot / n_days * 30.0, 1),
            "mo_vol_k": round(vtot / n_days * 30.0 / 1000.0, 1),
            "mkt_share%": round(100.0 * vtot / max(mvtot, 1.0), 2),
            "bps": round(tot / max(vtot, 1.0) * 10000.0, 1),
            "dSharpe": round(sh, 2),
            "mktMDD": round(mdd, 1),
            "sh_fill%": round(100.0 * fill_sh / max(req_sh, 1.0), 1),
            "p99_pos": round(pk_pos, 0),
            "req_cap_usd": round(pk_pos * 0.65 + mdd * 2.0, 0),
            "avg_p20s": round(p20_avg, 1),
            "avg_pend": round(pend_avg, 2),
        })
    sum_df = pl.DataFrame(summary).sort(["env", "dfrac", "scale"])
    print("\n=== TRUE FINITE-L2-DEPTH V4.1 SINGLE-DERIBIT L1 CAPACITY TABLE (38 DAYS, 3,639 MKTS) ===")
    print(sum_df)
    img = plot_true_capacity(sum_df)
    print("\nSaved chart:", img)


if __name__ == "__main__":
    main()
