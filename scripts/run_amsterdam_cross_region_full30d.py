"""
阿姆斯特丹（AMS / 欧洲西部合规替代都柏林 eu-west-1）真实分腿跨洋物理延迟 + 计算/签名延迟 + Taker Hold 100% 全量 30 天回测！

精确拆解 5 段物理延迟（基于 X 实测 @0xvacola 11/19、@sokotix_AS 11/15、@StalwartSt 11/19 及光纤基准）：
  1. bn_feed_extra_ms   : Binance 东京 (ap-northeast-1) -> 阿姆斯特丹/都柏林单程光纤（~103~120ms；欧美现货源 ~15ms）
  2. poly_feed_extra_ms : Polymarket 伦敦 (eu-west-2) -> 阿姆斯特丹/都柏林 WS 增量（tickid 伦敦录 3ms，欧陆约 11~13ms -> +8~10ms）
  3. compute_ms         : 模型特征计算 + WS JSON 解析 + EIP-712 签名（Rust ~1ms；Python py-clob-client ~10ms）
  4. maker_entry_ms     : 阿姆斯特丹/都柏林 -> 伦敦 CLOB 挂单/撤单到达撮合引擎（~25ms Rust / ~35ms Python）
  5. taker_extra_hold_ms: Polymarket 加密盘 Taker Hold 减速带（12月 Nex 无 Hold = 0ms；11月实测 = 180~190ms）
  + 可选网络长尾抖动 jitter_on（90% +0~5ms, 9% +25ms, 1% P99 尖峰 +150ms）

同时精确统计每场真实 IOC 抢单成交率（ioc_filled / ioc_sent）与 Maker 被动成交量。
输出：outputs/v3_amsterdam_btc15m_full30d.parquet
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
from dataclasses import dataclass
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
CACHE_DIR = OUT_DIR / "_cache_ams_full30d"
OUT_DIR.mkdir(parents=True, exist_ok=True)
CACHE_DIR.mkdir(parents=True, exist_ok=True)
SLUG_TS_RE = re.compile(r"-(\d+)\.parquet$")
IS_CUTOFF = "2026-11-05"

_IO_SEM = None
_WORKER_READY = False


@dataclass(frozen=True)
class LatencyProfile:
    name: str
    bn_feed_extra_ms: float      # 相对 tickid 东京 1.3ms 录制的额外跨洋单程延迟
    poly_feed_extra_ms: float    # 相对 tickid 伦敦 3.0ms 录制的额外欧陆单程延迟
    compute_ms: float            # 模型推理 + JSON + EIP-712 签名耗时
    maker_entry_ms: float        # AMS/Dublin -> 伦敦 CLOB 挂单/撤单到达撮合耗时
    maker_resp_ms: float         # 伦敦 -> AMS/Dublin 回报单程耗时
    taker_extra_hold_ms: float   # Polymarket Taker Hold 额外延迟（Maker 无此延迟）
    jitter_on: bool = False      # 是否叠加 P95/P99 公网毛刺抖动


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
def _run_v3_cross_region_numba(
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
    jitter_on: bool,
    bn_ts_ns: np.ndarray,
    bn_px: np.ndarray,
    bn_imb: np.ndarray,
    base_sigma_s: float,
):
    asset_no = 0
    if not init_orderbook(hbt, asset_no, 200000):
        return (0.0, 0.0, 0.0, 0, 0.0, 0.0, 0.0, 0, 0, 0, 0.0)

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

    # 非对称 Taker Hold 队列（单条在途 IOC 缓冲，不阻塞 Maker 撤单！）
    pend_ioc_active = False
    pend_ioc_release_ts = 0
    pend_ioc_side = 0       # 1=BUY, -1=SELL
    pend_ioc_px = 0.0
    pend_ioc_qty = 0.0

    # 确定性快速 LCG，用于复现公网 P95/P99 尾部毛刺
    rng_state = np.uint64(1469598103934665603)

    max_abs_pos = 0.0
    taker_sent = 0
    shield_cancels = 0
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

        # 若队列中的 Taker IOC 到点（度过 Taker Hold），立刻释放送往撮合！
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

        # 记录 Polymarket 历史 mid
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

        # 严格因果读取“已到达阿姆斯特丹”的 Binance 50ms 网格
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

        # 二元期权局部 Delta 映射
        p_clip = min(0.95, max(0.05, mid))
        phi_z = _norm_pdf_from_p(p_clip)
        sigma_rem = base_sigma_s * math.sqrt(max(rem_sec, 10.0))
        bin_delta = phi_z / max(sigma_rem, 1e-5)

        sig_bn_250 = bin_delta * r_bn_250
        sig_bn_500 = bin_delta * r_bn_500
        sig_bn_1000 = bin_delta * r_bn_1000

        fair_shift = alpha_bn_500 * sig_bn_500 + alpha_bn_250 * sig_bn_250 + alpha_poly_500 * dp_poly_500
        fair = min(0.99, max(0.01, mid + fair_shift))

        # 临期硬清仓阶段
        if hard_unwind_ns > 0 and rem_ns <= hard_unwind_ns:
            _cancel_all(hbt, asset_no)
            if abs(pos) >= 1.0 and (not pend_ioc_active) and (now - last_snipe_ts >= 500_000_000):
                # 临期强制清仓同样受 Taker Hold 约束
                jitter_ns = 0
                if jitter_on:
                    rng_state = (rng_state * np.uint64(6364136223846793005) + np.uint64(1442695040888963407))
                    u = int((rng_state >> np.uint64(32)) % np.uint64(100))
                    jitter_ns = 150_000_000 if u == 99 else (25_000_000 if u >= 90 else (u % 6) * 1_000_000)
                hold_ns = taker_extra_hold_ns + jitter_ns
                if hold_ns <= 0:
                    oid = next_ioc_oid
                    next_ioc_oid += 1
                    if pos > 0.0:
                        hbt.submit_sell_order(asset_no, oid, max(0.01, best_bid - 0.01), pos, IOC, LIMIT, False)
                    else:
                        hbt.submit_buy_order(asset_no, oid, min(0.99, best_ask + 0.01), -pos, IOC, LIMIT, False)
                    taker_sent += 1
                else:
                    pend_ioc_active = True
                    pend_ioc_release_ts = now + hold_ns
                    if pos > 0.0:
                        pend_ioc_side = -1
                        pend_ioc_px = max(0.01, best_bid - 0.01)
                        pend_ioc_qty = pos
                    else:
                        pend_ioc_side = 1
                        pend_ioc_px = min(0.99, best_ask + 0.01)
                        pend_ioc_qty = -pos
                last_snipe_ts = now
            continue

        # 扫描当前活跃订单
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

        # 1) 双源毒流量撤单护盾（Maker 撤单走快通道，无 Taker Hold！）
        ask_danger = (sig_bn_250 > shield_bn_250) or (sig_bn_500 > shield_bn_500) or (dp_poly_500 > shield_poly_500)
        bid_danger = (sig_bn_250 < -shield_bn_250) or (sig_bn_500 < -shield_bn_500) or (dp_poly_500 < -shield_poly_500)

        if ask_danger:
            ask_pause_until = now + cooldown_ns
            if ask_alive:
                hbt.cancel(asset_no, active_ask_oid, False)
                ask_alive = False
                ask_pending = True
                shield_cancels += 1
        if bid_danger:
            bid_pause_until = now + cooldown_ns
            if bid_alive:
                hbt.cancel(asset_no, active_bid_oid, False)
                bid_alive = False
                bid_pending = True
                shield_cancels += 1

        # 入场挂单 TTL 超时强制撤销
        if bid_alive and bid_is_entry and (now - bid_submit_ts >= maker_entry_ttl_ns):
            hbt.cancel(asset_no, active_bid_oid, False)
            bid_alive = False
            bid_pending = True
        if ask_alive and ask_is_entry and (now - ask_submit_ts >= maker_entry_ttl_ns):
            hbt.cancel(asset_no, active_ask_oid, False)
            ask_alive = False
            ask_pending = True

        # 2) Mode 2 / 3：高确信度 Lead-Lag IOC 入场（受真实 Taker Hold + 尾部毛刺约束）
        if (mode == 2 or mode == 3) and (not pend_ioc_active) and rem_ns > gamma_cutoff_ns and (min_quote_p <= mid <= max_quote_p):
            if now - last_snipe_ts >= snipe_cooldown_ns:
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
                    qty = boost_qty if sig_bn_500 >= 1.8 * snipe_sig_th else base_qty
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
                    qty = boost_qty if sig_bn_500 <= -1.8 * snipe_sig_th else base_qty
                    qty = min(qty, max_pos + pos)
                    if qty >= 5.0:
                        fire_side = -1
                        fire_px = best_bid
                        fire_qty = qty

                if fire_side != 0:
                    jitter_ns = 0
                    if jitter_on:
                        rng_state = (rng_state * np.uint64(6364136223846793005) + np.uint64(1442695040888963407))
                        u = int((rng_state >> np.uint64(32)) % np.uint64(100))
                        jitter_ns = 150_000_000 if u == 99 else (25_000_000 if u >= 90 else (u % 6) * 1_000_000)
                    hold_ns = taker_extra_hold_ns + jitter_ns
                    if hold_ns <= 0:
                        oid = next_ioc_oid
                        next_ioc_oid += 1
                        if fire_side == 1:
                            hbt.submit_buy_order(asset_no, oid, fire_px, fire_qty, IOC, LIMIT, False)
                        else:
                            hbt.submit_sell_order(asset_no, oid, fire_px, fire_qty, IOC, LIMIT, False)
                        taker_sent += 1
                    else:
                        pend_ioc_active = True
                        pend_ioc_release_ts = now + hold_ns
                        pend_ioc_side = fire_side
                        pend_ioc_px = fire_px
                        pend_ioc_qty = fire_qty
                    last_snipe_ts = now
                    continue

        # 3) 被动 GTX 做市与止盈出货层（无 Taker Hold！）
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

        if (mode == 1 or mode == 3) and rem_ns > gamma_cutoff_ns and (min_quote_p <= mid <= max_quote_p):
            if (not want_bid) and pos < max_pos - base_qty * 0.5:
                if sig_bn_500 >= maker_entry_sig and sig_bn_250 > 0.0 and cur_bn_imb > -0.10 and now >= bid_pause_until:
                    t_b = min(best_ask - q_tick, best_bid)
                    target_bid = max(0.01, math.floor(t_b / q_tick) * q_tick)
                    bid_qty = min(boost_qty if sig_bn_500 >= 1.8 * maker_entry_sig else base_qty, max_pos - pos)
                    want_bid = (bid_qty >= 5.0) and (0.01 <= target_bid <= 0.98)
                    next_bid_entry = True
            if (not want_ask) and pos > -max_pos + base_qty * 0.5:
                if sig_bn_500 <= -maker_entry_sig and sig_bn_250 < 0.0 and cur_bn_imb < 0.10 and now >= ask_pause_until:
                    t_a = max(best_bid + q_tick, best_ask)
                    target_ask = min(0.99, math.ceil(t_a / q_tick) * q_tick)
                    ask_qty = min(boost_qty if sig_bn_500 <= -1.8 * maker_entry_sig else base_qty, max_pos + pos)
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

    # 精确统计 IOC 抢单真实命中笔数与股数（含部分成交）
    ioc_filled_cnt = 0
    ioc_filled_qty = 0.0
    ov2 = hbt.orders(asset_no).values()
    while ov2.has_next():
        o = ov2.get()
        if o.order_id >= ioc_oid_min:
            fq = o.qty - o.leaves_qty
            if fq > 1e-6:
                ioc_filled_cnt += 1
                ioc_filled_qty += fq

    return (
        sv.position,
        sv.balance,
        sv.fee,
        sv.num_trades,
        sv.trading_volume,
        sv.trading_value,
        max_abs_pos,
        taker_sent,
        shield_cancels,
        ioc_filled_cnt,
        ioc_filled_qty,
    )


def run_cross_region_market(
    events_base: np.ndarray,
    cfg,
    prof: LatencyProfile,
    settle_price: float,
    window_start_ns: int,
    window_end_ns: int,
    bn_ts_ns: np.ndarray,
    bn_px: np.ndarray,
    bn_imb: np.ndarray,
    queue_model: str = "risk_adverse",
) -> dict:
    # 1) 精确模拟 Polymarket 伦敦 -> 阿姆斯特丹/都柏林 WS 传播增量
    if prof.poly_feed_extra_ms > 0.0:
        ev = events_base.copy()
        ev["local_ts"] += int(prof.poly_feed_extra_ms * 1_000_000)
    else:
        ev = events_base

    # 2) 精确模拟 Binance 东京 -> 阿姆斯特丹/都柏林 跨洋光纤单程延迟
    bn_shift_ns = int(prof.bn_feed_extra_ms * 1_000_000)
    i0 = max(0, int(np.searchsorted(bn_ts_ns, window_start_ns - bn_shift_ns - 60_000_000_000)) - 1)
    i1 = min(len(bn_ts_ns), int(np.searchsorted(bn_ts_ns, window_end_ns - bn_shift_ns + 10_000_000_000)) + 1)
    bn_ts_win = bn_ts_ns[i0:i1] + bn_shift_ns

    # 3) 挂/撤单快速通道延迟 = 计算/签名延迟 + 欧陆->伦敦到达延迟
    entry_ns = int((prof.compute_ms + prof.maker_entry_ms) * 1_000_000)
    resp_ns = int(prof.maker_resp_ms * 1_000_000)

    asset = (
        BacktestAssetPoly()
        .data(ev)
        .constant_order_latency(entry_ns, resp_ns)
        .binary_fee_model(0.0, 0.05)
    )
    if queue_model == "power2":
        asset = asset.power_prob_queue_model(2.0)

    hbt = ROIVectorMarketDepthBacktest([asset])
    res = _run_v3_cross_region_numba(
        hbt,
        cfg.mode,
        cfg.shield_bn_250,
        cfg.shield_bn_500,
        cfg.shield_poly_500,
        int(cfg.cooldown_ms * 1_000_000),
        cfg.alpha_bn_500,
        cfg.alpha_bn_250,
        cfg.alpha_poly_500,
        cfg.maker_entry_sig,
        int(cfg.maker_entry_ttl_ms * 1_000_000),
        cfg.snipe_sig_th,
        cfg.snipe_edge_min,
        int(cfg.snipe_cooldown_ms * 1_000_000),
        cfg.tp_base,
        cfg.skew_linear,
        cfg.skew_quad,
        cfg.base_qty,
        cfg.boost_qty,
        cfg.max_pos,
        window_start_ns,
        window_end_ns,
        int(cfg.gamma_cutoff_sec * 1_000_000_000),
        int(cfg.hard_unwind_sec * 1_000_000_000),
        cfg.deadband,
        int(cfg.step_ms * 1_000_000),
        cfg.min_quote_p,
        cfg.max_quote_p,
        0.05,
        int(prof.taker_extra_hold_ms * 1_000_000),
        prof.jitter_on,
        bn_ts_win,
        bn_px[i0:i1],
        bn_imb[i0:i1],
        0.00028,
    )
    hbt.close()

    pos, bal, fee, ntr, tvol, tval, mpos, t_cnt, s_cnt, ioc_ok, ioc_qty = res
    gross_pnl = bal + pos * settle_price
    net_pnl = gross_pnl - fee
    return {
        "profile": prof.name,
        "strategy": cfg.name,
        "queue_model": queue_model,
        "gross_pnl": float(gross_pnl),
        "fee": float(fee),
        "net_pnl": float(net_pnl),
        "fills": int(ntr),
        "vol_shares": float(tvol),
        "vol_usd": float(tval),
        "pos_end": float(pos),
        "max_pos": float(mpos),
        "taker_sent": int(t_cnt),
        "ioc_filled": int(ioc_ok),
        "ioc_qty": float(ioc_qty),
        "shield_cancels": int(s_cnt),
    }


def _init_worker(io_sem) -> None:
    global _IO_SEM
    _IO_SEM = io_sem
    warnings.filterwarnings("ignore", category=RuntimeWarning)
    sys.path.insert(0, str(ROOT / "scripts"))


def _process_one_day(day: str) -> tuple[str, str, int]:
    global _WORKER_READY
    cache_path = CACHE_DIR / f"ams_btc15m_{day}.parquet"
    if cache_path.exists():
        df_c = pl.read_parquet(cache_path)
        return (day, str(cache_path), df_c["market_id"].n_unique() if len(df_c) else 0)

    if _IO_SEM is not None:
        with _IO_SEM:
            from binance_leadlag_mm import load_binance_trades_50ms
            from hftbacktest import polymarket_to_hbt
            from leadlag_mm_v3 import MMV3Config

            l2_zp = DATA_DIR / "polymarket" / "l2" / "btc-15m" / f"{day}_btc-15m.zip"
            tr_zp = DATA_DIR / "polymarket" / "trades" / "btc-15m" / f"{day}_btc-15m.zip"
            bn_path = DATA_DIR / "binance_spot" / "trades" / "BTCUSDT" / f"{day}_BTCUSDT.csv.gz"
            bn_ts, bn_px, bn_imb = load_binance_trades_50ms(bn_path, step_ms=50)
            gc.collect()
    else:
        from binance_leadlag_mm import load_binance_trades_50ms
        from hftbacktest import polymarket_to_hbt
        from leadlag_mm_v3 import MMV3Config

        l2_zp = DATA_DIR / "polymarket" / "l2" / "btc-15m" / f"{day}_btc-15m.zip"
        tr_zp = DATA_DIR / "polymarket" / "trades" / "btc-15m" / f"{day}_btc-15m.zip"
        bn_path = DATA_DIR / "binance_spot" / "trades" / "BTCUSDT" / f"{day}_BTCUSDT.csv.gz"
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

    # 5 个真实阿姆斯特丹/都柏林部署物理延迟剖面
    s2_rust_nex = LatencyProfile("S2_AMS_Rust_Nex", 103.0, 8.0, 1.0, 25.0, 25.0, 0.0, False)
    s3_py_nohold = LatencyProfile("S3_AMS_Py_NoHold", 115.0, 9.0, 10.0, 35.0, 35.0, 0.0, False)
    s4_rust_hold = LatencyProfile("S4_AMS_Rust_Hold180", 103.0, 8.0, 1.0, 25.0, 25.0, 180.0, False)
    s5_py_hold_jit = LatencyProfile("S5_AMS_Py_Hold190_Jit", 120.0, 10.0, 10.0, 35.0, 35.0, 190.0, True)
    s6_eufeed_hold = LatencyProfile("S6_EUFeed_Rust_Hold180", 15.0, 8.0, 1.0, 25.0, 25.0, 180.0, False)

    # 全量跑 14 组核心对照（全员默认最严 risk_adverse 队列下界！）
    specs = [
        (s2_rust_nex, p1, "risk_adverse"),
        (s2_rust_nex, p2, "risk_adverse"),
        (s2_rust_nex, p3, "risk_adverse"),
        (s3_py_nohold, p1, "risk_adverse"),
        (s3_py_nohold, p2, "risk_adverse"),
        (s3_py_nohold, p3, "risk_adverse"),
        (s4_rust_hold, p1, "power2"),
        (s4_rust_hold, p1, "risk_adverse"),
        (s4_rust_hold, p2, "risk_adverse"),
        (s4_rust_hold, p3, "risk_adverse"),
        (s5_py_hold_jit, p1, "risk_adverse"),
        (s5_py_hold_jit, p2, "risk_adverse"),
        (s5_py_hold_jit, p3, "risk_adverse"),
        (s6_eufeed_hold, p2, "risk_adverse"),
        (s6_eufeed_hold, p3, "risk_adverse"),
    ]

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
            for prof, cfg, qm in specs:
                if (not _WORKER_READY) and (_IO_SEM is not None):
                    with _IO_SEM:
                        r = run_cross_region_market(
                            ev, cfg, prof, settle, ws * 1_000_000_000, we * 1_000_000_000, bn_ts, bn_px, bn_imb, qm
                        )
                    _WORKER_READY = True
                else:
                    r = run_cross_region_market(
                        ev, cfg, prof, settle, ws * 1_000_000_000, we * 1_000_000_000, bn_ts, bn_px, bn_imb, qm
                    )
                r.update(date=day, split=split, market_id=name[:-8], start_epoch=ws)
                rows.append(r)

        if zf_tr:
            zf_tr.close()

    if rows:
        pl.DataFrame(rows).write_parquet(cache_path)
    del bn_ts, bn_px, bn_imb, rows
    gc.collect()
    return (day, str(cache_path), mkts_ok)


def summarize(df: pl.DataFrame) -> None:
    pl.Config.set_tbl_cols(24)
    pl.Config.set_tbl_rows(60)
    pl.Config.set_tbl_width_chars(280)
    for split_m in ("FULL_30D", "IS", "OOS"):
        sub = df if split_m == "FULL_30D" else df.filter(pl.col("split") == split_m)
        out = []
        for (prof, st, qm), g in sub.group_by(["profile", "strategy", "queue_model"]):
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
                    "profile": prof,
                    "strategy": st,
                    "q": qm[:4],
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
                    "ioc_sent": tsent,
                    "ioc_hit%": round(iok / max(tsent, 1) * 100.0, 1) if tsent > 0 else 0.0,
                    "end_q": round(float(g["pos_end"].abs().mean()), 2),
                }
            )
        print(f"\n=== AMSTERDAM / DUBLIN CROSS-REGION FULL 30D | {split_m} ===")
        print(pl.DataFrame(out).sort(["profile", "strategy", "q"]))


def main() -> None:
    t0 = time.time()
    days = sorted([p.name[:10] for p in (DATA_DIR / "polymarket" / "l2" / "btc-15m").glob("*.zip")])
    workers = 12
    print(f"Starting 100% FULL 30D Amsterdam/Dublin Cross-Region Latency Backtest ({len(days)} days, {workers} workers)...", flush=True)

    files = []
    tot_mkts = 0
    with mp.Manager() as mgr:
        io_sem = mgr.Semaphore(4)
        with ProcessPoolExecutor(max_workers=workers, initializer=_init_worker, initargs=(io_sem,)) as ex:
            futs = [ex.submit(_process_one_day, d) for d in days]
            for i, fut in enumerate(as_completed(futs), 1):
                day, cp, mk = fut.result()
                files.append(cp)
                tot_mkts += mk
                if i % 5 == 0 or i == len(days):
                    print(f"  Progress {i}/{len(days)} days | markets={tot_mkts} | elapsed={time.time() - t0:.1f}s", flush=True)

    df = pl.concat([pl.read_parquet(f) for f in sorted(files)]).sort(["start_epoch", "profile", "strategy", "queue_model"])
    out_path = OUT_DIR / "v3_amsterdam_btc15m_full30d.parquet"
    df.write_parquet(out_path)
    print(f"Saved {len(df):,} rows ({tot_mkts} markets) to {out_path} in {time.time() - t0:.1f}s", flush=True)
    summarize(df)


if __name__ == "__main__":
    main()
