"""
V3 生产级预测市场高频做市策略库（零未来函数 + 二元期权 Gamma 感知 + 严格风控）。

在 V2 验证正收益基础上，引入 4 项预测市场专用做市微结构技巧：
  1. Pure Maker 入场 TTL（Time-To-Live）：顺势抢队首挂单若超过 400ms 未成交立即撤单，彻底杜绝“顺势单变陈旧毒单”；
  2. 多周期 Binance 信号共振 + 成交方向不平衡（OFI）过滤：避免单笔毛刺触发误吃单；
  3. 动态确信度仓位分配（Conviction Sizing）+ 二元方差库存偏斜（4*p*(1-p)）；
  4. 临期 Gamma 爆炸自适应：随剩余时间 sqrt(tau) 动态收紧止盈与停开新仓、临期前温和被动减仓并带反向反转保护。

同时支持 Polymarket（Quadratic 费率）与 Predict.fun（Linear 费率），
支持 risk_adverse_queue_model（最严苛下界）与 power_prob_queue_model(2.0) 双队列校验。
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any

import numpy as np
from hftbacktest import (
    BUY,
    BacktestAssetPoly,
    BacktestAssetPredictFun,
    CANCELED,
    EXPIRED,
    FILLED,
    GTX,
    LIMIT,
    ROIVectorMarketDepthBacktest,
    SELL,
    init_orderbook,
)
from hftbacktest.order import IOC
from numba import njit

from binance_leadlag_mm import _norm_inv, _norm_pdf


@dataclass(frozen=True)
class MMV3Config:
    name: str
    mode: int  # 1=PureMaker_TTL (0 taker), 2=TakerToMaker_Pro, 3=Hybrid_Maker_Snipe_Pro
    # 信号与护盾参数
    shield_bn_250: float = 0.0018
    shield_bn_500: float = 0.0032
    shield_poly_500: float = 0.0075
    cooldown_ms: int = 700
    alpha_bn_500: float = 1.45
    alpha_bn_250: float = 0.55
    alpha_poly_500: float = 0.25
    # 入场阈值
    maker_entry_sig: float = 0.0070  # PureMaker 顺势抢队首阈值
    maker_entry_ttl_ms: int = 450    # PureMaker 入场挂单最长存活时间（防变毒单）
    snipe_sig_th: float = 0.0100     # Taker 狙击所需最低 500ms Binance 理论跳动
    snipe_edge_min: float = 0.0065   # 扣除真实 Taker 手续费后最低净理论优势
    snipe_cooldown_ms: int = 1200    # 两次狙击最小间隔
    # 止盈与库存管理
    tp_base: float = 0.018           # 被动 GTX 止盈基础偏离
    skew_linear: float = 0.030
    skew_quad: float = 0.025
    base_qty: float = 20.0
    boost_qty: float = 35.0          # 高确信度信号（>= 2*snipe_sig_th）加大挂单/狙击手数
    max_pos: float = 80.0
    gamma_cutoff_sec: float = 75.0   # 临期最后 75s 停止新开仓，仅被动减仓
    hard_unwind_sec: float = 20.0    # 最后 20s 若仍有大残余且处于平值高 Gamma 区则主动清仓防赌博（0=关闭）
    deadband: float = 0.010
    step_ms: int = 50
    min_quote_p: float = 0.10
    max_quote_p: float = 0.90


@njit
def _cancel_all(hbt, asset_no: int) -> None:
    orders = hbt.orders(asset_no)
    ov = orders.values()
    while ov.has_next():
        o = ov.get()
        if o.cancellable:
            hbt.cancel(asset_no, o.order_id, False)


@njit
def _run_v3_numba(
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
    is_poly_fee: bool,
    bn_ts_ns: np.ndarray,
    bn_px: np.ndarray,
    bn_imb: np.ndarray,
    base_sigma_s: float,
):
    asset_no = 0
    if not init_orderbook(hbt, asset_no, 200000):
        return (0.0, 0.0, 0.0, 0, 0.0, 0.0, 0.0, 0, 0)

    next_oid = 1
    max_abs_pos = 0.0
    taker_sent = 0
    shield_cancels = 0

    BUF_N = 32
    bn_ring = np.zeros(BUF_N, dtype=np.float64)
    poly_ring = np.zeros(BUF_N, dtype=np.float64)
    ring_ptr = 0
    ring_count = 0

    bn_idx = 0
    n_bn = len(bn_ts_ns)
    cur_bn_px = 0.0
    cur_bn_imb = 0.0
    ewma_bn_var = base_sigma_s * base_sigma_s
    last_vol_ts = 0
    last_vol_px = 0.0

    bid_pause_until = 0
    ask_pause_until = 0
    last_snipe_ts = 0
    bid_submit_ts = 0
    ask_submit_ts = 0
    bid_is_entry = False
    ask_is_entry = False
    unwound = False

    k_250 = max(1, int(250_000_000 // step_ns))
    k_500 = max(1, int(500_000_000 // step_ns))
    k_1000 = min(BUF_N - 1, max(1, int(1_000_000_000 // step_ns)))

    while hbt.elapse(step_ns) == 0:
        hbt.clear_inactive_orders(asset_no)
        now = hbt.current_timestamp
        d = hbt.depth(asset_no)
        best_bid = d.best_bid
        best_ask = d.best_ask

        # 严格因果推进 Binance 游标
        while bn_idx < n_bn and bn_ts_ns[bn_idx] <= now:
            px_new = bn_px[bn_idx]
            if px_new > 0.0:
                cur_bn_px = px_new
                cur_bn_imb = bn_imb[bn_idx]
                if last_vol_ts == 0:
                    last_vol_ts = bn_ts_ns[bn_idx]
                    last_vol_px = px_new
                elif bn_ts_ns[bn_idx] - last_vol_ts >= 1_000_000_000:
                    dt_s = float(bn_ts_ns[bn_idx] - last_vol_ts) / 1_000_000_000.0
                    lr = math.log(px_new / last_vol_px)
                    inst_var = (lr * lr) / max(dt_s, 0.5)
                    ewma_bn_var = 0.94 * ewma_bn_var + 0.06 * inst_var
                    last_vol_ts = bn_ts_ns[bn_idx]
                    last_vol_px = px_new
            bn_idx += 1

        if not (0.0 < best_bid < best_ask < 1.0):
            continue

        mid = 0.5 * (best_bid + best_ask)
        bn_ring[ring_ptr] = cur_bn_px
        poly_ring[ring_ptr] = mid
        cur_idx = ring_ptr
        ring_ptr = (ring_ptr + 1) % BUF_N
        ring_count += 1

        pos = hbt.position(asset_no)
        if abs(pos) > max_abs_pos:
            max_abs_pos = abs(pos)

        if now < window_start_ns or ring_count <= k_1000:
            continue

        if now > window_end_ns:
            _cancel_all(hbt, asset_no)
            continue

        rem_ns = window_end_ns - now
        # 临期高 Gamma 残余保护：仅在平值危险区 (0.20~0.80) 且残余仓位较大时平仓，极端确定盘直接等结算省手续费
        if hard_unwind_ns > 0 and rem_ns <= hard_unwind_ns:
            _cancel_all(hbt, asset_no)
            if (not unwound) and abs(pos) >= 10.0 and (0.20 <= mid <= 0.80):
                oid = next_oid
                next_oid += 1
                if pos > 0.0:
                    hbt.submit_sell_order(asset_no, oid, max(0.01, best_bid - 0.02), pos, IOC, LIMIT, False)
                else:
                    hbt.submit_buy_order(asset_no, oid, min(0.99, best_ask + 0.02), -pos, IOC, LIMIT, False)
                unwound = True
                taker_sent += 1
            continue

        bn_250 = bn_ring[(cur_idx - k_250) % BUF_N]
        bn_500 = bn_ring[(cur_idx - k_500) % BUF_N]
        bn_1000 = bn_ring[(cur_idx - k_1000) % BUF_N]
        poly_500 = poly_ring[(cur_idx - k_500) % BUF_N]

        bq1 = d.best_bid_qty
        aq1 = d.best_ask_qty
        micro = (best_bid * aq1 + best_ask * bq1) / (bq1 + aq1) if (bq1 + aq1) > 0.0 else mid

        rem_sec = max(float(rem_ns) / 1_000_000_000.0, 20.0)
        sig_s = max(math.sqrt(ewma_bn_var), base_sigma_s)
        p_clip = min(max(micro, 0.04), 0.96)
        phi_d = _norm_pdf(_norm_inv(p_clip))
        delta_bin = phi_d / (sig_s * math.sqrt(rem_sec))

        sig_bn_250 = delta_bin * math.log(cur_bn_px / bn_250) if (cur_bn_px > 0.0 and bn_250 > 0.0) else 0.0
        sig_bn_500 = delta_bin * math.log(cur_bn_px / bn_500) if (cur_bn_px > 0.0 and bn_500 > 0.0) else 0.0
        sig_bn_1000 = delta_bin * math.log(cur_bn_px / bn_1000) if (cur_bn_px > 0.0 and bn_1000 > 0.0) else 0.0
        dp_poly_500 = mid - poly_500

        alpha_shift = (
            alpha_bn_500 * sig_bn_500
            + alpha_bn_250 * sig_bn_250
            + alpha_poly_500 * dp_poly_500
            + 0.0012 * cur_bn_imb
        )
        fair = min(max(micro + alpha_shift, 0.01), 0.99)

        # 读取活跃订单
        orders = hbt.orders(asset_no)
        bid_alive = ask_alive = bid_pending = ask_pending = False
        active_bid_oid = active_ask_oid = 0
        active_bid_px = active_ask_px = -1.0
        ov = orders.values()
        while ov.has_next():
            o = ov.get()
            if o.status == FILLED or o.status == CANCELED or o.status == EXPIRED:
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

        # 1) 双源毒流量撤单护盾 + PureMaker 入场单 TTL 过期强撤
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

        # 入场单 TTL 超时强制撤销（防止顺势单滞留变成毒单）
        if bid_alive and bid_is_entry and (now - bid_submit_ts >= maker_entry_ttl_ns):
            hbt.cancel(asset_no, active_bid_oid, False)
            bid_alive = False
            bid_pending = True
        if ask_alive and ask_is_entry and (now - ask_submit_ts >= maker_entry_ttl_ns):
            hbt.cancel(asset_no, active_ask_oid, False)
            ask_alive = False
            ask_pending = True

        # 2) Mode 2 / 3：高确信度 Lead-Lag IOC 入场（多周期共振 + OFI 同向确认 + 动态确信度手数）
        if (mode == 2 or mode == 3) and rem_ns > gamma_cutoff_ns and (min_quote_p <= mid <= max_quote_p):
            if now - last_snipe_ts >= snipe_cooldown_ns:
                if is_poly_fee:
                    fee_buy = taker_fee_rate * best_ask * (1.0 - best_ask)
                    fee_sell = taker_fee_rate * best_bid * (1.0 - best_bid)
                else:
                    fee_buy = taker_fee_rate * min(best_ask, 1.0 - best_ask)
                    fee_sell = taker_fee_rate * min(best_bid, 1.0 - best_bid)

                buy_edge = fair - best_ask - fee_buy
                sell_edge = best_bid - fair - fee_sell

                # 减仓方向可适当放松门槛，借东风加速回零
                b_th = snipe_edge_min * 0.60 if pos < -base_qty else snipe_edge_min
                s_th = snipe_edge_min * 0.60 if pos > base_qty else snipe_edge_min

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
                        oid = next_oid
                        next_oid += 1
                        hbt.submit_buy_order(asset_no, oid, best_ask, qty, IOC, LIMIT, False)
                        last_snipe_ts = now
                        taker_sent += 1
                        continue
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
                        oid = next_oid
                        next_oid += 1
                        hbt.submit_sell_order(asset_no, oid, best_bid, qty, IOC, LIMIT, False)
                        last_snipe_ts = now
                        taker_sent += 1
                        continue

        # 3) 被动 GTX 做市与止盈出货层
        q_tick = 0.01
        bin_var_w = max(0.25, 4.0 * p_clip * (1.0 - p_clip))
        q_norm = max(-1.5, min(1.5, pos / max_pos))
        sgn = 1.0 if q_norm > 0.0 else (-1.0 if q_norm < 0.0 else 0.0)
        skew = bin_var_w * (skew_linear * q_norm + skew_quad * sgn * (q_norm * q_norm))

        # 随临期衰减自动收紧止盈目标（确保库存尽快循环变现）
        tp_dyn = tp_base * max(0.35, min(1.0, rem_sec / 240.0))

        # 确定买卖侧目标意图（入场 vs 减仓止盈）
        want_bid = False
        want_ask = False
        target_bid = 0.0
        target_ask = 0.0
        bid_qty = base_qty
        ask_qty = base_qty
        next_bid_entry = False
        next_ask_entry = False

        # --- 减仓止盈侧（所有模式优先被动出货，0% 手续费 / 赚返佣！）---
        if pos > 0.5:
            # 若 Binance 明显掉头向下（不利于多头），止盈立刻收紧到卖一保命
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

        # --- 顺势被动 Maker 入场侧（仅 Mode 1 PureMaker_TTL 与 Mode 3 Hybrid）---
        if (mode == 1 or mode == 3) and rem_ns > gamma_cutoff_ns and (min_quote_p <= mid <= max_quote_p):
            if (not want_bid) and pos >= -0.5 and (pos + base_qty <= max_pos):
                if sig_bn_500 >= maker_entry_sig and sig_bn_250 > 0.0 and cur_bn_imb > 0.0 and now >= bid_pause_until:
                    # 抢在盘口追涨前贴近卖一下方 1 tick 挂买单（GTX），接滞后卖盘
                    target_bid = math.floor(min(fair - 0.005 - skew, best_ask - q_tick) / q_tick) * q_tick
                    if 0.02 <= target_bid <= 0.97:
                        bid_qty = boost_qty if sig_bn_500 >= 1.8 * maker_entry_sig else base_qty
                        bid_qty = min(bid_qty, max_pos - pos)
                        want_bid = bid_qty >= 5.0
                        next_bid_entry = True

            if (not want_ask) and pos <= 0.5 and (pos - base_qty >= -max_pos):
                if sig_bn_500 <= -maker_entry_sig and sig_bn_250 < 0.0 and cur_bn_imb < 0.0 and now >= ask_pause_until:
                    target_ask = math.ceil(max(fair + 0.005 - skew, best_bid + q_tick) / q_tick) * q_tick
                    if 0.03 <= target_ask <= 0.98:
                        ask_qty = boost_qty if sig_bn_500 <= -1.8 * maker_entry_sig else base_qty
                        ask_qty = min(ask_qty, max_pos + pos)
                        want_ask = ask_qty >= 5.0
                        next_ask_entry = True

        # 防自成交交叉
        if want_bid and want_ask and target_bid >= target_ask:
            if pos > 0.5:
                want_bid = False
            elif pos < -0.5:
                want_ask = False
            else:
                target_bid = target_ask - q_tick

        # 执行买单
        if not want_bid:
            if bid_alive:
                hbt.cancel(asset_no, active_bid_oid, False)
        elif not bid_pending:
            if (not bid_alive) or (abs(target_bid - active_bid_px) >= deadband):
                if bid_alive:
                    hbt.cancel(asset_no, active_bid_oid, False)
                else:
                    oid = next_oid
                    next_oid += 1
                    hbt.submit_buy_order(asset_no, oid, target_bid, bid_qty, GTX, LIMIT, False)
                    bid_submit_ts = now
                    bid_is_entry = next_bid_entry

        # 执行卖单
        if not want_ask:
            if ask_alive:
                hbt.cancel(asset_no, active_ask_oid, False)
        elif not ask_pending:
            if (not ask_alive) or (abs(target_ask - active_ask_px) >= deadband):
                if ask_alive:
                    hbt.cancel(asset_no, active_ask_oid, False)
                else:
                    oid = next_oid
                    next_oid += 1
                    hbt.submit_sell_order(asset_no, oid, target_ask, ask_qty, GTX, LIMIT, False)
                    ask_submit_ts = now
                    ask_is_entry = next_ask_entry

    _cancel_all(hbt, asset_no)
    sv = hbt.state_values(asset_no)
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
    )


def run_v3_market(
    events: np.ndarray,
    venue: str,
    cfg: MMV3Config,
    settle_price: float,
    window_start_ns: int,
    window_end_ns: int,
    latency_ms: int,
    maker_fee_rate: float,
    taker_fee_rate: float,
    bn_ts_ns: np.ndarray,
    bn_px: np.ndarray,
    bn_imb: np.ndarray,
    base_sigma_s: float = 0.00028,
    queue_model: str = "power2",  # "power2" | "risk_adverse"
) -> dict[str, Any]:
    lat_ns = int(latency_ms * 1_000_000)
    if venue == "polymarket":
        asset = (
            BacktestAssetPoly()
            .data(events)
            .constant_order_latency(lat_ns, lat_ns)
            .binary_fee_model(maker_fee_rate, taker_fee_rate)
        )
        is_poly = True
    else:
        asset = (
            BacktestAssetPredictFun()
            .data(events)
            .constant_order_latency(lat_ns, lat_ns)
            .binary_fee_model(maker_fee_rate, taker_fee_rate)
        )
        is_poly = False

    if queue_model == "power2":
        asset = asset.power_prob_queue_model(2.0)

    hbt = ROIVectorMarketDepthBacktest([asset])
    i0 = max(0, int(np.searchsorted(bn_ts_ns, window_start_ns - 60_000_000_000)) - 1)
    i1 = min(len(bn_ts_ns), int(np.searchsorted(bn_ts_ns, window_end_ns + 10_000_000_000)) + 1)

    res = _run_v3_numba(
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
        taker_fee_rate,
        is_poly,
        bn_ts_ns[i0:i1],
        bn_px[i0:i1],
        bn_imb[i0:i1],
        base_sigma_s,
    )
    hbt.close()

    pos, bal, fee, ntr, tvol, tval, mpos, t_cnt, s_cnt = res
    gross_pnl = bal + pos * settle_price
    net_pnl = gross_pnl - fee
    return {
        "strategy": cfg.name,
        "latency_ms": latency_ms,
        "queue_model": queue_model,
        "maker_fee_rate": maker_fee_rate,
        "gross_pnl": float(gross_pnl),
        "fee": float(fee),
        "net_pnl": float(net_pnl),
        "fills": int(ntr),
        "vol_shares": float(tvol),
        "vol_usd": float(tval),
        "pos_end": float(pos),
        "max_pos": float(mpos),
        "taker_sent": int(t_cnt),
        "shield_cancels": int(s_cnt),
    }
