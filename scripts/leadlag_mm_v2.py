"""
V2 毫秒级 Binance 现货 Lead-Lag + 二元期权 Gamma 自适应预测市场做市引擎（零未来函数）。

修复了 V1 中错误减去 d_poly_mid（逆势对抗 Polymarket 动量）的缺陷，
严格基于实证显微镜结果构建纯因果信号：
  - sig_bn_250  = Delta_bin * ln(S_t / S_{t-250ms})
  - sig_bn_500  = Delta_bin * ln(S_t / S_{t-500ms})
  - sig_bn_1500 = Delta_bin * ln(S_t / S_{t-1500ms})
  - dp_poly_500 = P_mid(t) - P_mid(t-500ms)  (正向动量对齐！)

包含 5 套面向预测市场深度定制的策略模式：
  1. V1_PureMaker_Shield   : 100% GTX 纯挂单 + 毫秒级双源撤单护盾 + Gamma 价差 + 二元方差库存偏斜
  2. V2_PureMaker_Alpha    : 100% GTX 纯挂单 + 仅在 Binance 触发信号时顺势抢队首入场 + 被动止盈出货
  3. V3_Hybrid_Maker_Snipe : V2 顺势 Maker + 高确信度 Lead-Lag IOC 狙击 + 被动 Maker 止盈回补
  4. V4_TakerToMaker_Cycle : 高确信度 Lead-Lag IOC 入场 + 立刻挂 GTX 止盈做市闭环（零被动毒单入场）
  5. V5_PureMaker_CalmWide : 100% GTX 纯挂单 + 仅在 Binance 绝对静止且盘口>=2¢ 时做市，一动即撤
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
class MMV2Config:
    name: str
    mode: int  # 1..5
    base_half_spread: float = 0.010
    gamma_spread_k: float = 0.30
    shield_bn_250: float = 0.0020   # 250ms Binance 理论跳动撤单阈值 (0.2¢)
    shield_bn_500: float = 0.0035   # 500ms Binance 理论跳动撤单阈值 (0.35¢)
    shield_poly_500: float = 0.008  # 500ms Polymarket 自身跳动撤单阈值 (0.8¢)
    cooldown_ms: int = 800
    alpha_bn_500: float = 1.45      # 经实证显微镜校准的 500ms 信号放大倍数
    alpha_bn_250: float = 0.50
    alpha_poly_500: float = 0.25
    entry_sig_th: float = 0.0050    # V2 顺势 Maker 入场阈值 (0.5¢)
    snipe_sig_th: float = 0.0130    # V3/V4 IOC 狙击所需最低 sig_bn_500 (1.3¢)
    snipe_edge_min: float = 0.0080  # 扣除真实 Taker 手续费后最低净理论优势 (0.8¢)
    tp_offset: float = 0.015        # V2/V4 被动止盈挂单目标偏离 (1.5¢)
    skew_linear: float = 0.030
    skew_quad: float = 0.025
    order_qty: float = 20.0
    max_pos: float = 60.0
    gamma_cutoff_sec: float = 90.0
    unwind_sec: float = 0.0
    deadband: float = 0.010
    step_ms: int = 50
    min_quote_p: float = 0.10
    max_quote_p: float = 0.90
    min_mkt_spread: float = 0.00
    calm_bn_th: float = 0.0020      # V5 平静期要求 1500ms Binance 跳动 < 0.2¢


@njit
def _cancel_all(hbt, asset_no: int) -> None:
    orders = hbt.orders(asset_no)
    ov = orders.values()
    while ov.has_next():
        o = ov.get()
        if o.cancellable:
            hbt.cancel(asset_no, o.order_id, False)


@njit
def _run_v2_numba(
    hbt,
    mode: int,
    base_half_spread: float,
    gamma_spread_k: float,
    shield_bn_250: float,
    shield_bn_500: float,
    shield_poly_500: float,
    cooldown_ns: int,
    alpha_bn_500: float,
    alpha_bn_250: float,
    alpha_poly_500: float,
    entry_sig_th: float,
    snipe_sig_th: float,
    snipe_edge_min: float,
    tp_offset: float,
    skew_linear: float,
    skew_quad: float,
    order_qty: float,
    max_pos: float,
    window_start_ns: int,
    window_end_ns: int,
    gamma_cutoff_ns: int,
    unwind_ns: int,
    deadband: float,
    step_ns: int,
    min_quote_p: float,
    max_quote_p: float,
    min_mkt_spread: float,
    calm_bn_th: float,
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

    # 环形缓冲区记录最近 32 步（50ms * 30 = 1500ms）的严格因果历史价格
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
    avg_entry_px = 0.5
    prev_pos = 0.0
    unwound = False

    # 步数偏移（50ms 步长：250ms=5步, 500ms=10步, 1500ms=30步）
    k_250 = max(1, int(250_000_000 // step_ns))
    k_500 = max(1, int(500_000_000 // step_ns))
    k_1500 = min(BUF_N - 1, max(1, int(1_500_000_000 // step_ns)))

    while hbt.elapse(step_ns) == 0:
        hbt.clear_inactive_orders(asset_no)
        now = hbt.current_timestamp
        d = hbt.depth(asset_no)
        best_bid = d.best_bid
        best_ask = d.best_ask

        # 推进严格因果 Binance 游标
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
        mkt_sp = best_ask - best_bid

        # 写入环形历史缓冲
        bn_ring[ring_ptr] = cur_bn_px
        poly_ring[ring_ptr] = mid
        cur_idx = ring_ptr
        ring_ptr = (ring_ptr + 1) % BUF_N
        ring_count += 1

        pos = hbt.position(asset_no)
        if abs(pos) > max_abs_pos:
            max_abs_pos = abs(pos)
        # 粗略跟踪入场均价（仓位从0变为非0或加仓时更新）
        if abs(pos) > abs(prev_pos) + 0.5:
            avg_entry_px = mid
        prev_pos = pos

        if now < window_start_ns or ring_count <= k_1500:
            continue

        if now > window_end_ns:
            _cancel_all(hbt, asset_no)
            continue

        rem_ns = window_end_ns - now
        if unwind_ns > 0 and rem_ns <= unwind_ns:
            _cancel_all(hbt, asset_no)
            if (not unwound) and abs(pos) >= 1.0:
                oid = next_oid
                next_oid += 1
                if pos > 0.0:
                    hbt.submit_sell_order(asset_no, oid, max(0.01, best_bid - 0.02), pos, IOC, LIMIT, False)
                else:
                    hbt.submit_buy_order(asset_no, oid, min(0.99, best_ask + 0.02), -pos, IOC, LIMIT, False)
                unwound = True
                taker_sent += 1
            continue

        # 读取历史点计算纯因果信号
        bn_250 = bn_ring[(cur_idx - k_250) % BUF_N]
        bn_500 = bn_ring[(cur_idx - k_500) % BUF_N]
        bn_1500 = bn_ring[(cur_idx - k_1500) % BUF_N]
        poly_500 = poly_ring[(cur_idx - k_500) % BUF_N]

        bq1 = d.best_bid_qty
        aq1 = d.best_ask_qty
        micro = (best_bid * aq1 + best_ask * bq1) / (bq1 + aq1) if (bq1 + aq1) > 0.0 else mid

        rem_sec = max(float(rem_ns) / 1_000_000_000.0, 20.0)
        sig_s = max(math.sqrt(ewma_bn_var), base_sigma_s)
        p_clip = min(max(micro, 0.04), 0.96)
        phi_d = _norm_pdf(_norm_inv(p_clip))
        delta_bin = phi_d / (sig_s * math.sqrt(rem_sec))
        sigma_token = phi_d / math.sqrt(rem_sec)

        sig_bn_250 = delta_bin * math.log(cur_bn_px / bn_250) if (cur_bn_px > 0.0 and bn_250 > 0.0) else 0.0
        sig_bn_500 = delta_bin * math.log(cur_bn_px / bn_500) if (cur_bn_px > 0.0 and bn_500 > 0.0) else 0.0
        sig_bn_1500 = delta_bin * math.log(cur_bn_px / bn_1500) if (cur_bn_px > 0.0 and bn_1500 > 0.0) else 0.0
        dp_poly_500 = mid - poly_500

        # 经显微镜校准的正向公允价偏移（绝不逆着 dp_poly 做反向信号！）
        alpha_shift = (
            alpha_bn_500 * sig_bn_500
            + alpha_bn_250 * sig_bn_250
            + alpha_poly_500 * dp_poly_500
            + 0.0010 * cur_bn_imb
        )
        fair = min(max(micro + alpha_shift, 0.01), 0.99)

        # 检查活跃挂单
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

        # 1) 双源毫秒级撤单护盾（Binance 涨或 Poly 猛涨 → 立刻撤卖单；跌 → 立刻撤买单）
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

        # 2) V3 / V4：高确信度 Binance Lead-Lag IOC Taker 狙击（仅在强信号下出手！）
        if (mode == 3 or mode == 4) and rem_ns > gamma_cutoff_ns and (min_quote_p <= mid <= max_quote_p):
            if now - last_snipe_ts >= 1_500_000_000:  # 1.5s 冷却防止连续追单
                if is_poly_fee:
                    fee_buy = taker_fee_rate * best_ask * (1.0 - best_ask)
                    fee_sell = taker_fee_rate * best_bid * (1.0 - best_bid)
                else:
                    fee_buy = taker_fee_rate * min(best_ask, 1.0 - best_ask)
                    fee_sell = taker_fee_rate * min(best_bid, 1.0 - best_bid)

                buy_edge = fair - best_ask - fee_buy
                sell_edge = best_bid - fair - fee_sell

                # 必须同时满足：强 Binance 500ms 跳动 + 250ms 同向确认 + 扣除真实 Taker 费后仍有净优势！
                if (
                    sig_bn_500 >= snipe_sig_th
                    and sig_bn_250 > 0.0
                    and buy_edge >= snipe_edge_min
                    and pos + order_qty <= max_pos
                    and best_ask <= max_quote_p
                ):
                    oid = next_oid
                    next_oid += 1
                    hbt.submit_buy_order(asset_no, oid, best_ask, order_qty, IOC, LIMIT, False)
                    last_snipe_ts = now
                    taker_sent += 1
                    continue
                elif (
                    sig_bn_500 <= -snipe_sig_th
                    and sig_bn_250 < 0.0
                    and sell_edge >= snipe_edge_min
                    and pos - order_qty >= -max_pos
                    and best_bid >= min_quote_p
                ):
                    oid = next_oid
                    next_oid += 1
                    hbt.submit_sell_order(asset_no, oid, best_bid, order_qty, IOC, LIMIT, False)
                    last_snipe_ts = now
                    taker_sent += 1
                    continue

        # 3) V4 专属：空仓不挂被动单，持仓后立刻切 GTX 挂单止盈出货（Taker 入场 -> Maker 退出！）
        if mode == 4:
            if abs(pos) < 1.0:
                if bid_alive:
                    hbt.cancel(asset_no, active_bid_oid, False)
                if ask_alive:
                    hbt.cancel(asset_no, active_ask_oid, False)
                continue
            q_tick = 0.01
            # 持仓止盈：用 fair 结合止盈偏离动态挂在减仓侧，同时给库存加轻微催出偏斜
            if pos > 0.0:
                if bid_alive:
                    hbt.cancel(asset_no, active_bid_oid, False)
                # 越临期或库存越大，止盈目标越贴近盘口
                tp = tp_offset * max(0.3, min(1.0, rem_sec / 300.0))
                target_ask = max(fair + tp - 0.015 * (pos / max_pos), best_bid + q_tick)
                target_ask = min(0.99, math.ceil(target_ask / q_tick) * q_tick)
                if (not ask_pending) and (now >= ask_pause_until):
                    if (not ask_alive) or abs(target_ask - active_ask_px) >= deadband:
                        if ask_alive:
                            hbt.cancel(asset_no, active_ask_oid, False)
                        else:
                            oid = next_oid
                            next_oid += 1
                            hbt.submit_sell_order(asset_no, oid, target_ask, pos, GTX, LIMIT, False)
            else:
                if ask_alive:
                    hbt.cancel(asset_no, active_ask_oid, False)
                tp = tp_offset * max(0.3, min(1.0, rem_sec / 300.0))
                target_bid = min(fair - tp + 0.015 * (-pos / max_pos), best_ask - q_tick)
                target_bid = max(0.01, math.floor(target_bid / q_tick) * q_tick)
                if (not bid_pending) and (now >= bid_pause_until):
                    if (not bid_alive) or abs(target_bid - active_bid_px) >= deadband:
                        if bid_alive:
                            hbt.cancel(asset_no, active_bid_oid, False)
                        else:
                            oid = next_oid
                            next_oid += 1
                            hbt.submit_buy_order(asset_no, oid, target_bid, -pos, GTX, LIMIT, False)
            continue

        # 4) V1 / V2 / V3 / V5 做市报价逻辑
        stop_new = (
            (rem_ns <= gamma_cutoff_ns)
            or (mid < min_quote_p)
            or (mid > max_quote_p)
            or (mkt_sp < min_mkt_spread)
        )

        # V5 额外门槛：必须 Binance 1500ms 和 500ms 都处于绝对静止期，一有风吹草动立刻双边撤退
        if mode == 5:
            is_calm = (abs(sig_bn_1500) < calm_bn_th) and (abs(sig_bn_500) < calm_bn_th * 0.6) and (abs(dp_poly_500) < 0.005)
            if not is_calm:
                stop_new = True

        # 二元方差库存偏斜 + Gamma 价差
        bin_var_w = max(0.25, 4.0 * p_clip * (1.0 - p_clip))
        q_norm = max(-1.5, min(1.5, pos / max_pos))
        sgn = 1.0 if q_norm > 0.0 else (-1.0 if q_norm < 0.0 else 0.0)
        skew = bin_var_w * (skew_linear * q_norm + skew_quad * sgn * (q_norm * q_norm))
        r_px = fair - skew
        hs = base_half_spread + gamma_spread_k * sigma_token

        q_tick = 0.01
        if mode == 2 or mode == 3:
            # 顺势单边抢队首：只有强顺势信号时才贴 BBO 挂单接落后卖盘/买盘；持仓时被动止盈出货
            target_bid = math.floor(min(r_px - 0.004, best_ask - q_tick) / q_tick) * q_tick
            target_ask = math.ceil(max(r_px + 0.004, best_bid + q_tick) / q_tick) * q_tick
            if pos > 0.5:
                # 持多头时卖侧加止盈偏离
                target_ask = math.ceil(max(fair + tp_offset - skew, best_bid + q_tick) / q_tick) * q_tick
            elif pos < -0.5:
                target_bid = math.floor(min(fair - tp_offset - skew, best_ask - q_tick) / q_tick) * q_tick
        else:
            target_bid = math.floor(min(r_px - hs, best_ask - q_tick) / q_tick) * q_tick
            target_ask = math.ceil(max(r_px + hs, best_bid + q_tick) / q_tick) * q_tick

        if target_bid >= target_ask:
            target_bid = target_ask - q_tick

        # 非对称挂单量
        if pos > 0.0:
            bid_qty = max(5.0, math.floor(order_qty * max(0.0, 1.0 - pos / max_pos)))
            ask_qty = max(order_qty, pos) if (mode == 2 or mode == 3) else order_qty
        elif pos < 0.0:
            bid_qty = max(order_qty, -pos) if (mode == 2 or mode == 3) else order_qty
            ask_qty = max(5.0, math.floor(order_qty * max(0.0, 1.0 + pos / max_pos)))
        else:
            bid_qty = order_qty
            ask_qty = order_qty

        want_bid = (
            (now >= bid_pause_until)
            and ((not stop_new) or pos < -0.5)
            and (pos + bid_qty <= max_pos)
            and (0.02 <= target_bid <= 0.97)
        )
        want_ask = (
            (now >= ask_pause_until)
            and ((not stop_new) or pos > 0.5)
            and (pos - ask_qty >= -max_pos)
            and (0.03 <= target_ask <= 0.98)
        )

        # V2/V3 入场过滤：无仓位或加仓方向，必须有足够强的 Binance 顺势信号才挂被动单入场！
        if mode == 2 or mode == 3:
            if pos >= -0.5 and sig_bn_500 < entry_sig_th:
                want_bid = False
            if pos <= 0.5 and sig_bn_500 > -entry_sig_th:
                want_ask = False

        # 更新买单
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

        # 更新卖单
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


def run_v2_market(
    events: np.ndarray,
    venue: str,
    cfg: MMV2Config,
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
    use_power_queue: bool = True,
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

    if use_power_queue:
        asset = asset.power_prob_queue_model(2.0)

    hbt = ROIVectorMarketDepthBacktest([asset])
    i0 = max(0, int(np.searchsorted(bn_ts_ns, window_start_ns - 60_000_000_000)) - 1)
    i1 = min(len(bn_ts_ns), int(np.searchsorted(bn_ts_ns, window_end_ns + 10_000_000_000)) + 1)

    res = _run_v2_numba(
        hbt,
        cfg.mode,
        cfg.base_half_spread,
        cfg.gamma_spread_k,
        cfg.shield_bn_250,
        cfg.shield_bn_500,
        cfg.shield_poly_500,
        int(cfg.cooldown_ms * 1_000_000),
        cfg.alpha_bn_500,
        cfg.alpha_bn_250,
        cfg.alpha_poly_500,
        cfg.entry_sig_th,
        cfg.snipe_sig_th,
        cfg.snipe_edge_min,
        cfg.tp_offset,
        cfg.skew_linear,
        cfg.skew_quad,
        cfg.order_qty,
        cfg.max_pos,
        window_start_ns,
        window_end_ns,
        int(cfg.gamma_cutoff_sec * 1_000_000_000),
        int(cfg.unwind_sec * 1_000_000_000),
        cfg.deadband,
        int(cfg.step_ms * 1_000_000),
        cfg.min_quote_p,
        cfg.max_quote_p,
        cfg.min_mkt_spread,
        cfg.calm_bn_th,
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
        "maker_fee_rate": maker_fee_rate,
        "gross_pnl": float(gross_pnl),
        "fee": float(fee),
        "net_pnl": float(net_pnl),
        "fills": int(ntr),
        "vol_usd": float(tval),
        "pos_end": float(pos),
        "max_pos": float(mpos),
        "taker_sent": int(t_cnt),
        "shield_cancels": int(s_cnt),
    }
