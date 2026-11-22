"""
基于 pm-hftbacktest (Rust + Numba) 的 Polymarket & Predict.fun 经典做市模型回测引擎。

内置 4 个递进式经典高频做市模型（全部使用 GTX Post-Only 挂单 + 真实队列与延迟模拟）：
  1. M1_Symmetric   : 纯对称挂单基准（无库存偏斜、无临期避险）
  2. M2_AS_Skew     : Avellaneda-Stoikov / GLFT 库存偏斜 + 波动率自适应价差 + 临期 Gamma 避险 + 改单死区
  3. M3_MicroOBI_AS : Top-5 深度微价格 + 盘口不平衡 (OBI) Alpha + AS 库存偏斜 + 临期避险
  4. M4_OracleBS_AS : Chainlink 实时现货流 -> 二元期权 Black-Scholes 公允概率 + Lead-Lag 撤单 + AS 库存偏斜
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
from numba import njit


@dataclass(frozen=True)
class StrategyConfig:
    name: str
    model_id: int  # 1=Symmetric, 2=AS_Skew, 3=MicroOBI_AS, 4=OracleBS_AS
    half_spread: float = 0.015
    min_half_spread: float = 0.010
    vol_spread_k: float = 0.80
    skew_linear: float = 0.030
    skew_quad: float = 0.025
    obi_alpha: float = 0.55
    bs_weight: float = 0.65
    deadband: float = 0.005
    order_qty: float = 20.0
    max_pos: float = 100.0
    cutoff_sec: float = 90.0
    min_price_quote: float = 0.08
    max_price_quote: float = 0.92
    step_ns: int = 1_000_000_000  # 1s 策略决策周期


DEFAULT_MODELS: list[StrategyConfig] = [
    StrategyConfig(
        name="M1_Symmetric",
        model_id=1,
        half_spread=0.015,
        deadband=0.004,
        cutoff_sec=0.0,
        min_price_quote=0.02,
        max_price_quote=0.98,
    ),
    StrategyConfig(
        name="M2_AS_Skew",
        model_id=2,
        half_spread=0.014,
        min_half_spread=0.010,
        vol_spread_k=1.20,
        skew_linear=0.032,
        skew_quad=0.028,
        deadband=0.005,
        cutoff_sec=90.0,
    ),
    StrategyConfig(
        name="M3_MicroOBI_AS",
        model_id=3,
        half_spread=0.014,
        min_half_spread=0.010,
        vol_spread_k=1.20,
        skew_linear=0.032,
        skew_quad=0.028,
        obi_alpha=0.60,
        deadband=0.005,
        cutoff_sec=90.0,
    ),
    StrategyConfig(
        name="M4_OracleBS_AS",
        model_id=4,
        half_spread=0.014,
        min_half_spread=0.010,
        vol_spread_k=1.10,
        skew_linear=0.032,
        skew_quad=0.028,
        obi_alpha=0.35,
        bs_weight=0.65,
        deadband=0.005,
        cutoff_sec=90.0,
    ),
]


@njit
def _norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x * 0.7071067811865475))


@njit
def _cancel_all(hbt, asset_no: int) -> None:
    orders = hbt.orders(asset_no)
    order_values = orders.values()
    while order_values.has_next():
        order = order_values.get()
        if order.cancellable:
            hbt.cancel(asset_no, order.order_id, False)


@njit
def _run_mm_numba(
    hbt,
    model_id: int,
    half_spread: float,
    min_half_spread: float,
    vol_spread_k: float,
    skew_linear: float,
    skew_quad: float,
    obi_alpha: float,
    bs_weight: float,
    deadband: float,
    order_qty: float,
    max_pos: float,
    window_start_ns: int,
    window_end_ns: int,
    cutoff_ns: int,
    min_price_quote: float,
    max_price_quote: float,
    step_ns: int,
    cl_ts_ns: np.ndarray,
    cl_px: np.ndarray,
    strike_px: float,
    base_sigma_s: float,
):
    asset_no = 0
    if not init_orderbook(hbt, asset_no, 200000):
        return (0.0, 0.0, 0.0, 0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0)

    next_oid = 1
    active_bid_oid = 0
    active_ask_oid = 0
    active_bid_px = -1.0
    active_ask_px = -1.0

    prev_mid = -1.0
    ewma_var = 0.0001
    max_abs_pos = 0.0

    # 盘口微结构统计
    sp_early_sum = 0.0
    sp_early_cnt = 0
    sp_mid_sum = 0.0
    sp_mid_cnt = 0
    sp_late_sum = 0.0
    sp_late_cnt = 0
    depth5_sum = 0.0
    depth5_cnt = 0

    # Chainlink 指针（严格单调向前，零未来函数）
    cl_idx = 0
    n_cl = len(cl_ts_ns)
    cur_spot = strike_px
    spot_var = base_sigma_s * base_sigma_s
    last_spot = strike_px

    win_dur_ns = float(max(window_end_ns - window_start_ns, 1_000_000_000))

    while hbt.elapse(step_ns) == 0:
        hbt.clear_inactive_orders(asset_no)
        now = hbt.current_timestamp
        d = hbt.depth(asset_no)
        best_bid = d.best_bid
        best_ask = d.best_ask
        tick = d.tick_size

        if not (0.0 < best_bid < best_ask < 1.0):
            continue

        mid = 0.5 * (best_bid + best_ask)
        spread = best_ask - best_bid

        # 统计活跃窗口内的盘口微结构
        if window_start_ns <= now <= window_end_ns:
            rem_ns = window_end_ns - now
            frac = float(now - window_start_ns) / win_dur_ns
            if frac < 0.25:
                sp_early_sum += spread
                sp_early_cnt += 1
            elif rem_ns > 60_000_000_000:
                sp_mid_sum += spread
                sp_mid_cnt += 1
            else:
                sp_late_sum += spread
                sp_late_cnt += 1

            # 统计前 5 美分双边名义深度（USD；tick=0.001 时 5 美分 = 50 ticks）
            b_tick = d.best_bid_tick
            a_tick = d.best_ask_tick
            d5 = 0.0
            for k in range(50):
                bt = b_tick - k
                if bt > 0:
                    qty_b = d.bid_qty_at_tick(bt)
                    if qty_b > 0.0:
                        d5 += qty_b * (bt * tick)
                at = a_tick + k
                if at < 1000:
                    qty_a = d.ask_qty_at_tick(at)
                    if qty_a > 0.0:
                        d5 += qty_a * (at * tick)
            depth5_sum += d5
            depth5_cnt += 1

        # 更新 Chainlink 现货价（仅用 <= now 的历史值）
        if n_cl > 0:
            while cl_idx < n_cl and cl_ts_ns[cl_idx] <= now:
                px_new = cl_px[cl_idx]
                if px_new > 0.0 and last_spot > 0.0 and px_new != last_spot:
                    lr = math.log(px_new / last_spot)
                    # 粗略折算为每秒方差的 EWMA
                    spot_var = 0.96 * spot_var + 0.04 * (lr * lr)
                    last_spot = px_new
                cur_spot = px_new
                cl_idx += 1

        # 检查窗口阶段：开盘前或超过截止时间（临期 Gamma 避险）全撤
        pos = hbt.position(asset_no)
        if abs(pos) > max_abs_pos:
            max_abs_pos = abs(pos)

        # 未到正式活跃交易窗，不挂单（避免无意义长等待）
        if now < window_start_ns:
            continue

        rem_ns = window_end_ns - now
        if rem_ns <= cutoff_ns or now > window_end_ns or mid < min_price_quote or mid > max_price_quote:
            _cancel_all(hbt, asset_no)
            active_bid_oid = 0
            active_ask_oid = 0
            active_bid_px = -1.0
            active_ask_px = -1.0
            continue

        # 维护盘口已实现波动率
        if prev_mid > 0.0:
            dm = mid - prev_mid
            ewma_var = 0.92 * ewma_var + 0.08 * (dm * dm)
        prev_mid = mid
        sigma_mid = math.sqrt(ewma_var)

        # 计算微价格与 Top-5 OBI
        bq1 = d.best_bid_qty
        aq1 = d.best_ask_qty
        if bq1 + aq1 > 0.0:
            micro = (best_bid * aq1 + best_ask * bq1) / (bq1 + aq1)
        else:
            micro = mid

        b5_qty = 0.0
        a5_qty = 0.0
        b_tick = d.best_bid_tick
        a_tick = d.best_ask_tick
        for k in range(50):
            bt = b_tick - k
            if bt > 0:
                b5_qty += d.bid_qty_at_tick(bt)
            at = a_tick + k
            if at < 1000:
                a5_qty += d.ask_qty_at_tick(at)
        if b5_qty + a5_qty > 0.0:
            obi = (b5_qty - a5_qty) / (b5_qty + a5_qty)
        else:
            obi = 0.0

        # 1) 公允价估计
        fair = mid
        if model_id == 1:
            fair = mid
        elif model_id == 2:
            fair = mid
        elif model_id == 3:
            fair = micro + obi_alpha * obi * spread
        elif model_id == 4:
            # 二元数字期权 Black-Scholes 公允概率
            rem_sec = max(float(rem_ns) / 1_000_000_000.0, 1.0)
            sig_sec = max(math.sqrt(spot_var), base_sigma_s)
            if strike_px > 0.0 and cur_spot > 0.0:
                z = math.log(cur_spot / strike_px) / (sig_sec * math.sqrt(rem_sec))
                p_bs = _norm_cdf(z)
            else:
                p_bs = micro
            fair = bs_weight * p_bs + (1.0 - bs_weight) * (micro + obi_alpha * obi * spread)

        fair = min(max(fair, 0.01), 0.99)

        # 2) 库存偏斜与动态价差
        if model_id == 1:
            r_px = fair
            hs = half_spread
        else:
            q_norm = pos / max_pos
            if q_norm > 1.5:
                q_norm = 1.5
            elif q_norm < -1.5:
                q_norm = -1.5
            sgn = 1.0 if q_norm > 0.0 else (-1.0 if q_norm < 0.0 else 0.0)
            skew = skew_linear * q_norm + skew_quad * sgn * (q_norm * q_norm)
            r_px = fair - skew
            # 越接近收盘，适当放宽保护性价差
            rem_frac = float(rem_ns) / win_dur_ns
            late_mult = 1.0 + 0.5 * max(0.0, 1.0 - rem_frac)
            hs = max(min_half_spread, (half_spread + vol_spread_k * sigma_mid) * late_mult)

        raw_bid = r_px - hs
        raw_ask = r_px + hs

        # 钳位至 Post-Only 合法盘口 + tick 对齐
        # 注意 Polymarket 主盘大多 tick=0.01（极端价格 0.001），这里用 0.01 对齐保证真实可挂
        q_tick = 0.01 if (0.04 < mid < 0.96) else 0.001
        target_bid = math.floor(min(raw_bid, best_ask - q_tick) / q_tick) * q_tick
        target_ask = math.ceil(max(raw_ask, best_bid + q_tick) / q_tick) * q_tick

        if target_bid >= target_ask:
            target_bid = target_ask - q_tick

        want_bid = (pos + order_qty <= max_pos) and (target_bid >= 0.01) and (target_bid < 0.99)
        want_ask = (pos - order_qty >= -max_pos) and (target_ask <= 0.99) and (target_ask > 0.01)

        # 检查当前挂单（严格区分存活可撤单 vs 在途挂单，防止高延迟下重复堆单！）
        orders = hbt.orders(asset_no)
        bid_alive = False
        ask_alive = False
        bid_pending = False
        ask_pending = False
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
        if not bid_alive and not bid_pending:
            active_bid_oid = 0
            active_bid_px = -1.0
        if not ask_alive and not ask_pending:
            active_ask_oid = 0
            active_ask_px = -1.0

        # M4 Lead-Lag 紧急撤单：若公允价穿越旧挂单直接撤单
        if model_id == 4:
            if bid_alive and active_bid_px >= fair - 0.003:
                hbt.cancel(asset_no, active_bid_oid, False)
                bid_alive = False
                bid_pending = True
            if ask_alive and active_ask_px <= fair + 0.003:
                hbt.cancel(asset_no, active_ask_oid, False)
                ask_alive = False
                ask_pending = True

        # 更新买单（有在途单时绝不重复叠单，带改单死区）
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
                    hbt.submit_buy_order(asset_no, oid, target_bid, order_qty, GTX, LIMIT, False)
                    active_bid_oid = oid
                    active_bid_px = target_bid

        # 更新卖单（有在途单时绝不重复叠单，带改单死区）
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
                    hbt.submit_sell_order(asset_no, oid, target_ask, order_qty, GTX, LIMIT, False)
                    active_ask_oid = oid
                    active_ask_px = target_ask

    _cancel_all(hbt, asset_no)
    sv = hbt.state_values(asset_no)
    sp_early = sp_early_sum / sp_early_cnt if sp_early_cnt > 0 else 0.0
    sp_mid = sp_mid_sum / sp_mid_cnt if sp_mid_cnt > 0 else 0.0
    sp_late = sp_late_sum / sp_late_cnt if sp_late_cnt > 0 else 0.0
    depth5 = depth5_sum / depth5_cnt if depth5_cnt > 0 else 0.0

    return (
        sv.position,
        sv.balance,
        sv.fee,
        sv.num_trades,
        sv.trading_volume,
        sv.trading_value,
        max_abs_pos,
        sp_early,
        sp_mid,
        sp_late,
        depth5,
    )


def run_single_market(
    events: np.ndarray,
    venue: str,  # "polymarket" | "predict_fun"
    cfg: StrategyConfig,
    settle_price: float,
    window_start_ns: int,
    window_end_ns: int,
    latency_ms: int = 150,
    maker_fee_rate: float = 0.0,
    taker_fee_rate: float = 0.05,
    cl_ts_ns: np.ndarray | None = None,
    cl_px: np.ndarray | None = None,
    strike_px: float = 0.0,
    base_sigma_s: float = 0.00035,
) -> dict[str, Any]:
    lat_ns = int(latency_ms * 1_000_000)
    if venue == "polymarket":
        asset = (
            BacktestAssetPoly()
            .data(events)
            .constant_order_latency(lat_ns, lat_ns)
            .binary_fee_model(maker_fee_rate, taker_fee_rate)
        )
    else:
        asset = (
            BacktestAssetPredictFun()
            .data(events)
            .constant_order_latency(lat_ns, lat_ns)
            .binary_fee_model(maker_fee_rate, taker_fee_rate)
        )

    hbt = ROIVectorMarketDepthBacktest([asset])
    if cl_ts_ns is None or cl_px is None:
        cl_ts_arr = np.empty(0, dtype=np.int64)
        cl_px_arr = np.empty(0, dtype=np.float64)
    else:
        cl_ts_arr = cl_ts_ns
        cl_px_arr = cl_px

    res = _run_mm_numba(
        hbt,
        cfg.model_id,
        cfg.half_spread,
        cfg.min_half_spread,
        cfg.vol_spread_k,
        cfg.skew_linear,
        cfg.skew_quad,
        cfg.obi_alpha,
        cfg.bs_weight,
        cfg.deadband,
        cfg.order_qty,
        cfg.max_pos,
        window_start_ns,
        window_end_ns,
        int(cfg.cutoff_sec * 1_000_000_000),
        cfg.min_price_quote,
        cfg.max_price_quote,
        cfg.step_ns,
        cl_ts_arr,
        cl_px_arr,
        strike_px,
        base_sigma_s,
    )
    hbt.close()

    pos, bal, fee, num_trades, trad_vol, trad_val, max_abs_pos, sp_e, sp_m, sp_l, depth5 = res
    gross_pnl = bal + pos * settle_price
    net_pnl = gross_pnl - fee
    return {
        "strategy": cfg.name,
        "latency_ms": latency_ms,
        "maker_fee_rate": maker_fee_rate,
        "position_end": float(pos),
        "gross_pnl": float(gross_pnl),
        "fee": float(fee),
        "net_pnl": float(net_pnl),
        "num_trades": int(num_trades),
        "trading_volume": float(trad_vol),
        "trading_value": float(trad_val),
        "max_abs_pos": float(max_abs_pos),
        "sp_early": float(sp_e),
        "sp_mid": float(sp_m),
        "sp_late": float(sp_l),
        "depth5_usd": float(depth5),
    }
