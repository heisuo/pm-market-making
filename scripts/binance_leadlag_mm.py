"""
毫秒级 Binance 现货 Lead-Lag + 二元期权 Gamma 自适应预测市场做市回测引擎。

核心数学与工程创新（全部严格零未来函数，仅使用 local_timestamp <= now 的因果数据）：
  1. 50ms 高频事件时钟（较此前 1s 轮询提速 20 倍），精准匹配实测 100~300ms 的 Binance->Polymarket 领先窗口；
  2. 盘口隐含二元期权 Delta & Gamma（天然免疫 Chainlink-Binance 基差偏离！）：
       d = Phi^{-1}(P_micro),  Delta_bin = phi(d) / (sigma_S * sqrt(tau)),  sigma_token = phi(d) / sqrt(tau)
  3. 创新残差滤波器（Innovation-Residual Filter，消除重复计价）：
       u_t = lambda * u_{t-dt} + Delta_bin * d(ln S_bn) - d(P_poly_mid)
       仅衡量“Binance 已经动了、但 Polymarket 盘口还没跟上的未定价残差”！
  4. 五大策略体系：
       - L1_PureMM_Shield       : 100% GTX 纯挂单 + 毫秒级毒流量撤单护盾 + Gamma 价差 + 非对称挂单量
       - L2_Directional_Maker   : 100% GTX 顺势单边抢队首 Maker + 逆侧宽挂/仅减仓
       - L3_Hybrid_MM_Snipe     : 保护型 Maker + 极端错价 Lead-Lag IOC Taker 狙击与顺势减仓
       - L4_Snipe_PassiveExit   : 错价 Lead-Lag IOC 入场 + 立刻切 GTX 被动挂单止盈出货（Taker-to-Maker）
       - L5_Adaptive_Maker_Hold : 100% GTX 宽盾低频 Maker（高阈值护盾 + 二元方差库存偏斜 + 不盲目市价割肉）
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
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


@dataclass(frozen=True)
class LeadLagConfig:
    name: str
    mode: int  # 1=L1, 2=L2, 3=L3, 4=L4, 5=L5
    base_half_spread: float = 0.010
    gamma_spread_k: float = 0.25
    shield_th: float = 0.004        # 触发撤单护盾的未定价残差阈值（美元，0.004 = 0.4¢）
    cooldown_ms: int = 400          # 触发护盾后危险侧暂停挂单毫秒数
    u_decay_ms: float = 450.0       # 创新残差衰减时间常数（ms）
    alpha_u: float = 0.90           # 残差注入公允价系数
    snipe_edge: float = 0.012       # Taker 狙击所需扣除手续费后的净理论优势（美元）
    skew_linear: float = 0.025
    skew_quad: float = 0.020
    order_qty: float = 20.0
    max_pos: float = 80.0
    gamma_cutoff_sec: float = 90.0  # 临期停止新开仓秒数
    unwind_sec: float = 0.0         # >0 时在最后 unwind_sec 秒主动市价平仓；0=仅被动减仓或自然结算
    deadband: float = 0.008
    step_ms: int = 50               # 策略决策步长（ms）
    min_quote_p: float = 0.08
    max_quote_p: float = 0.92
    min_mkt_spread: float = 0.00


@njit
def _norm_pdf(x: float) -> float:
    return 0.3989422804014327 * math.exp(-0.5 * x * x)


@njit
def _norm_inv(p: float) -> float:
    """Beasley-Springer-Moro 近似标准正态分位数 Phi^{-1}(p)，精度 < 1e-6。"""
    if p <= 1e-6:
        return -4.75
    if p >= 1.0 - 1e-6:
        return 4.75
    # Acklam rational approximation
    a1 = -3.969683028665376e01
    a2 = 2.209460984245205e02
    a3 = -2.759285104469687e02
    a4 = 1.383577518672690e02
    a5 = -3.066479806614716e01
    a6 = 2.506628277459239e00

    b1 = -5.447609879822406e01
    b2 = 1.615858368580409e02
    b3 = -1.556989798598866e02
    b4 = 6.680131188771972e01
    b5 = -1.328068155288572e01

    c1 = -7.784894002430293e-03
    c2 = -3.223964580411365e-01
    c3 = -2.400758277161838e00
    c4 = -2.549732539343734e00
    c5 = 4.374664141464968e00
    c6 = 2.938163982698783e00

    d1 = 7.784695709041462e-03
    d2 = 3.224671290700398e-01
    d3 = 2.445134137142996e00
    d4 = 3.754408661907416e00

    plow = 0.02425
    phigh = 1.0 - plow
    if p < plow:
        q = math.sqrt(-2.0 * math.log(p))
        return (((((c1 * q + c2) * q + c3) * q + c4) * q + c5) * q + c6) / (
            (((d1 * q + d2) * q + d3) * q + d4) * q + 1.0
        )
    elif p <= phigh:
        q = p - 0.5
        r = q * q
        return (
            (((((a1 * r + a2) * r + a3) * r + a4) * r + a5) * r + a6) * q
            / (((((b1 * r + b2) * r + b3) * r + b4) * r + b5) * r + 1.0)
        )
    else:
        q = math.sqrt(-2.0 * math.log(1.0 - p))
        return -(((((c1 * q + c2) * q + c3) * q + c4) * q + c5) * q + c6) / (
            (((d1 * q + d2) * q + d3) * q + d4) * q + 1.0
        )


@njit
def _cancel_all(hbt, asset_no: int) -> None:
    orders = hbt.orders(asset_no)
    ov = orders.values()
    while ov.has_next():
        o = ov.get()
        if o.cancellable:
            hbt.cancel(asset_no, o.order_id, False)


@njit
def _run_leadlag_numba(
    hbt,
    mode: int,
    base_half_spread: float,
    gamma_spread_k: float,
    shield_th: float,
    cooldown_ns: int,
    u_decay_lambda: float,
    alpha_u: float,
    snipe_edge: float,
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
    taker_orders_sent = 0
    shield_cancels = 0

    # Binance 因果游标
    bn_idx = 0
    n_bn = len(bn_ts_ns)
    cur_bn_px = 0.0
    prev_bn_px = 0.0
    cur_bn_imb = 0.0
    ewma_bn_var_per_sec = base_sigma_s * base_sigma_s
    last_vol_ts = 0
    last_vol_px = 0.0

    # 盘口状态与创新残差 u_t
    prev_poly_mid = -1.0
    u_res = 0.0
    bid_pause_until = 0
    ask_pause_until = 0
    last_snipe_ts = 0
    unwound = False

    step_sec = float(step_ns) / 1_000_000_000.0

    while hbt.elapse(step_ns) == 0:
        hbt.clear_inactive_orders(asset_no)
        now = hbt.current_timestamp
        d = hbt.depth(asset_no)
        best_bid = d.best_bid
        best_ask = d.best_ask

        # 始终推进 Binance 因果指针（严格 <= now）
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
                    ewma_bn_var_per_sec = 0.94 * ewma_bn_var_per_sec + 0.06 * inst_var
                    last_vol_ts = bn_ts_ns[bn_idx]
                    last_vol_px = px_new
            bn_idx += 1

        if not (0.0 < best_bid < best_ask < 1.0):
            continue

        pos = hbt.position(asset_no)
        if abs(pos) > max_abs_pos:
            max_abs_pos = abs(pos)

        mid = 0.5 * (best_bid + best_ask)
        mkt_sp = best_ask - best_bid

        if now < window_start_ns:
            prev_poly_mid = mid
            prev_bn_px = cur_bn_px
            u_res = 0.0
            continue

        rem_ns = window_end_ns - now

        # 1) 结束/主动平仓阶段
        if now > window_end_ns:
            _cancel_all(hbt, asset_no)
            continue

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
                taker_orders_sent += 1
            continue

        # 2) 计算当前盘口微价格与二元期权 Delta / Token 波动率
        bq1 = d.best_bid_qty
        aq1 = d.best_ask_qty
        micro = (best_bid * aq1 + best_ask * bq1) / (bq1 + aq1) if (bq1 + aq1) > 0.0 else mid

        rem_sec = max(float(rem_ns) / 1_000_000_000.0, 15.0)
        sig_s = max(math.sqrt(ewma_bn_var_per_sec), base_sigma_s)
        p_clip = min(max(micro, 0.04), 0.96)
        d_inv = _norm_inv(p_clip)
        phi_d = _norm_pdf(d_inv)
        delta_bin = phi_d / (sig_s * math.sqrt(rem_sec))
        sigma_token = phi_d / math.sqrt(rem_sec)  # 每 sqrt(s) 的期权价格标准差（直接刻画临期 Gamma 爆炸！）

        # 3) 更新创新残差 u_t = lambda * u_{t-dt} + Delta * d(ln S_bn) - d(P_poly_mid)
        d_bn_log = 0.0
        if prev_bn_px > 0.0 and cur_bn_px > 0.0:
            d_bn_log = math.log(cur_bn_px / prev_bn_px)
        d_poly_mid = 0.0
        if prev_poly_mid > 0.0:
            d_poly_mid = mid - prev_poly_mid

        theo_step = delta_bin * d_bn_log
        u_res = u_decay_lambda * u_res + (theo_step - d_poly_mid)
        # 温和加上 Binance 成交不平衡微因子
        u_eff = u_res + 0.0015 * cur_bn_imb

        prev_bn_px = cur_bn_px
        prev_poly_mid = mid

        # 检查现有订单状态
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

        # 4) 毫秒级毒流量撤单护盾（优先级最高！）
        if u_eff > shield_th:
            ask_pause_until = now + cooldown_ns
            if ask_alive:
                hbt.cancel(asset_no, active_ask_oid, False)
                ask_alive = False
                ask_pending = True
                shield_cancels += 1
        elif u_eff < -shield_th:
            bid_pause_until = now + cooldown_ns
            if bid_alive:
                hbt.cancel(asset_no, active_bid_oid, False)
                bid_alive = False
                bid_pending = True
                shield_cancels += 1

        # 5) Hybrid / Snipe 模式（mode 3 或 4）：检测极端未定价错价，执行 IOC Taker 狙击或顺势减仓
        if (mode == 3 or mode == 4) and rem_ns > 30_000_000_000 and (min_quote_p <= mid <= max_quote_p):
            if now - last_snipe_ts >= 500_000_000:  # 500ms 冷却防连发
                theo_px = min(max(micro + alpha_u * u_eff, 0.01), 0.99)
                # 估算当前价位的真实 Taker 手续费（每股美元）
                if is_poly_fee:
                    fee_buy = taker_fee_rate * best_ask * (1.0 - best_ask)
                    fee_sell = taker_fee_rate * best_bid * (1.0 - best_bid)
                else:
                    fee_buy = taker_fee_rate * min(best_ask, 1.0 - best_ask)
                    fee_sell = taker_fee_rate * min(best_bid, 1.0 - best_bid)

                buy_edge = theo_px - best_ask - fee_buy
                sell_edge = best_bid - theo_px - fee_sell

                # 减仓时降低吃单门槛（借 Binance 东风低成本卸库存）
                buy_th = snipe_edge * 0.45 if pos < -order_qty else snipe_edge
                sell_th = snipe_edge * 0.45 if pos > order_qty else snipe_edge

                if buy_edge > buy_th and pos + order_qty <= max_pos and best_ask < max_quote_p:
                    oid = next_oid
                    next_oid += 1
                    hbt.submit_buy_order(asset_no, oid, best_ask, order_qty, IOC, LIMIT, False)
                    last_snipe_ts = now
                    taker_orders_sent += 1
                    continue
                elif sell_edge > sell_th and pos - order_qty >= -max_pos and best_bid > min_quote_p:
                    oid = next_oid
                    next_oid += 1
                    hbt.submit_sell_order(asset_no, oid, best_bid, order_qty, IOC, LIMIT, False)
                    last_snipe_ts = now
                    taker_orders_sent += 1
                    continue

        # 6) 临期 Gamma 避险区：停止新开仓，仅允许减仓侧挂单
        stop_new = (
            (rem_ns <= gamma_cutoff_ns)
            or (mid < min_quote_p)
            or (mid > max_quote_p)
            or (mkt_sp < min_mkt_spread)
        )

        # mode 4（Snipe + PassiveExit）：空仓时绝不被动双边挂单（避免无谓吃毒流量），仅持仓时被动挂止盈单出货！
        if mode == 4:
            if abs(pos) < 1.0:
                if bid_alive:
                    hbt.cancel(asset_no, active_bid_oid, False)
                if ask_alive:
                    hbt.cancel(asset_no, active_ask_oid, False)
                continue
            fair = min(max(micro + alpha_u * u_eff, 0.01), 0.99)
            q_tick = 0.01
            if pos > 0.0:
                if bid_alive:
                    hbt.cancel(asset_no, active_bid_oid, False)
                # 持多头 → 仅在卖侧挂 GTX 被动止盈/出货
                exit_ask = math.ceil(max(fair + 0.005, best_bid + q_tick) / q_tick) * q_tick
                exit_ask = min(exit_ask, 0.99)
                if (not ask_pending) and ((not ask_alive) or abs(exit_ask - active_ask_px) >= deadband):
                    if ask_alive:
                        hbt.cancel(asset_no, active_ask_oid, False)
                    elif now >= ask_pause_until:
                        oid = next_oid
                        next_oid += 1
                        hbt.submit_sell_order(asset_no, oid, exit_ask, pos, GTX, LIMIT, False)
            else:
                if ask_alive:
                    hbt.cancel(asset_no, active_ask_oid, False)
                exit_bid = math.floor(min(fair - 0.005, best_ask - q_tick) / q_tick) * q_tick
                exit_bid = max(exit_bid, 0.01)
                if (not bid_pending) and ((not bid_alive) or abs(exit_bid - active_bid_px) >= deadband):
                    if bid_alive:
                        hbt.cancel(asset_no, active_bid_oid, False)
                    elif now >= bid_pause_until:
                        oid = next_oid
                        next_oid += 1
                        hbt.submit_buy_order(asset_no, oid, exit_bid, -pos, GTX, LIMIT, False)
            continue

        # 7) 计算公允价、二元方差库存偏斜、Gamma 自适应价差（mode 1, 2, 3, 5）
        fair = min(max(micro + alpha_u * u_eff, 0.01), 0.99)

        # 二元方差加权库存偏斜：4 * p * (1 - p) 在 p=0.5 最大为 1.0，向 0/1 尾部平滑衰减
        bin_var_w = max(0.25, 4.0 * p_clip * (1.0 - p_clip))
        q_norm = max(-1.5, min(1.5, pos / max_pos))
        sgn = 1.0 if q_norm > 0.0 else (-1.0 if q_norm < 0.0 else 0.0)
        skew = bin_var_w * (skew_linear * q_norm + skew_quad * sgn * (q_norm * q_norm))
        r_px = fair - skew

        # Gamma 自适应半价差（随 sigma_token 在临期平值自动张大）
        hs = base_half_spread + gamma_spread_k * sigma_token

        q_tick = 0.01
        if mode == 2:
            # 顺势单边抢队首 Maker：残差偏向哪侧，哪侧紧贴 BBO，另一侧放宽 2 档或停挂
            if u_eff > 0.002:
                hs_bid = 0.004
                hs_ask = hs + 0.020
            elif u_eff < -0.002:
                hs_bid = hs + 0.020
                hs_ask = 0.004
            else:
                hs_bid = hs + 0.005
                hs_ask = hs + 0.005
            target_bid = math.floor(min(r_px - hs_bid, best_ask - q_tick) / q_tick) * q_tick
            target_ask = math.ceil(max(r_px + hs_ask, best_bid + q_tick) / q_tick) * q_tick
        else:
            target_bid = math.floor(min(r_px - hs, best_ask - q_tick) / q_tick) * q_tick
            target_ask = math.ceil(max(r_px + hs, best_bid + q_tick) / q_tick) * q_tick

        if target_bid >= target_ask:
            target_bid = target_ask - q_tick

        # 非对称挂单量：增仓侧缩量，减仓侧保持全量
        if pos > 0.0:
            bid_qty = max(5.0, math.floor(order_qty * max(0.0, 1.0 - pos / max_pos)))
            ask_qty = order_qty
        elif pos < 0.0:
            bid_qty = order_qty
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

        # mode 2 额外约束：无显著方向信号且空仓时少做无谓报价
        if mode == 2 and abs(pos) < 1.0:
            if u_eff <= 0.002:
                want_bid = False
            if u_eff >= -0.002:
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
        taker_orders_sent,
        shield_cancels,
    )


def load_binance_trades_50ms(path: Path, step_ms: int = 50) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """将单日 Binance 逐笔成交因果聚合为 50ms 网格 (ts_ns, last_px, signed_imb_500ms)。"""
    df = pl.read_csv(path, columns=["local_timestamp", "side", "price", "amount"])
    ts_ms = df["local_timestamp"].to_numpy() // 1000
    px = df["price"].to_numpy()
    amt = df["amount"].to_numpy()
    sgn = np.where(df["side"].to_numpy() == "buy", 1.0, -1.0)
    del df
    signed_usd = sgn * px * amt
    abs_usd = px * amt

    t0 = (ts_ms[0] // step_ms) * step_ms
    t1 = (ts_ms[-1] // step_ms) * step_ms
    grid_ms = np.arange(t0, t1 + step_ms, step_ms, dtype=np.int64)
    idx = np.searchsorted(ts_ms, grid_ms, side="right") - 1
    valid = idx >= 0
    grid_ms = grid_ms[valid]
    idx = idx[valid]
    g_px = px[idx]

    # 过去 500ms 成交不平衡（严格因果前缀和）
    cs_s = np.concatenate(([0.0], np.cumsum(signed_usd)))
    cs_a = np.concatenate(([0.0], np.cumsum(abs_usd)))
    idx_prev = np.searchsorted(ts_ms, grid_ms - 500, side="right")
    idx_cur = idx + 1
    num = cs_s[idx_cur] - cs_s[idx_prev]
    den = cs_a[idx_cur] - cs_a[idx_prev]
    g_imb = np.divide(num, den, out=np.zeros_like(num), where=den > 1e-6)

    return grid_ms * 1_000_000, g_px, g_imb


def run_leadlag_market(
    events: np.ndarray,
    venue: str,
    cfg: LeadLagConfig,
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
    u_decay_lambda = math.exp(-float(cfg.step_ms) / max(cfg.u_decay_ms, 1.0))

    # 截取该市场时段内 [window_start - 60s, window_end + 10s] 的 Binance 切片加速指针遍历
    i0 = max(0, int(np.searchsorted(bn_ts_ns, window_start_ns - 60_000_000_000)) - 1)
    i1 = min(len(bn_ts_ns), int(np.searchsorted(bn_ts_ns, window_end_ns + 10_000_000_000)) + 1)

    res = _run_leadlag_numba(
        hbt,
        cfg.mode,
        cfg.base_half_spread,
        cfg.gamma_spread_k,
        cfg.shield_th,
        int(cfg.cooldown_ms * 1_000_000),
        u_decay_lambda,
        cfg.alpha_u,
        cfg.snipe_edge,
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
        taker_fee_rate,
        is_poly,
        bn_ts_ns[i0:i1],
        bn_px[i0:i1],
        bn_imb[i0:i1],
        base_sigma_s,
    )
    hbt.close()

    pos, bal, fee, ntr, tvol, tval, mpos, taker_cnt, sh_cnt = res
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
        "taker_sent": int(taker_cnt),
        "shield_cancels": int(sh_cnt),
    }
