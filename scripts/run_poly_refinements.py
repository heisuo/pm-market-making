"""
进阶对照实验（基于已下载的 30 天 Polymarket btc-15m & sol-15m 数据）：
检验两个关键假设，回答“为什么基础 M1-M4 全亏，调优后能不能翻正？”：
  - M5_BBO_Join_AS : 紧贴盘口一档挂单（half_spread=0.005，抢正常 Taker 队列成交，而非躲在二档专吃穿仓毒流量）
                     + 强库存偏斜 + 临期前 60s 主动平仓清零残余库存
  - M6_SpreadFilter: 仅在市场价差 >= 2 美分（有足够安全垫）时才挂单做市，1 美分内卷盘口直接观望；
                     配强库存偏斜 + 临期主动清仓
  - M7_PowerQueue  : 用更接近现实排队的 power_prob_queue_model(2.0)（而非最悲观的 risk_adverse_queue_model）
                     重测 M5，量化“排队优先权（Queue Priority）”本身值多少钱！
输出：
  outputs/poly_30d_refinements.parquet
"""

from __future__ import annotations

import math
import re
import time
import zipfile
from pathlib import Path

import numpy as np
import polars as pl
from hftbacktest import (
    BUY,
    BacktestAssetPoly,
    CANCELED,
    EXPIRED,
    FILLED,
    GTC,
    GTX,
    LIMIT,
    ROIVectorMarketDepthBacktest,
    SELL,
    init_orderbook,
    polymarket_to_hbt,
)
from numba import njit

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"
OUT_DIR = ROOT / "outputs"
SLUG_TS_RE = re.compile(r"-(\d+)\.parquet$")


@njit
def _cancel_all(hbt, asset_no: int) -> None:
    orders = hbt.orders(asset_no)
    ov = orders.values()
    while ov.has_next():
        o = ov.get()
        if o.cancellable:
            hbt.cancel(asset_no, o.order_id, False)


@njit
def _run_refined_mm(
    hbt,
    min_mkt_spread: float,
    half_spread: float,
    skew_linear: float,
    order_qty: float,
    max_pos: float,
    window_start_ns: int,
    window_end_ns: int,
    cutoff_ns: int,
    unwind_ns: int,
    step_ns: int,
):
    asset_no = 0
    if not init_orderbook(hbt, asset_no, 200000):
        return (0.0, 0.0, 0.0, 0, 0.0, 0.0, 0.0)

    next_oid = 1
    max_abs_pos = 0.0
    unwound = False

    while hbt.elapse(step_ns) == 0:
        hbt.clear_inactive_orders(asset_no)
        now = hbt.current_timestamp
        d = hbt.depth(asset_no)
        best_bid = d.best_bid
        best_ask = d.best_ask
        if not (0.0 < best_bid < best_ask < 1.0):
            continue

        pos = hbt.position(asset_no)
        if abs(pos) > max_abs_pos:
            max_abs_pos = abs(pos)

        if now < window_start_ns:
            continue

        rem_ns = window_end_ns - now
        mid = 0.5 * (best_bid + best_ask)
        mkt_sp = best_ask - best_bid

        # 临期主动清仓阶段：避免拿残余仓位去赌 0/1 二元结算
        if rem_ns <= unwind_ns or now > window_end_ns:
            _cancel_all(hbt, asset_no)
            if (not unwound) and abs(pos) >= 1.0 and now <= window_end_ns:
                oid = next_oid
                next_oid += 1
                if pos > 0.0:
                    hbt.submit_sell_order(asset_no, oid, max(0.01, best_bid - 0.01), pos, GTC, LIMIT, False)
                else:
                    hbt.submit_buy_order(asset_no, oid, min(0.99, best_ask + 0.01), -pos, GTC, LIMIT, False)
                unwound = True
            continue

        # 停止新增报价阶段（但保持减仓挂单）
        stop_new = (rem_ns <= cutoff_ns) or (mid < 0.12) or (mid > 0.88) or (mkt_sp < min_mkt_spread)

        # 微价格
        bq1 = d.best_bid_qty
        aq1 = d.best_ask_qty
        micro = (best_bid * aq1 + best_ask * bq1) / (bq1 + aq1) if (bq1 + aq1) > 0.0 else mid

        q_norm = pos / max_pos
        r_px = micro - skew_linear * q_norm

        q_tick = 0.01
        target_bid = math.floor(min(r_px - half_spread, best_ask - q_tick) / q_tick) * q_tick
        target_ask = math.ceil(max(r_px + half_spread, best_bid + q_tick) / q_tick) * q_tick
        if target_bid >= target_ask:
            target_bid = target_ask - q_tick

        # 若触发停挂过滤，只允许减仓侧挂单（把库存尽快卸掉）
        want_bid = (not stop_new or pos < -0.5) and (pos + order_qty <= max_pos) and (0.02 <= target_bid <= 0.97)
        want_ask = (not stop_new or pos > 0.5) and (pos - order_qty >= -max_pos) and (0.03 <= target_ask <= 0.98)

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

        # 买单管理（死区 0.01，尽量保住 FIFO 队首位置！）
        if not want_bid:
            if bid_alive:
                hbt.cancel(asset_no, active_bid_oid, False)
        elif not bid_pending:
            if (not bid_alive) or (abs(target_bid - active_bid_px) >= 0.01):
                if bid_alive:
                    hbt.cancel(asset_no, active_bid_oid, False)
                else:
                    oid = next_oid
                    next_oid += 1
                    hbt.submit_buy_order(asset_no, oid, target_bid, order_qty, GTX, LIMIT, False)

        # 卖单管理
        if not want_ask:
            if ask_alive:
                hbt.cancel(asset_no, active_ask_oid, False)
        elif not ask_pending:
            if (not ask_alive) or (abs(target_ask - active_ask_px) >= 0.01):
                if ask_alive:
                    hbt.cancel(asset_no, active_ask_oid, False)
                else:
                    oid = next_oid
                    next_oid += 1
                    hbt.submit_sell_order(asset_no, oid, target_ask, order_qty, GTX, LIMIT, False)

    _cancel_all(hbt, asset_no)
    sv = hbt.state_values(asset_no)
    return (sv.position, sv.balance, sv.fee, sv.num_trades, sv.trading_volume, sv.trading_value, max_abs_pos)


def pick_evenly(arr: list[str], k: int) -> list[str]:
    step = len(arr) / k
    return [arr[int(i * step + step * 0.5)] for i in range(k)]


def main() -> None:
    t0 = time.time()
    rows = []
    variants = [
        # (name, min_mkt_spread, half_spread, skew, queue_mode, maker_fee)
        ("M5_BBO_TightAS_RiskAdv_0reb", 0.00, 0.005, 0.025, "risk_adv", 0.0),
        ("M5_BBO_TightAS_PowerQ_0reb", 0.00, 0.005, 0.025, "power2", 0.0),
        ("M5_BBO_TightAS_PowerQ_25reb", 0.00, 0.005, 0.025, "power2", -0.0125),
        ("M6_Spread2c_Filter_PowerQ_0reb", 0.02, 0.008, 0.025, "power2", 0.0),
        ("M6_Spread2c_Filter_PowerQ_25reb", 0.02, 0.008, 0.025, "power2", -0.0125),
    ]

    for series in ("btc-15m", "sol-15m"):
        l2_dir = DATA_DIR / "polymarket" / "l2" / series
        tr_dir = DATA_DIR / "polymarket" / "trades" / series
        for l2_zp in sorted(l2_dir.glob("*.zip")):
            day = l2_zp.name[:10]
            tr_zp = tr_dir / l2_zp.name
            with zipfile.ZipFile(l2_zp) as zf_l2:
                zf_tr = zipfile.ZipFile(tr_zp) if tr_zp.exists() else None
                tr_names = set(zf_tr.namelist()) if zf_tr else set()
                members = pick_evenly(sorted([n for n in zf_l2.namelist() if n.endswith(".parquet")]), 8)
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
                    except Exception:
                        continue

                    for vname, msp, hs, sk, qm, mfee in variants:
                        asset = (
                            BacktestAssetPoly()
                            .data(ev)
                            .constant_order_latency(150_000_000, 150_000_000)
                            .binary_fee_model(mfee, 0.05)
                        )
                        if qm == "power2":
                            asset = asset.power_prob_queue_model(2.0)
                        hbt = ROIVectorMarketDepthBacktest([asset])
                        pos, bal, fee, ntr, tvol, tval, mpos = _run_refined_mm(
                            hbt,
                            msp,
                            hs,
                            sk,
                            20.0,
                            80.0,
                            ws * 1_000_000_000,
                            we * 1_000_000_000,
                            120_000_000_000,
                            60_000_000_000,
                            1_000_000_000,
                        )
                        hbt.close()
                        gpnl = bal + pos * settle
                        rows.append(
                            {
                                "series": series,
                                "date": day,
                                "market_id": name[:-8],
                                "variant": vname,
                                "gross_pnl": float(gpnl),
                                "fee": float(fee),
                                "net_pnl": float(gpnl - fee),
                                "fills": int(ntr),
                                "vol_usd": float(tval),
                                "pos_end": float(pos),
                                "max_pos": float(mpos),
                            }
                        )
                if zf_tr:
                    zf_tr.close()
        print(f"Finished {series} in {time.time() - t0:.1f}s (rows={len(rows)})", flush=True)

    df = pl.DataFrame(rows)
    df.write_parquet(OUT_DIR / "poly_30d_refinements.parquet")
    pl.Config.set_tbl_cols(20)
    pl.Config.set_tbl_width_chars(220)
    print(
        df.group_by(["series", "variant"])
        .agg(
            pl.len().alias("mkts"),
            pl.col("gross_pnl").sum().round(2).alias("gross_pnl"),
            pl.col("fee").sum().round(2).alias("fee"),
            pl.col("net_pnl").sum().round(2).alias("net_pnl"),
            (pl.col("net_pnl") > 0).mean().round(3).alias("win_rate"),
            pl.col("vol_usd").sum().round(0).alias("vol_usd"),
            pl.col("fills").sum().alias("fills"),
            pl.col("pos_end").abs().mean().round(1).alias("avg_end_q"),
        )
        .with_columns((pl.col("net_pnl") / pl.col("vol_usd").clip(lower_bound=1.0) * 10000.0).round(1).alias("pnl_bps"))
        .sort(["series", "variant"])
    )


if __name__ == "__main__":
    main()
