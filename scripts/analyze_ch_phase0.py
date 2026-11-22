"""以本机到达时间回放苏黎世 Phase 0，并生成与爱尔兰同结构的统计和中文验收图。"""
from __future__ import annotations

import argparse
from collections import defaultdict
import json
from pathlib import Path
import re
from statistics import NormalDist

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
GRID_US = 50_000
SEC_US = 1_000_000
WINDOW = 900 * SEC_US
TTL_US = SEC_US
HORIZONS = (200, 500, 1000, 2000, 5000)
THRESHOLDS = (0.005, 0.0075, 0.0105)
COOLDOWN_MS = 700
QUOTE_VENUES = ("deribit_quote", "coinbase_ticker", "binance_spot_bbo", "binance_fut_bbo")
POLY_QUOTES = ("poly_bba", "poly_book", "poly_pc")
L4 = "L4_0.8DB_0.2CB"
FULL = "V41_L4_FullSignal"
VENUE_LABELS = {
    "poly_bba": "Polymarket 最优报价", "poly_pc": "Polymarket 价格变动",
    "poly_book": "Polymarket 盘口快照", "poly_trade": "Polymarket 成交",
    "deribit_quote": "Deribit L1", "deribit_trade": "Deribit 批量成交",
    "coinbase_ticker": "Coinbase L1", "binance_spot_bbo": "Binance 现货 BBO",
    "binance_spot_trade": "Binance 现货成交", "binance_fut_bbo": "Binance 永续 BBO",
    "binance_fut_trade": "Binance 永续成交", "btc_15m_up": "Polymarket BTC 15m Up",
}
plt.rcParams.update({"font.sans-serif": ["Microsoft YaHei", "SimHei", "DejaVu Sans"],
                     "axes.unicode_minus": False, "figure.facecolor": "white",
                     "axes.spines.top": False, "axes.spines.right": False})


def read_json(path: Path):
    return json.loads(path.read_bytes())


def save_json(path: Path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False) + "\n",
                    encoding="utf-8")


def read_quotes(ticks: Path):
    keep = defaultdict(list)
    columns = ["recv_ts_us", "venue", "symbol", "bid", "ask"]
    for df in pd.read_csv(ticks, usecols=columns, chunksize=200_000,
                          dtype={"recv_ts_us": "int64", "venue": str, "symbol": str,
                                 "bid": "float64", "ask": "float64"}):
        ext = df.venue.isin(QUOTE_VENUES)
        poly = df.venue.isin(POLY_QUOTES) & df.symbol.str.fullmatch(
            r"btc-updown-15m-[0-9]+:Up", na=False)
        for source, rows in df[ext].groupby("venue", sort=False):
            keep[source].append(rows[["recv_ts_us", "bid", "ask"]])
        for symbol, rows in df[poly].groupby("symbol", sort=False):
            keep[int(symbol.split("-")[-1][:-3]) * SEC_US].append(
                rows[["recv_ts_us", "bid", "ask"]])
    result = {}
    for key, parts in keep.items():
        q = pd.concat(parts).sort_values("recv_ts_us", kind="stable")
        bid, ask = q.bid.to_numpy(), q.ask.to_numpy()
        valid = (bid > 0) & (ask >= bid) & np.isfinite(ask)
        if isinstance(key, int):
            valid &= ask < 1.0
        result[key] = q.recv_ts_us.to_numpy(), np.where(valid, (bid + ask) / 2, np.nan)
    return result


def asof(quotes, targets, ttl=None):
    vals = np.full(len(targets), np.nan)
    if quotes is None:
        return vals
    ts, px = quotes
    if not len(ts):
        return vals
    pos = np.searchsorted(ts, targets, side="right") - 1
    valid = pos >= 0
    if ttl is not None:
        valid &= targets - ts[pos.clip(0)] <= ttl
    vals[valid] = px[pos[valid]]
    return vals


def blend(db, cb):
    return np.where(np.isfinite(db), np.where(np.isfinite(cb), 0.8 * db + 0.2 * cb, db), cb)


def causal_sigma(data, grid):
    seconds = np.arange((grid[0] // SEC_US + 1) * SEC_US,
                        grid[-1] + 1, SEC_US, dtype=np.int64)
    db = asof(data.get("deribit_quote"), seconds, TTL_US)
    cb = asof(data.get("coinbase_ticker"), seconds, TTL_US)
    light = blend(db, cb)
    sq = np.r_[np.nan, np.diff(np.log(light)) ** 2] if len(light) else light
    valid = np.isfinite(sq)
    sums = np.r_[0.0, np.cumsum(np.where(valid, sq, 0.0))]
    cnts = np.r_[0, np.cumsum(valid)]
    hi = np.searchsorted(seconds, grid, side="right")
    lo = np.searchsorted(seconds, grid - WINDOW, side="right")
    count = cnts[hi] - cnts[lo]
    var = (sums[hi] - sums[lo]).clip(0) / count.clip(1)
    return np.maximum(0.00028, 5.5 * np.sqrt(var))


def shift(values, k):
    shifted = np.full(len(values), np.nan)
    if k > 0:
        shifted[k:] = values[:-k]
    else:
        shifted[:k] = values[-k:]
    return shifted


def stats_corr(x, y):
    if len(x) < 2 or np.ptp(x) == 0.0 or np.ptp(y) == 0.0:
        return None
    return float(np.corrcoef(x, y)[0, 1])


def trigger_results(signal, eligible, complete, marks):
    out = {}
    censored = {}
    for th in THRESHOLDS:
        selected = []
        earliest = 0
        for i in np.flatnonzero(eligible & (np.abs(signal) >= th)):
            if i >= earliest:
                selected.append(i)
                earliest = i + COOLDOWN_MS // 50
        candidates = np.asarray(selected, dtype=np.int64)
        idx = candidates[complete[candidates]]
        censored[str(th)] = len(candidates) - len(idx)
        directional = np.sign(signal[idx]) * marks[:, idx] * 100
        m2 = directional[3]
        nonzero = np.abs(m2) > 1e-10
        out[str(th)] = {
            "n": len(idx),
            **{f"m{h}_c": float(np.mean(directional[j])) if len(idx) else None
               for j, h in enumerate(HORIZONS)},
            "win2000_pct": float(100 * np.mean(m2 > 1e-10)) if len(idx) else None,
            "nz_win2000_pct": float(100 * np.mean(m2[nonzero] > 1e-10)) if nonzero.any() else None,
        }
    return out, censored


def replay(quotes, started, stopped):
    grid = np.arange((started + GRID_US - 1) // GRID_US * GRID_US,
                     stopped, GRID_US, dtype=np.int64)
    if not len(grid):
        raise ValueError("No complete 50 ms clock interval")
    slot = grid // WINDOW * WINDOW
    poly = np.full(len(grid), np.nan)
    for s in np.unique(slot):
        ok = slot == s
        poly[ok] = asof(quotes.get(int(s)), grid[ok])
    prior_poly = shift(poly, 10)
    idx = np.arange(len(grid))
    pre_same = (idx >= 10) & (slot == slot[(idx - 10).clip(0)])
    marks = np.stack([shift(poly, -(h // 50)) - poly for h in HORIZONS])
    h5 = HORIZONS[-1] // 50
    complete = (idx + h5 < len(grid)) & (slot == slot[(idx + h5).clip(0, len(grid) - 1)])
    tau = (slot + WINDOW - grid) / SEC_US
    phi = np.full(len(grid), np.nan)
    nd = NormalDist()
    for i in np.flatnonzero(np.isfinite(poly)):
        z = nd.inv_cdf(float(np.clip(poly[i], 0.04, 0.96)))
        phi[i] = nd.pdf(z)
    delta = phi / (causal_sigma(quotes, grid) * np.sqrt(tau.clip(20)))

    def logs(src, lag):
        q = quotes.get(src)
        p_t = asof(q, grid, TTL_US)
        p_old = asof(q, grid - lag * 1000, TTL_US)
        return np.log(p_t / p_old)

    def r(lag):
        db, cb, sp, fu = (logs(src, lag) for src in QUOTE_VENUES)
        l4 = blend(db, cb)
        return dict(zip(("Deribit_L1", "Coinbase_L1", "Binance_Spot_L1", "Binance_Fut_L1",
                         L4, "L5_0.8DB_0.2CB_-0.1BN"), (db, cb, sp, fu, l4, l4 - 0.1 * sp)))

    ms500 = {key: (delta * val).clip(-0.08, 0.08) for key, val in r(500).items()}
    ms250 = {key: (delta * val).clip(-0.08, 0.08) for key, val in r(250).items()}
    composite = {
        FULL: L4, "V41_DB_FullSignal": "Deribit_L1", "V41_BN_FullSignal": "Binance_Spot_L1"}
    series = ms500.copy()
    for label, src in composite.items():
        series[label] = 1.15 * ms500[src] + 0.45 * ms250[src] + 0.65 * (poly - prior_poly)
    active = (poly >= 0.08) & (poly <= 0.92) & (tau > 75) & pre_same
    eligible = active.copy()
    for sig in series.values():
        eligible &= np.isfinite(sig)
    complete = complete & np.isfinite(marks).all(axis=0)
    common = eligible & complete
    count = int(common.sum())
    out = {}
    censored = {}
    for label, sig in series.items():
        # The IE archive repeats the underlying 500 ms cue correlation for full signals.
        # Keep that field comparable. Save actual composite correlations in the sidecar.
        c = ms500[composite[label]] if label in composite else sig
        triggered, censored[label] = trigger_results(sig, eligible, complete, marks)
        out[label] = {"n_grid": count, "corr_500ms": stats_corr(c[common], marks[1, common]),
                      "corr_2000ms": stats_corr(c[common], marks[3, common]),
                      "triggers": triggered}
    meta = {
        "grid_step_ms": 50, "grid_count": len(grid), "eligible_mid_tau_count": int(active.sum()),
        "common_complete_grid_count": count, "common_causal_grid_count": int(eligible.sum()),
        "trigger_censored_by_missing_horizons": censored,
        "time_axis": "recv_ts_us (local Zurich arrival)",
        "recv_asof": "latest update at or before grid; stably ordered; no cross-slot Poly",
        "quote_ttl_ms": TTL_US // 1000, "threshold_only_cooldown_ms": COOLDOWN_MS,
        "composite_signal_correlations": {
            k: {"corr_500ms": stats_corr(series[k][common], marks[1, common]),
                "corr_2000ms": stats_corr(series[k][common], marks[3, common])}
            for k in composite},
        "baseline_reproducibility": "Doc 10 and IE JSON fields matched where specified. "
            "IE analyzer reads an archived JSON; original IE ticks and generator were not supplied.",
    }
    return out, meta


def save_figure(fig, out_dir, name):
    out_dir.mkdir(parents=True, exist_ok=True)
    out = out_dir / name
    fig.savefig(out, dpi=180)
    plt.close(fig)
    return out


def chrony_rms_us(path):
    if not path.is_file():
        return None
    match = re.search(r"^RMS offset\s*:\s*([+\-\d.eE]+) seconds", path.read_text(encoding="utf-8-sig"), re.M)
    return float(match.group(1)) * 1e6 if match else None


def latency_chart(rest, sign, ws, out_dir, rms=(None, None)):
    fig, (a, b, c) = plt.subplots(1, 3, figsize=(17, 6), layout="constrained",
                                  gridspec_kw={"width_ratios": [1.2, 1, 1]})
    fig.suptitle("苏黎世 AWS · Phase 0 延迟验收", fontsize=17, fontweight="bold")
    order = ("poly_bba", "poly_pc", "poly_book", "poly_trade", "deribit_quote",
             "coinbase_ticker", "binance_fut_bbo", "binance_fut_trade",
             "binance_spot_trade", "deribit_trade")
    rows = [(k, ws["venues"].get(k, {}).get("one_way_latency_ms")) for k in order]
    rows = [(k, v) for k, v in rows if v]
    if rows:
        y = np.arange(len(rows))
        med = np.array([v["p50"] for _, v in rows])
        lo, hi = np.array([v["p10"] for _, v in rows]), np.array([v["p90"] for _, v in rows])
        colors = ["#2563EB" if k.startswith("poly_") else "#F59E0B" if k.startswith("binance_")
                  else "#16A34A" if k.startswith("deribit_") else "#0EA5E9" for k, _ in rows]
        a.barh(y, med, height=.53, color=colors, alpha=.87)
        a.errorbar(med, y, xerr=[med-lo, hi-med], fmt="none", color="#0F172A",
                   capsize=3, linewidth=1.1)
        xmax = max(hi.max(), 1.0)
        a.set_xlim(min(lo.min() * 1.16, 0), xmax * 1.24)
        for yi, m, end in zip(y, med, hi):
            a.text(end + xmax * .02, yi, f"{m:.1f}", va="center", fontsize=8.5)
        a.set_yticks(y, [VENUE_LABELS.get(k, k) for k, _ in rows], fontsize=9)
        a.invert_yaxis()
    else:
        a.text(.5, .5, "无有效单程样本", ha="center", transform=a.transAxes)
    a.set_title("A · 多交易所 WebSocket", loc="left", fontweight="bold")
    a.set_xlabel("单程 ms · 柱 P50 / 误差线 P10–P90")
    a.grid(axis="x", ls="--", alpha=.3)

    endpoints = ["/time", "/book", "/tick-size", "/fee-rate"]
    pools = [rest["endpoints"].get(k, {}).get("http_200_latency_ms") for k in endpoints]
    x = np.arange(len(endpoints))
    ymax = max([100] + [pool["p99"] for pool in pools if pool])
    for i, (key, color) in enumerate(zip(("p50", "p95", "p99"),
                                          ("#16A34A", "#2563EB", "#DC2626"))):
        xx = x + (i-1)*.24
        heights = [pool[key] if pool else np.nan for pool in pools]
        bars = b.bar(xx, heights, width=.22, color=color, label=key.upper())
        annotations = b.bar_label(bars, labels=[f"{h:.1f}" if np.isfinite(h) else "" for h in heights],
                                  rotation=90, padding=3, fontsize=8)
        for annotation in annotations:
            annotation.set_bbox(dict(facecolor="white", edgecolor="none", pad=.55, alpha=.9))
    for xx, pool in zip(x, pools):
        if pool is None:
            b.text(xx, ymax*.13, "无 200", ha="center", fontsize=9)
    b.axhline(35, ls="--", lw=1, color="#16A34A", alpha=.8, label="P50 绿灯线")
    b.axhline(100, ls=":", lw=1, color="#DC2626", alpha=.8, label="P99 绿灯线")
    b.set_xticks(x, endpoints, fontsize=9)
    b.set_ylim(0, ymax*1.48)
    b.set_title("B · CLOB REST 持久连接", loc="left", fontweight="bold")
    b.set_ylabel("HTTP 200 请求 RTT（ms）")
    b.legend(loc="upper left", ncol=2, fontsize=8, frameon=False)
    b.grid(axis="y", ls="--", alpha=.3)

    keys = ("min", "p10", "p50", "p90", "p95", "p99", "max")
    if sign:
        vals = [sign["latency_us"][k] for k in keys]
        bars = c.bar(np.arange(len(keys)), vals, color=("#0EA5E9", "#0EA5E9", "#16A34A",
                         "#2563EB", "#2563EB", "#F59E0B", "#DC2626"))
        labels = c.bar_label(bars, labels=[f"{v:.1f}" for v in vals], rotation=90, padding=3, fontsize=8)
        for label in labels:
            label.set_bbox(dict(facecolor="white", edgecolor="none", pad=.7, alpha=.9))
        bottom = max(min(vals) * .65, .1)
        top = max(500, max(vals)) * 2.15
        c.set_yscale("log")
        c.set_ylim(bottom, top)
        y_ticks = [v for v in (10, 20, 50, 100, 200, 500, 1000, 2000) if bottom < v < top]
        c.set_yticks(y_ticks, labels=[str(v) for v in y_ticks])
        c.axhline(500, ls="--", lw=1, color="#16A34A", alpha=.82, zorder=1)
        c.set_xlabel("绿色虚线：T5a 签名绿灯线 500 μs", fontsize=8.7, color="#166534")
        def us(v):
            return f"{v:.2f}" if v is not None else "未测"
        subtitle = (f"{sign['iterations']:,} 次 · {sign['signatures_per_second']:,.0f} 签名/秒\n"
                    f"T1 Chrony RMS：前 {us(rms[0])} / 后 {us(rms[1])} μs · 绿灯 <500 μs")
        c.text(.02, .99, subtitle, va="top", transform=c.transAxes, fontsize=8.7,
               bbox=dict(facecolor="white", edgecolor="none", pad=1.1, alpha=.94))
    else:
        c.text(.5, .5, "无有效签名数据", ha="center", transform=c.transAxes)
    c.set_xticks(np.arange(len(keys)), [k.title() for k in keys], fontsize=9)
    c.set_title("C · EIP-712 本地签名", loc="left", fontweight="bold")
    c.set_ylabel("单笔签名（μs，对数轴）")
    c.grid(axis="y", ls="--", alpha=.3)
    return save_figure(fig, out_dir, "ch_server_phase0_latency.png")


def leadlag_chart(ws, replay_rows, out_dir):
    fig = plt.figure(figsize=(16.1, 8.3), layout="constrained")
    grid = fig.add_gridspec(2, 2, width_ratios=[1.32, 1], height_ratios=[3, 1.24])
    a = fig.add_subplot(grid[0, 0])
    live = fig.add_subplot(grid[1, 0])
    b = fig.add_subplot(grid[:, 1])
    fig.suptitle("苏黎世实盘 · 50ms 因果回放与跨所领先", fontsize=17, fontweight="bold")
    series = [
        (L4, "0.0105", "#16A34A", "s", "L4 ≥1.05¢"),
        (L4, "0.0075", "#0EA5E9", "o", "L4 ≥0.75¢"),
        ("Deribit_L1", "0.0075", "#8B5CF6", "^", "Deribit ≥0.75¢"),
        (FULL, "0.0105", "#2563EB", "D", "V4.1 完整 ≥1.05¢"),
        (FULL, "0.0075", "#F59E0B", "v", "V4.1 完整 ≥0.75¢"),
    ]
    x = np.arange(len(HORIZONS))
    lines = 0
    for key, th, color, mark, label in series:
        t = replay_rows[key]["triggers"][th]
        if not t["n"]:
            continue
        a.plot(x, [t[f"m{h}_c"] for h in HORIZONS], marker=mark, color=color,
               linewidth=1.9, label=f"{label} · n={t['n']}")
        lines += 1
    if lines:
        a.legend(loc="upper left", bbox_to_anchor=(0, -.09), ncol=2, fontsize=9, frameon=False)
    else:
        a.text(.5, .5, "无合格触发样本", ha="center", transform=a.transAxes)
    a.axhline(0, ls="--", lw=1, color="#64748B")
    a.set_xticks(x, ["+200ms", "+500ms", "+1s", "+2s", "+5s"])
    a.set_title("A1 · 50ms 回放：方向性中价 Markout", loc="left", fontweight="bold")
    a.set_ylabel("平均中价变动（美分）")
    a.grid(ls="--", alpha=.3)

    live.set_axis_off()
    live.set_title("A2 · 实时 Rust 影子信号：方向性均值 / 有效样本", loc="left", fontweight="bold", fontsize=10)
    groups = sorted(ws["shadow_v4_1"]["by_signal_kind_and_slot_basis"],
                    key=lambda g: (g["joined_mid_slot"], g["kind"]))
    if not groups:
        live.text(.02, .50, "本次无实时影子信号", transform=live.transAxes, fontsize=9)
    else:
        rows = []
        for g in groups:
            slot = "中途加入" if g["joined_mid_slot"] else "观测到开场"
            kind = {"maker_entry": "Maker", "taker_snipe": "Taker"}.get(g["kind"], g["kind"])
            mph = {x["horizon_ms"]: x for x in g["markouts"]}
            def cell(h):
                m = mph.get(h)
                return f"{m['mean']*100:+.2f}¢ / {m['observed']}" if m and m["mean"] is not None else "—"
            rows.append([f"{slot} · {kind}  n={g['count']}", *(cell(h) for h in (180, 500, 1000, 2000, 5000))])
        tbl = live.table(cellText=rows, colLabels=["场次口径 / 信号数", "+180ms", "+500ms", "+1s", "+2s", "+5s"],
                         colWidths=[.26, .148, .148, .148, .148, .148], cellLoc="center", bbox=[0, .10, 1, .77])
        tbl.auto_set_font_size(False)
        tbl.set_fontsize(8.3)
        for (row, col), cell in tbl.get_celld().items():
            cell.set_edgecolor("#E2E8F0")
            cell.set_facecolor("#EAF2FB" if row == 0 else "#F8FAFC" if row % 2 else "white")
            if row == 0:
                cell.set_text_props(weight="bold")

    ll = ws["lead_lag"]
    order = ["btc_15m_up", "binance_spot_bbo", "binance_fut_bbo", "coinbase_ticker"]
    colors = ["#2563EB", "#F59E0B", "#EA580C", "#0EA5E9"]
    followers = [ll["followers"].get(key, {}) for key in order]
    info = [z.get("lag_ms") for z in followers]
    xmax = max([1] + [z["p90"] for z in info if z])
    for i, (z, color) in enumerate(zip(info, colors)):
        if z:
            b.barh(i, z["p50"], height=.47, color=color, alpha=.9)
            b.hlines(i, z["min"], z["p90"], lw=1.1, color="#0F172A")
            b.scatter(z["min"], i, marker="D", color="#16A34A", zorder=4, s=27)
            b.text(z["p90"] + xmax*.02, i, f"P50 {z['p50']:.1f}", va="center", fontsize=9)
        else:
            b.text(xmax*.03, i, "无命中", va="center", fontsize=9)
    b.set_xlim(0, xmax*1.26)
    b.set_yticks(np.arange(4), [f"{VENUE_LABELS[k]}\n{z.get('response_count',0)}/{z.get('baseline_count',0)} 响应"
                                for k, z in zip(order, followers)], fontsize=9)
    b.invert_yaxis()
    b.set_title(f"B · Deribit 跳变后同向响应（{ll['deribit_jumps']} 次）",
                loc="left", fontweight="bold")
    b.set_xlabel("到达差 ms · 柱 P50 / 连线 Min–P90")
    b.grid(axis="x", ls="--", alpha=.3)
    return save_figure(fig, out_dir, "ch_server_phase0_leadlag_shadow.png")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--data-dir", type=Path, default=ROOT / "data_ch_phase0")
    p.add_argument("--image-dir", type=Path, default=ROOT / "docs" / "images")
    args = p.parse_args()
    data = args.data_dir
    ws = read_json(data / "ws16m_summary.json")
    quotes = read_quotes(data / "ws16m_ticks.csv.gz")
    replay_rows, meta = replay(quotes, ws["started_ts_us"], ws["stopped_ts_us"])
    save_json(data / "true_v41_replay.json", replay_rows)
    save_json(data / "true_v41_replay_method.json", meta)
    rest = read_json(data / "t5a_rest.json")
    sign = read_json(data / "t5a_sign.json")
    rms = tuple(chrony_rms_us(data / f"t1_chrony_{phase}.txt") for phase in ("before", "after"))
    print(latency_chart(rest, sign, ws, args.image_dir, rms))
    print(leadlag_chart(ws, replay_rows, args.image_dir))


if __name__ == "__main__":
    main()
