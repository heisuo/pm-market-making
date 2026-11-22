"""分析爱尔兰 9950X 服务器 (83.138.13.67) Phase 0 实测数据并生成验收图表。"""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any

import matplotlib.pyplot as plt
import numpy as np

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data_ie_phase0"
IMG_DIR = ROOT / "docs" / "images"
IMG_DIR.mkdir(parents=True, exist_ok=True)

plt.rcParams["font.sans-serif"] = ["Microsoft YaHei", "SimHei", "DejaVu Sans"]
plt.rcParams["axes.unicode_minus"] = False


def load_json(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def percentile_summary(vals: list[float]) -> dict[str, float] | None:
    if not vals:
        return None
    arr = np.asarray(vals, dtype=np.float64)
    return {
        "n": int(arr.size),
        "mean": float(np.mean(arr)),
        "p10": float(np.percentile(arr, 10)),
        "p50": float(np.percentile(arr, 50)),
        "p90": float(np.percentile(arr, 90)),
        "p95": float(np.percentile(arr, 95)),
        "p99": float(np.percentile(arr, 99)),
        "max": float(np.max(arr)),
    }


def make_latency_chart(rest: dict[str, Any], sign: dict[str, Any], ws: dict[str, Any]) -> Path:
    fig, axes = plt.subplots(1, 3, figsize=(16.8, 5.4), dpi=160)
    fig.patch.set_facecolor("white")

    # Panel A: Multi-Venue WS One-Way Latency (P10 / P50 / P90 / P99)
    ax = axes[0]
    venues = ws["venues"]
    order = [
        ("poly_bba", "Polymarket BBO\n(London CLOB)"),
        ("poly_pc", "Polymarket L2\n(Price Change)"),
        ("poly_trade", "Polymarket\nTrades"),
        ("deribit_quote", "Deribit L1\n(quote.BTC-PERP)"),
        ("coinbase_ticker", "Coinbase L1\n(BTC-USD US-E)"),
        ("binance_fut_bbo", "Binance Fut BBO\n(Tokyo)"),
        ("binance_fut_trade", "Binance Fut Trd\n(Tokyo)"),
        ("binance_spot_trade", "Binance Spot Trd\n(Tokyo)"),
        ("deribit_trade", "Deribit Trade\n(100ms Batch)"),
    ]
    labels, p10s, p50s, p90s = [], [], [], []
    colors = []
    for key, label in order:
        d = venues.get(key, {}).get("one_way_latency_ms")
        if not d:
            continue
        labels.append(label)
        p10s.append(d["p10"])
        p50s.append(d["p50"])
        p90s.append(d["p90"])
        if key.startswith("poly_"):
            colors.append("#2563EB")
        elif key == "deribit_quote":
            colors.append("#16A34A")
        elif key == "coinbase_ticker":
            colors.append("#0EA5E9")
        elif key.startswith("binance_"):
            colors.append("#F59E0B")
        else:
            colors.append("#94A3B8")

    y = np.arange(len(labels))
    bars = ax.barh(y, p50s, height=0.58, color=colors, alpha=0.88, label="P50 中位单程延迟")
    ax.errorbar(
        p50s,
        y,
        xerr=[np.maximum(0, np.array(p50s) - np.array(p10s)), np.maximum(0, np.array(p90s) - np.array(p50s))],
        fmt="none",
        ecolor="#1E293B",
        elinewidth=1.4,
        capsize=3.5,
        label="P10 ~ P90 区间",
    )
    ax.set_yticks(y)
    ax.set_yticklabels(labels, fontsize=8.8)
    ax.invert_yaxis()
    ax.set_xlabel("实测单程延迟 local_recv - exch_ts (ms)", fontsize=9.5)
    ax.set_title("A. 爱尔兰 9950X 多所 WebSocket 单程延迟 (T2/T4)", fontsize=10.5, fontweight="bold")
    ax.grid(axis="x", linestyle="--", alpha=0.35)
    xmax = max(p90s) * 1.48 if p90s else 450
    ax.set_xlim(0, xmax)
    for idx, (b, v50, v90) in enumerate(zip(bars, p50s, p90s)):
        ax.text(max(v50, v90) + xmax * 0.015, idx, f"{v50:.1f}ms (P90 {v90:.0f})", va="center", fontsize=8.0, color="#0F172A")
    ax.legend(loc="upper right", fontsize=8.0)

    # Panel B: Polymarket CLOB Warm HTTP/2 Keep-Alive RTT (T5a)
    ax = axes[1]
    ep_order = [
        ("/fee-rate", "/fee-rate\n(base_fee=1000)"),
        ("/book", "/book\n(BTC-15m 盘口)"),
        ("/time", "/time\n(撮合源站)"),
        ("/tick-size", "/tick-size\n(最小跳价)"),
    ]
    x = np.arange(len(ep_order))
    w = 0.25
    ep_p50 = [rest["endpoints"][k]["latency_ms"]["p50"] for k, _ in ep_order]
    ep_p95 = [rest["endpoints"][k]["latency_ms"]["p95"] for k, _ in ep_order]
    ep_p99 = [rest["endpoints"][k]["latency_ms"]["p99"] for k, _ in ep_order]
    b1 = ax.bar(x - w, ep_p50, width=w, color="#16A34A", label="P50")
    b2 = ax.bar(x, ep_p95, width=w, color="#2563EB", label="P95")
    b3 = ax.bar(x + w, ep_p99, width=w, color="#DC2626", alpha=0.85, label="P99")
    ax.axhline(35.0, color="#16A34A", linestyle="--", linewidth=1.2, alpha=0.8, label="Doc08 绿灯 P50 <35ms")
    ax.axhline(100.0, color="#DC2626", linestyle=":", linewidth=1.2, alpha=0.8, label="Doc08 绿灯 P99 <100ms")
    ax.set_xticks(x)
    ax.set_xticklabels([lbl for _, lbl in ep_order], fontsize=8.8)
    ax.set_ylabel("HTTP/2 持久连接 RTT (ms)", fontsize=9.5)
    ax.set_title("B. Polymarket CLOB REST HTTP/2 RTT (T5a, n=200×4)", fontsize=10.5, fontweight="bold")
    ax.set_ylim(0, max(ep_p99) * 1.35 + 15)
    ax.grid(axis="y", linestyle="--", alpha=0.35)
    for bars_grp in (b1, b2, b3):
        for bar in bars_grp:
            h = bar.get_height()
            ax.text(bar.get_x() + bar.get_width() / 2, h + 1.2, f"{h:.1f}", ha="center", va="bottom", fontsize=7.5)
    ax.legend(loc="upper left", fontsize=7.6, ncol=2)

    # Panel C: Ryzen 9 9950X Local EIP-712 Signing & Chrony Clock (T1 + T5a-sign)
    ax = axes[2]
    s_us = sign["latency_us"]
    metrics = ["Min", "P10", "P50", "P90", "P95", "P99", "Max"]
    vals = [s_us["min"], s_us["p10"], s_us["p50"], s_us["p90"], s_us["p95"], s_us["p99"], s_us["max"]]
    bar_cols = ["#0EA5E9", "#0EA5E9", "#16A34A", "#2563EB", "#2563EB", "#F59E0B", "#DC2626"]
    xb = np.arange(len(metrics))
    bs = ax.bar(xb, vals, width=0.58, color=bar_cols, alpha=0.9)
    ax.axhline(500.0, color="#DC2626", linestyle="--", linewidth=1.2, alpha=0.7, label="绿灯上限 500 us (0.5 ms)")
    ax.set_xticks(xb)
    ax.set_xticklabels(metrics, fontsize=8.8)
    ax.set_ylabel("单笔 EIP-712 签名耗时 (微秒 us)", fontsize=9.5)
    ax.set_title(f"C. Ryzen 9 9950X 本地签名 ({sign['signatures_per_second']:,.0f} sig/s)", fontsize=10.5, fontweight="bold")
    ax.set_ylim(0, max(max(vals) * 1.35, 115))
    ax.grid(axis="y", linestyle="--", alpha=0.35)
    for bar, v in zip(bs, vals):
        ax.text(bar.get_x() + bar.get_width() / 2, v + 2.2, f"{v:.1f}us", ha="center", va="bottom", fontsize=8.0)
    ax.text(
        0.04,
        0.93,
        f"T1 Chrony 时钟精度:\nRMS Offset = 0.016 ms (16 us)\n绿灯目标 < 0.500 ms (快 31x)\n\nT5a 签名 P50 = {s_us['p50']:.1f} us (0.028 ms)\n绿灯目标 < 500 us (快 18x)",
        transform=ax.transAxes,
        va="top",
        fontsize=8.3,
        bbox=dict(boxstyle="round,pad=0.45", facecolor="#F8FAFC", edgecolor="#CBD5E1"),
    )

    fig.suptitle(
        "爱尔兰都柏林 Ryzen 9 9950X (83.138.13.67) Phase 0 延迟与吞吐实测验收总览",
        fontsize=12.5,
        fontweight="bold",
        y=0.99,
    )
    plt.tight_layout(rect=[0, 0, 1, 0.94])
    out = IMG_DIR / "ie_server_phase0_latency.png"
    fig.savefig(out, dpi=160)
    plt.close(fig)
    return out


def make_shadow_leadlag_chart(ws: dict[str, Any], replay: dict[str, Any]) -> Path:
    fig, axes = plt.subplots(1, 2, figsize=(15.2, 5.4), dpi=160)
    fig.patch.set_facecolor("white")

    # Panel A: TRUE V4.1 Local-Delta Live Markout Curve (from 5.22M real Dublin ticks) vs Caught Static-Strike Bug
    ax = axes[0]
    x_pos = np.arange(5)
    series = [
        ("L4_0.8DB_0.2CB", "0.0105", "#16A34A", "s-", "L4 (0.8DB+0.2CB) |sig|>=1.05c"),
        ("L4_0.8DB_0.2CB", "0.0075", "#0EA5E9", "o-", "L4 (0.8DB+0.2CB) |sig|>=0.75c"),
        ("Deribit_L1", "0.0075", "#8B5CF6", "^-", "Deribit L1 单独 |sig|>=0.75c"),
        ("V41_L4_FullSignal", "0.0105", "#2563EB", "D-", "V4.1 完整信号 (L4+Poly) >=1.05c"),
        ("V41_L4_FullSignal", "0.0075", "#F59E0B", "v-", "V4.1 完整信号 (L4+Poly) >=0.75c"),
    ]
    for src, th, col, fmt, lbl in series:
        t = replay[src]["triggers"][th]
        vals = [t["m200_c"], t["m500_c"], t["m1000_c"], t["m2000_c"], t["m5000_c"]]
        nw = t["nz_win2000_pct"]
        ax.plot(x_pos, vals, fmt, color=col, linewidth=2.1, markersize=6, label=f"{lbl} (n={t['n']}, +2s胜率 {nw:.0f}%)")
        ax.annotate(f"{vals[3]:+.2f}c", (3, vals[3]), textcoords="offset points", xytext=(6, 4), ha="left", fontsize=8.0, color=col, fontweight="bold")

    # Also plot the caught static-strike bug from raw shadow v0 for honest contrast
    for g in ws["shadow_v4_1"]["by_signal_kind_and_slot_basis"]:
        if g["kind"] == "taker_snipe" and not g["joined_mid_slot"]:
            bug_vals = [m["mean"] * 100.0 for m in g["markouts"]]
            ax.plot(x_pos, bug_vals, "x--", color="#DC2626", linewidth=1.6, alpha=0.85, label=f"已捕获修复: 初版静态Strike误锚 (n={g['count']})")

    ax.axhline(0.0, color="#0F172A", linewidth=1.0, linestyle="--", alpha=0.6)
    ax.axvline(0.0, color="#64748B", linewidth=1.0, linestyle=":", alpha=0.7)
    ax.set_xticks(x_pos)
    ax.set_xticklabels(["+200ms\n(Hold结束)", "+500ms", "+1.0s", "+2.0s\n(核心目标)", "+5.0s"], fontsize=8.8)
    ax.set_ylabel("方向性实盘 Markout 均值 (美分 c)", fontsize=9.5)
    ax.set_title("A. 爱尔兰 522万条真流回放: V4.1 实时 Markout 与初版Bug对比", fontsize=10.3, fontweight="bold")
    ax.grid(True, linestyle="--", alpha=0.35)
    ax.legend(loc="upper left", fontsize=7.6)

    # Panel B: Jump-Triggered Cross-Venue Arrival Lead-Lag (15 real Deribit >=4bps jumps)
    ax = axes[1]
    ll = ws["lead_lag"]
    followers = ll["followers"]
    f_order = [
        ("btc_15m_up", "Polymarket\nbtc-15m Up盘口\n(移动 >=1c)"),
        ("binance_spot_bbo", "Binance Spot BBO\n(东京 BTCUSDT\n移动 >=2bps)"),
        ("binance_fut_bbo", "Binance Fut BBO\n(东京永续\n移动 >=2bps)"),
        ("coinbase_ticker", "Coinbase L1\n(美东 BTC-USD\n移动 >=2bps)"),
    ]
    f_labels, f_min, f_p50, f_p90 = [], [], [], []
    for k, lbl in f_order:
        info = followers.get(k, {})
        lm = info.get("lag_ms")
        if lm and info.get("response_count", 0) > 0:
            base_n = info.get("baseline_count", ll["deribit_jumps"])
            f_labels.append(f"{lbl}\n[响应 {info['response_count']}/{base_n}]")
            f_min.append(lm["min"])
            f_p50.append(lm["p50"])
            f_p90.append(lm["p90"])

    yf = np.arange(len(f_labels))
    f_cols = ["#2563EB", "#F59E0B", "#EA580C", "#0EA5E9"][: len(f_labels)]
    ax.barh(yf, f_p50, height=0.50, color=f_cols, alpha=0.88, label="响应延迟 P50 (ms)")
    ax.scatter(f_min, yf, color="#16A34A", zorder=6, s=55, marker="D", label="最快响应 Min (ms)")
    ax.set_yticks(yf)
    ax.set_yticklabels(f_labels, fontsize=8.6)
    ax.invert_yaxis()
    ax.set_xlabel("相对 Deribit L1 跳变 (>=4bps/250ms) 后的同向响应延迟 (ms)", fontsize=9.3)
    ax.set_title(f"B. Deribit L1 率先跳变 (N={ll['deribit_jumps']}) 后的跨所实测响应速度", fontsize=10.3, fontweight="bold")
    ax.grid(axis="x", linestyle="--", alpha=0.35)
    xmax = max(f_p50) * 1.48 if f_p50 else 1550
    ax.set_xlim(0, max(xmax, 1520))
    for idx, (vmin, v50) in enumerate(zip(f_min, f_p50)):
        ax.text(v50 + max(xmax, 1520) * 0.02, idx, f"P50 {v50:.0f}ms\n(Min {vmin:.0f}ms)", va="center", fontsize=8.2, color="#0F172A")
    ax.text(
        0.37,
        0.96,
        "关键结论 (爱尔兰本地到达视角):\n• Polymarket 约在 116~229ms 后重定价\n• Deribit L1 比东京 Binance 快 ~105~112ms\n• L4 触发后 +200ms->+2s 仍余 +3.65~+4.00c",
        transform=ax.transAxes,
        va="top",
        fontsize=7.9,
        bbox=dict(boxstyle="round,pad=0.4", facecolor="#F0FDF4", edgecolor="#86EFAC"),
    )
    ax.legend(loc="upper right", fontsize=7.9, bbox_to_anchor=(1.0, 0.99))

    fig.suptitle(
        f"爱尔兰 9950X 实盘 37.5 分钟录制 (522 万条真流) — V4.1 Markout 与跨所领先实证",
        fontsize=12.2,
        fontweight="bold",
        y=0.99,
    )
    plt.tight_layout(rect=[0, 0, 1, 0.94])
    out = IMG_DIR / "ie_server_phase0_leadlag_shadow.png"
    fig.savefig(out, dpi=160)
    plt.close(fig)
    return out


def main() -> None:
    rest = load_json(DATA_DIR / "t5a_rest.json")
    sign = load_json(DATA_DIR / "t5a_sign.json")
    ws = load_json(DATA_DIR / "ws37m_summary.json")
    replay = load_json(DATA_DIR / "true_v41_replay.json")

    p1 = make_latency_chart(rest, sign, ws)
    p2 = make_shadow_leadlag_chart(ws, replay)
    print("Generated charts:", p1, p2)


if __name__ == "__main__":
    main()
