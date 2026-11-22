"""
高频量化做市可视化图表生成器（零外部依赖，纯 Python 3 标准库生成高质量 SVG）
运行方式：
    python scripts/generate_charts.py
输出目录：
    charts/*.svg
"""

from __future__ import annotations

import math
import random
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CHARTS_DIR = ROOT / "charts"
CHARTS_DIR.mkdir(parents=True, exist_ok=True)

FONT = "'Microsoft YaHei', 'PingFang SC', 'Segoe UI', Arial, sans-serif"
MONO = "'Cascadia Code', 'Consolas', 'Courier New', monospace"

# 配色方案（学术/量化研究浅色主题，兼容深浅色 Markdown 预览器）
C = {
    "bg": "#FFFFFF",
    "panel": "#F8FAFC",
    "border": "#CBD5E1",
    "grid": "#E2E8F0",
    "text": "#0F172A",
    "subtext": "#475569",
    "muted": "#94A3B8",
    "bid": "#10B981",       # 买单/盈利/健康 - 翠绿
    "bid_fill": "#D1FAE5",
    "ask": "#EF4444",       # 卖单/亏损/毒流量 - 玫红
    "ask_fill": "#FEE2E2",
    "blue": "#2563EB",      # 公允价/领先所/AS策略 - 亮蓝
    "blue_fill": "#DBEAFE",
    "amber": "#D97706",     # 延迟/警告/保留价 - 琥珀
    "amber_fill": "#FEF3C7",
    "violet": "#7C3AED",    # 返佣/次要指标 - 紫
    "violet_fill": "#EDE9FE",
    "slate": "#334155",
}


def esc(text: str) -> str:
    return (
        text.replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace('"', "&quot;")
    )


def svg_header(w: int, h: int, title: str, subtitle: str) -> list[str]:
    return [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}" viewBox="0 0 {w} {h}">',
        "<defs>",
        '  <marker id="arrow-blue" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">',
        f'    <path d="M 0 1 L 10 5 L 0 9 z" fill="{C["blue"]}"/>',
        "  </marker>",
        '  <marker id="arrow-red" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">',
        f'    <path d="M 0 1 L 10 5 L 0 9 z" fill="{C["ask"]}"/>',
        "  </marker>",
        '  <marker id="arrow-amber" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">',
        f'    <path d="M 0 1 L 10 5 L 0 9 z" fill="{C["amber"]}"/>',
        "  </marker>",
        '  <marker id="arrow-green" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">',
        f'    <path d="M 0 1 L 10 5 L 0 9 z" fill="{C["bid"]}"/>',
        "  </marker>",
        "</defs>",
        f'<rect x="0" y="0" width="{w}" height="{h}" rx="12" fill="{C["bg"]}" stroke="{C["border"]}" stroke-width="1.2"/>',
        f'<text x="36" y="42" font-family="{FONT}" font-size="22" font-weight="700" fill="{C["text"]}">{esc(title)}</text>',
        f'<text x="36" y="66" font-family="{FONT}" font-size="13.5" fill="{C["subtext"]}">{esc(subtitle)}</text>',
        f'<line x1="36" y1="80" x2="{w - 36}" y2="80" stroke="{C["grid"]}" stroke-width="1.2"/>',
    ]


def svg_footer(parts: list[str], w: int, h: int, note: str) -> str:
    parts.append(
        f'<text x="36" y="{h - 18}" font-family="{FONT}" font-size="11.5" fill="{C["muted"]}">{esc(note)}</text>'
    )
    parts.append("</svg>")
    return "\n".join(parts)


def polyline_pts(xs: list[float], ys: list[float]) -> str:
    return " ".join(f"{x:.1f},{y:.1f}" for x, y in zip(xs, ys))


def map_val(v: float, vmin: float, vmax: float, pmin: float, pmax: float) -> float:
    if vmax == vmin:
        return (pmin + pmax) / 2
    return pmin + (v - vmin) / (vmax - vmin) * (pmax - pmin)


# ==============================================================================
# 图 1：订单簿深度、Bid/Ask、Spread 与 Micro-Price 直观图解
# ==============================================================================
def chart_01_orderbook_and_spread() -> None:
    w, h = 1040, 580
    p = svg_header(
        w,
        h,
        "图 1：限价订单簿（CLOB）结构、买卖价差与微价格（Micro-Price）",
        "买一厚、卖一薄时，虽然中间价在正中，但微价格会偏向卖一，预示短期价格更可能向上突破",
    )

    # 左侧面板：订单簿深度直方图
    px, py, pw, ph = 50, 108, 600, 395
    p.append(f'<rect x="{px}" y="{py}" width="{pw}" height="{ph}" rx="8" fill="{C["panel"]}" stroke="{C["grid"]}"/>')
    p.append(f'<text x="{px + 18}" y="{py + 28}" font-family="{FONT}" font-size="15" font-weight="700" fill="{C["text"]}">订单簿档位挂单量分布（示例标的）</text>')

    # 模拟买卖各 5 档
    bids = [(99.95, 38), (99.96, 52), (99.97, 45), (99.98, 66), (99.99, 120)]  # 买一极厚
    asks = [(100.01, 25), (100.02, 58), (100.03, 74), (100.04, 62), (100.05, 85)]  # 卖一很薄

    plot_x0, plot_x1 = px + 55, px + pw - 25
    plot_y0, plot_y1 = py + 65, py + ph - 55
    max_vol = 140

    # 网格线
    for vol in [0, 35, 70, 105, 140]:
        gy = map_val(vol, 0, max_vol, plot_y1, plot_y0)
        p.append(f'<line x1="{plot_x0}" y1="{gy:.1f}" x2="{plot_x1}" y2="{gy:.1f}" stroke="{C["grid"]}" stroke-dasharray="4 4"/>')
        p.append(f'<text x="{plot_x0 - 8}" y="{gy + 4:.1f}" text-anchor="end" font-family="{MONO}" font-size="11" fill="{C["subtext"]}">{vol}</text>')
    p.append(f'<text x="{px + 16}" y="{plot_y0 - 12}" font-family="{FONT}" font-size="11.5" fill="{C["subtext"]}">挂单量</text>')

    # 价格映射 99.945 .. 100.055
    pmin, pmax = 99.942, 100.058
    bar_w = 34

    # 绘制买盘
    for price, vol in bids:
        cx = map_val(price, pmin, pmax, plot_x0, plot_x1)
        by = map_val(vol, 0, max_vol, plot_y1, plot_y0)
        bh = plot_y1 - by
        fill = C["bid"] if price == 99.99 else "#6EE7B7"
        p.append(f'<rect x="{cx - bar_w/2:.1f}" y="{by:.1f}" width="{bar_w}" height="{bh:.1f}" rx="4" fill="{fill}" stroke="{C["bid"]}" stroke-width="1"/>')
        p.append(f'<text x="{cx:.1f}" y="{by - 6:.1f}" text-anchor="middle" font-family="{MONO}" font-size="11" font-weight="700" fill="{C["slate"]}">{vol}</text>')
        p.append(f'<text x="{cx:.1f}" y="{plot_y1 + 18}" text-anchor="middle" font-family="{MONO}" font-size="10.5" fill="{C["subtext"]}">{price:.2f}</text>')

    # 绘制卖盘
    for price, vol in asks:
        cx = map_val(price, pmin, pmax, plot_x0, plot_x1)
        by = map_val(vol, 0, max_vol, plot_y1, plot_y0)
        bh = plot_y1 - by
        fill = C["ask"] if price == 100.01 else "#FCA5A5"
        p.append(f'<rect x="{cx - bar_w/2:.1f}" y="{by:.1f}" width="{bar_w}" height="{bh:.1f}" rx="4" fill="{fill}" stroke="{C["ask"]}" stroke-width="1"/>')
        p.append(f'<text x="{cx:.1f}" y="{by - 6:.1f}" text-anchor="middle" font-family="{MONO}" font-size="11" font-weight="700" fill="{C["slate"]}">{vol}</text>')
        p.append(f'<text x="{cx:.1f}" y="{plot_y1 + 18}" text-anchor="middle" font-family="{MONO}" font-size="10.5" fill="{C["subtext"]}">{price:.2f}</text>')

    # Mid-Price & Micro-Price 竖线
    mid_x = map_val(100.00, pmin, pmax, plot_x0, plot_x1)
    # Micro-Price = (99.99*25 + 100.01*120) / (120+25) = 100.00655
    micro_p = (99.99 * 25 + 100.01 * 120) / (120 + 25)
    micro_x = map_val(micro_p, pmin, pmax, plot_x0, plot_x1)
    bid1_x = map_val(99.99, pmin, pmax, plot_x0, plot_x1)
    ask1_x = map_val(100.01, pmin, pmax, plot_x0, plot_x1)

    # Spread 区间底色
    p.append(f'<rect x="{bid1_x + bar_w/2:.1f}" y="{plot_y0}" width="{ask1_x - bid1_x - bar_w:.1f}" height="{plot_y1 - plot_y0}" fill="{C["amber_fill"]}" opacity="0.55"/>')
    p.append(f'<line x1="{mid_x:.1f}" y1="{plot_y0}" x2="{mid_x:.1f}" y2="{plot_y1}" stroke="{C["slate"]}" stroke-width="2" stroke-dasharray="6 4"/>')
    p.append(f'<line x1="{micro_x:.1f}" y1="{plot_y0 + 18}" x2="{micro_x:.1f}" y2="{plot_y1}" stroke="{C["blue"]}" stroke-width="2.5"/>')

    # Spread 双向箭头标注
    p.append(f'<line x1="{bid1_x:.1f}" y1="{plot_y0 + 8}" x2="{ask1_x:.1f}" y2="{plot_y0 + 8}" stroke="{C["amber"]}" stroke-width="2" marker-start="url(#arrow-amber)" marker-end="url(#arrow-amber)"/>')
    p.append(f'<rect x="{mid_x - 62:.1f}" y="{plot_y0 - 20}" width="124" height="22" rx="4" fill="{C["amber_fill"]}" stroke="{C["amber"]}"/>')
    p.append(f'<text x="{mid_x:.1f}" y="{plot_y0 - 5}" text-anchor="middle" font-family="{FONT}" font-size="11.5" font-weight="700" fill="{C["amber"]}">价差 Spread = 0.02</text>')

    # Mid & Micro 标注
    p.append(f'<text x="{mid_x - 6:.1f}" y="{plot_y1 + 38}" text-anchor="end" font-family="{FONT}" font-size="11.5" font-weight="700" fill="{C["slate"]}">中间价 100.00</text>')
    p.append(f'<text x="{micro_x + 6:.1f}" y="{plot_y1 + 38}" text-anchor="start" font-family="{FONT}" font-size="11.5" font-weight="700" fill="{C["blue"]}">微价格 {micro_p:.4f}</text>')

    # 右侧解释卡片
    rx, ry, rw = 678, 108, 312
    cards = [
        (
            "1. Maker vs Taker",
            C["bid_fill"],
            C["bid"],
            [
                "• Maker（挂单）：停留在盘口提供流动性",
                "  （如在 99.99 挂买单、100.01 挂卖单）",
                "• Taker（吃单）：直接吃掉买一/卖一，",
                "  立刻成交，但要付价差 + 手续费。",
            ],
        ),
        (
            "2. 买卖价差（Spread）= 收入来源",
            C["amber_fill"],
            C["amber"],
            [
                "• Spread = Best Ask - Best Bid = 0.02",
                "• 做市商理想情况：99.99 接到买单，",
                "  100.01 卖出，一轮稳赚 0.02（2 bps）。",
                "• 难点：成交后价格可能瞬间跑飞！",
            ],
        ),
        (
            "3. 为什么 Micro-Price 更准确？",
            C["blue_fill"],
            C["blue"],
            [
                "• 中间价只看价格：(99.99+100.01)/2 = 100.00",
                "• 微价格加权挂单量：",
                "  (99.99×25 + 100.01×120) / 145 = 100.0066",
                "• 买一厚(120)卖一薄(25) → 卖一很快",
                "  会被吃光，真实公允价更贴近 100.01。",
            ],
        ),
    ]
    cy = ry
    for title_c, bg_c, bd_c, lines in cards:
        ch = 36 + len(lines) * 20 + 10
        p.append(f'<rect x="{rx}" y="{cy}" width="{rw}" height="{ch}" rx="8" fill="{bg_c}" stroke="{bd_c}" stroke-width="1.2"/>')
        p.append(f'<text x="{rx + 14}" y="{cy + 24}" font-family="{FONT}" font-size="13.5" font-weight="700" fill="{C["text"]}">{esc(title_c)}</text>')
        for i, ln in enumerate(lines):
            p.append(f'<text x="{rx + 14}" y="{cy + 46 + i * 20}" font-family="{FONT}" font-size="12" fill="{C["slate"]}">{esc(ln)}</text>')
        cy += ch + 14

    out = CHARTS_DIR / "01_orderbook_and_spread.svg"
    out.write_text(svg_footer(p, w, h, "说明：买一/卖一柱体高亮显示；微价格（Micro-Price）是做市商估计超短期公允价的基础因子之一。"), encoding="utf-8")


# ==============================================================================
# 图 2：200ms 延迟下的“毒流量”收割全过程时间轴
# ==============================================================================
def chart_02_adverse_selection_200ms() -> None:
    w, h = 1040, 580
    p = svg_header(
        w,
        h,
        "图 2：200ms 延迟下“毒流量（Toxic Flow）”是如何收割慢做市商的？",
        "对比付费低延迟账户 vs 200ms 免费标准账户：当领先市场（Binance）价格跳涨时，慢一步撤单就会被套利者精准打穿",
    )

    # 时间轴坐标 0ms -> 300ms
    tx0, tx1 = 190, 960
    tmax = 300.0

    def tx(ms: float) -> float:
        return map_val(ms, 0, tmax, tx0, tx1)

    # 背景网格
    for ms in [0, 50, 100, 150, 200, 250, 300]:
        x = tx(ms)
        p.append(f'<line x1="{x:.1f}" y1="110" x2="{x:.1f}" y2="480" stroke="{C["grid"]}" stroke-dasharray="4 4"/>')
        p.append(f'<text x="{x:.1f}" y="102" text-anchor="middle" font-family="{MONO}" font-size="12" font-weight="700" fill="{C["subtext"]}">t = {ms} ms</text>')

    # 三条泳道
    lanes = [
        ("领先市场\n(Binance)", 155, C["blue_fill"], C["blue"]),
        ("付费快速做市商\n(延迟 ~15ms)", 275, C["bid_fill"], C["bid"]),
        ("免费标准账户\n(延迟 200ms)", 405, C["ask_fill"], C["ask"]),
    ]

    for label, ly, fill_c, stroke_c in lanes:
        p.append(f'<rect x="36" y="{ly - 42}" width="138" height="84" rx="8" fill="{fill_c}" stroke="{stroke_c}" stroke-width="1.2"/>')
        lns = label.split("\n")
        p.append(f'<text x="105" y="{ly - 6}" text-anchor="middle" font-family="{FONT}" font-size="13.5" font-weight="700" fill="{C["text"]}">{esc(lns[0])}</text>')
        p.append(f'<text x="105" y="{ly + 16}" text-anchor="middle" font-family="{FONT}" font-size="11.5" fill="{C["slate"]}">{esc(lns[1])}</text>')
        p.append(f'<line x1="{tx0}" y1="{ly}" x2="{tx1}" y2="{ly}" stroke="{stroke_c}" stroke-width="2.5" opacity="0.45"/>')

    # 泳道 1：Binance 价格跳涨
    p.append(f'<circle cx="{tx(10):.1f}" cy="155" r="8" fill="{C["blue"]}"/>')
    p.append(f'<rect x="{tx(10) - 5:.1f}" y="116" width="225" height="28" rx="6" fill="{C["blue_fill"]}" stroke="{C["blue"]}"/>')
    p.append(f'<text x="{tx(10) + 107:.1f}" y="135" text-anchor="middle" font-family="{FONT}" font-size="12" font-weight="700" fill="{C["blue"]}">大买单扫盘！价格 100.00 → 100.12</text>')

    # 泳道 2：付费做市商 25ms 撤单，35ms 改价重挂
    p.append(f'<circle cx="{tx(25):.1f}" cy="275" r="8" fill="{C["bid"]}"/>')
    p.append(f'<rect x="{tx(25) - 10:.1f}" y="226" width="175" height="36" rx="6" fill="{C["bid_fill"]}" stroke="{C["bid"]}"/>')
    p.append(f'<text x="{tx(25) + 77:.1f}" y="241" text-anchor="middle" font-family="{FONT}" font-size="11.5" font-weight="700" fill="{C["text"]}">25ms：立刻撤掉 100.02 卖单</text>')
    p.append(f'<text x="{tx(25) + 77:.1f}" y="256" text-anchor="middle" font-family="{FONT}" font-size="11" fill="{C["bid"]}">成功逃生，0 亏损 ✓</text>')

    p.append(f'<circle cx="{tx(85):.1f}" cy="275" r="7" fill="{C["bid"]}"/>')
    p.append(f'<rect x="{tx(85) + 8:.1f}" y="288" width="215" height="32" rx="6" fill="{C["panel"]}" stroke="{C["bid"]}"/>')
    p.append(f'<text x="{tx(85) + 115:.1f}" y="308" text-anchor="middle" font-family="{FONT}" font-size="11.5" fill="{C["slate"]}">同时可发 Taker 吃掉慢账户的便宜单</text>')

    # 泳道 3：免费账户 20ms 发出撤单，但要等到 220ms 才生效！
    # 危险窗口阴影 (20ms -> 220ms)
    p.append(f'<rect x="{tx(20):.1f}" y="368" width="{tx(220) - tx(20):.1f}" height="74" rx="6" fill="{C["ask_fill"]}" opacity="0.6" stroke="{C["ask"]}" stroke-dasharray="5 3"/>')
    p.append(f'<text x="{tx(120):.1f}" y="384" text-anchor="middle" font-family="{FONT}" font-size="12" font-weight="700" fill="{C["ask"]}">200ms 撤单在途危险窗口（裸露在盘口）</text>')

    p.append(f'<circle cx="{tx(20):.1f}" cy="405" r="7" fill="{C["amber"]}"/>')
    p.append(f'<text x="{tx(20):.1f}" y="458" text-anchor="middle" font-family="{FONT}" font-size="11.5" font-weight="700" fill="{C["amber"]}">20ms：发出撤单请求</text>')

    # 85ms 被套利者打穿
    p.append(f'<line x1="{tx(85):.1f}" y1="283" x2="{tx(85):.1f}" y2="395" stroke="{C["ask"]}" stroke-width="2.2" stroke-dasharray="4 3" marker-end="url(#arrow-red)"/>')
    p.append(f'<circle cx="{tx(85):.1f}" cy="405" r="9" fill="{C["ask"]}"/>')
    p.append(f'<rect x="{tx(85) + 14:.1f}" y="392" width="232" height="44" rx="6" fill="#FFFFFF" stroke="{C["ask"]}" stroke-width="1.5"/>')
    p.append(f'<text x="{tx(85) + 130:.1f}" y="410" text-anchor="middle" font-family="{FONT}" font-size="12" font-weight="700" fill="{C["ask"]}">85ms：100.02 旧卖单被 Taker 吃光！</text>')
    p.append(f'<text x="{tx(85) + 130:.1f}" y="427" text-anchor="middle" font-family="{FONT}" font-size="11" fill="{C["slate"]}">真实价已到 100.12 → 瞬间浮亏 -0.10</text>')

    # 220ms 撤单才到达，已晚
    p.append(f'<circle cx="{tx(220):.1f}" cy="405" r="7" fill="{C["muted"]}"/>')
    p.append(f'<rect x="{tx(220) + 12:.1f}" y="382" width="198" height="44" rx="6" fill="{C["panel"]}" stroke="{C["border"]}"/>')
    p.append(f'<text x="{tx(220) + 111:.1f}" y="400" text-anchor="middle" font-family="{FONT}" font-size="11.5" font-weight="700" fill="{C["subtext"]}">220ms：撤单请求终于到达</text>')
    p.append(f'<text x="{tx(220) + 111:.1f}" y="417" text-anchor="middle" font-family="{FONT}" font-size="10.8" fill="{C["muted"]}">订单早已成交，撤单报错失效</text>')

    # 底部防守要点横幅
    p.append(f'<rect x="36" y="492" width="{w - 72}" height="52" rx="8" fill="{C["amber_fill"]}" stroke="{C["amber"]}"/>')
    p.append(f'<text x="54" y="514" font-family="{FONT}" font-size="13" font-weight="700" fill="{C["text"]}">慢做市商的生存法则（Lighter 实战核心）：</text>')
    p.append(f'<text x="54" y="534" font-family="{FONT}" font-size="12" fill="{C["slate"]}">既然无法在 200ms 内跑赢对手，就必须：① 提前预判领先所微动并优先撤单；② 适当拉宽报价远离“必死区间”；③ 宁可少成交，绝不硬接毒流量。</text>')

    out = CHARTS_DIR / "02_adverse_selection_200ms.svg"
    out.write_text(svg_footer(p, w, h, "说明：毒流量（Toxic Flow）本质上是信息不对称导致的逆向选择，成交时往往正是你报价过时的瞬间。"), encoding="utf-8")


# ==============================================================================
# 图 3：Markout 曲线对比（健康做市 vs 毒流量收割 vs 返佣套利）
# ==============================================================================
def chart_03_markout_curves() -> None:
    w, h = 1040, 580
    p = svg_header(
        w,
        h,
        "图 3：成交后 Markout 曲线——诊断你是在赚价差，还是在被毒流量暴打",
        "横轴为成交后的时间窗口（0s 到 30s），纵轴为每笔成交相对成交价的累计平均收益（单位：bps）",
    )

    x0, x1, y0, y1 = 90, 720, 115, 485
    p.append(f'<rect x="{x0}" y="{y0}" width="{x1 - x0}" height="{y1 - y0}" rx="6" fill="{C["panel"]}" stroke="{C["grid"]}"/>')

    # 时间点（非线性刻度以凸显毫秒/秒级变化）
    labels = ["成交瞬间", "100ms", "500ms", "1s", "5s", "15s", "30s"]
    xs = [map_val(i, 0, len(labels) - 1, x0 + 20, x1 - 20) for i in range(len(labels))]

    ymin, ymax = -3.0, 2.5

    # Y轴网格
    for yv in [-3.0, -2.0, -1.0, 0.0, 1.0, 2.0]:
        yy = map_val(yv, ymin, ymax, y1, y0)
        sw = 2.0 if yv == 0.0 else 1.0
        col = C["slate"] if yv == 0.0 else C["grid"]
        dash = "" if yv == 0.0 else ' stroke-dasharray="4 4"'
        p.append(f'<line x1="{x0}" y1="{yy:.1f}" x2="{x1}" y2="{yy:.1f}" stroke="{col}" stroke-width="{sw}"{dash}/>')
        p.append(f'<text x="{x0 - 12}" y="{yy + 4:.1f}" text-anchor="end" font-family="{MONO}" font-size="11.5" fill="{C["subtext"]}">{yv:+.1f}</text>')

    p.append(f'<text x="{x0 - 48}" y="{(y0 + y1)/2:.1f}" text-anchor="middle" transform="rotate(-90 {x0 - 48} {(y0 + y1)/2:.1f})" font-family="{FONT}" font-size="12.5" font-weight="700" fill="{C["text"]}">平均 Markout 收益（bps）</text>')

    for lx, lb in zip(xs, labels):
        p.append(f'<line x1="{lx:.1f}" y1="{y0}" x2="{lx:.1f}" y2="{y1}" stroke="{C["grid"]}" stroke-dasharray="3 4"/>')
        p.append(f'<text x="{lx:.1f}" y="{y1 + 22}" text-anchor="middle" font-family="{FONT}" font-size="11.5" fill="{C["subtext"]}">{lb}</text>')

    # 三条典型曲线（起点都在半个价差 +1.5 bps，成交瞬间账面先赚半个价差）
    # 1. 健康做市（轻微逆向选择后稳定正收益）
    healthy = [1.5, 1.25, 1.05, 0.92, 0.85, 0.82, 0.80]
    # 2. 返佣/积分型做市（裸 Markout 微亏 -0.4 bps，但加上 +0.8 bps 返佣后整体盈利）
    rebate_raw = [1.5, 0.65, 0.15, -0.15, -0.35, -0.42, -0.45]
    # 3. 慢速被毒流量收割（100ms~1s 断崖式暴跌，彻底击穿 0 轴）
    toxic = [1.5, 0.10, -1.10, -1.85, -2.35, -2.45, -2.50]

    series = [
        (healthy, C["bid"], "健康做市（净正收益 +0.8 bps）", 3.0, ""),
        (rebate_raw, C["violet"], "返佣/积分型（裸 Markout -0.45 bps）", 2.6, "8 4"),
        (toxic, C["ask"], "毒流量重灾区（被抢跑至 -2.5 bps）", 3.0, ""),
    ]

    for vals, col, _, sw, dash in series:
        ys = [map_val(v, ymin, ymax, y1, y0) for v in vals]
        da = f' stroke-dasharray="{dash}"' if dash else ""
        p.append(f'<polyline fill="none" stroke="{col}" stroke-width="{sw}"{da} points="{polyline_pts(xs, ys)}"/>')
        for cx, cy in zip(xs, ys):
            p.append(f'<circle cx="{cx:.1f}" cy="{cy:.1f}" r="4.2" fill="#FFFFFF" stroke="{col}" stroke-width="2.2"/>')

    # 标注起点：半个价差
    y_start = map_val(1.5, ymin, ymax, y1, y0)
    p.append(f'<rect x="{xs[0] + 10:.1f}" y="{y_start - 32:.1f}" width="185" height="24" rx="5" fill="{C["amber_fill"]}" stroke="{C["amber"]}"/>')
    p.append(f'<text x="{xs[0] + 102:.1f}" y="{y_start - 16:.1f}" text-anchor="middle" font-family="{FONT}" font-size="11.5" font-weight="700" fill="{C["amber"]}">起点 = 赚取半个价差 (+1.5 bps)</text>')

    # 右侧解读面板
    rx = 744
    rw = 260
    notes = [
        ("健康做市（绿线）", C["bid_fill"], C["bid"], [
            "成交后虽然略被逆向选择",
            "吃掉 0.7 bps，但 5 秒后",
            "稳住在 +0.8 bps 以上，",
            "说明撤单够快、选品合理。",
        ]),
        ("返佣驱动型（紫虚线）", C["violet_fill"], C["violet"], [
            "裸做市亏 -0.45 bps，但",
            "如果交易所给 +1.0 bps",
            "Maker 返佣，净赚 +0.55。",
            "风险：一旦取消返佣即亏。",
        ]),
        ("毒流量收割（红线）", C["ask_fill"], C["ask"], [
            "前 500ms 暴跌 2.6 bps！",
            "说明每笔成交都是对手看",
            "准方向来吃你的过时挂单，",
            "必须立刻提速、拉宽价差",
            "或直接放弃该标的。",
        ]),
    ]
    cy = 115
    for t_c, bg_c, bd_c, lns in notes:
        ch = 34 + len(lns) * 19 + 10
        p.append(f'<rect x="{rx}" y="{cy}" width="{rw}" height="{ch}" rx="8" fill="{bg_c}" stroke="{bd_c}" stroke-width="1.2"/>')
        p.append(f'<text x="{rx + 12}" y="{cy + 22}" font-family="{FONT}" font-size="13" font-weight="700" fill="{C["text"]}">{esc(t_c)}</text>')
        for i, ln in enumerate(lns):
            p.append(f'<text x="{rx + 12}" y="{cy + 42 + i * 19}" font-family="{FONT}" font-size="11.8" fill="{C["slate"]}">{esc(ln)}</text>')
        cy += ch + 14

    out = CHARTS_DIR / "03_markout_curves.svg"
    out.write_text(svg_footer(p, w, h, "计算公式：买单 Markout(Δt) = (Mid_{t+Δt} - FillPrice) / FillPrice × 10000 bps；卖单取相反数。"), encoding="utf-8")


# ==============================================================================
# 图 4：Avellaneda-Stoikov 模型：库存偏斜（Skew）与波动率价差（Spread）双联图
# ==============================================================================
def chart_04_as_inventory_skew() -> None:
    w, h = 1040, 580
    p = svg_header(
        w,
        h,
        "图 4：Avellaneda-Stoikov 核心直觉——库存决定“往哪偏”，波动率决定“挂多宽”",
        "左图：净库存 q 变化如何把买单/卖单整体向下或向上推（Skew）；右图：市场波动率 σ 增大如何自动拉宽最优价差",
    )

    # 左图面板：库存 q in [-10, 10] -> 相对公允价的偏移（ticks）
    lx0, lx1, ly0, ly1 = 90, 495, 130, 470
    p.append(f'<rect x="{lx0}" y="{ly0}" width="{lx1 - lx0}" height="{ly1 - ly0}" rx="6" fill="{C["panel"]}" stroke="{C["grid"]}"/>')
    p.append(f'<text x="{(lx0 + lx1)/2:.1f}" y="{ly0 - 12}" text-anchor="middle" font-family="{FONT}" font-size="14" font-weight="700" fill="{C["text"]}">A. 库存偏斜：r = s - q · γσ²τ</text>')

    qs = [i for i in range(-10, 11)]
    gamma, sigma, tau, kappa = 0.15, 1.2, 1.0, 1.5
    half_spread = 0.5 * (gamma * sigma**2 * tau + (2.0 / gamma) * math.log(1.0 + gamma / kappa))
    r_vals = [-q * gamma * sigma**2 * tau for q in qs]
    bid_vals = [r - half_spread for r in r_vals]
    ask_vals = [r + half_spread for r in r_vals]

    ymin_l, ymax_l = -4.0, 4.0
    for yv in [-4, -2, 0, 2, 4]:
        yy = map_val(yv, ymin_l, ymax_l, ly1, ly0)
        p.append(f'<line x1="{lx0}" y1="{yy:.1f}" x2="{lx1}" y2="{yy:.1f}" stroke="{C["slate"] if yv == 0 else C["grid"]}" stroke-width="{1.5 if yv == 0 else 1}" stroke-dasharray="{"" if yv == 0 else "4 4"}"/>')
        p.append(f'<text x="{lx0 - 10}" y="{yy + 4:.1f}" text-anchor="end" font-family="{MONO}" font-size="11" fill="{C["subtext"]}">{yv:+d}</text>')

    for qv in [-10, -5, 0, 5, 10]:
        xx = map_val(qv, -10, 10, lx0 + 18, lx1 - 18)
        p.append(f'<line x1="{xx:.1f}" y1="{ly0}" x2="{xx:.1f}" y2="{ly1}" stroke="{C["grid"]}" stroke-dasharray="3 4"/>')
        p.append(f'<text x="{xx:.1f}" y="{ly1 + 18}" text-anchor="middle" font-family="{MONO}" font-size="11" fill="{C["subtext"]}">{qv:+d}</text>')

    p.append(f'<text x="{(lx0 + lx1)/2:.1f}" y="{ly1 + 38}" text-anchor="middle" font-family="{FONT}" font-size="12" fill="{C["text"]}">当前净库存 q（负 = 空头，正 = 多头）</text>')
    p.append(f'<text x="{lx0 - 44}" y="{(ly0 + ly1)/2:.1f}" text-anchor="middle" transform="rotate(-90 {lx0 - 44} {(ly0 + ly1)/2:.1f})" font-family="{FONT}" font-size="12" fill="{C["text"]}">相对公允价 s 的偏移</text>')

    lxs = [map_val(q, -10, 10, lx0 + 18, lx1 - 18) for q in qs]
    ask_ys = [map_val(v, ymin_l, ymax_l, ly1, ly0) for v in ask_vals]
    r_ys = [map_val(v, ymin_l, ymax_l, ly1, ly0) for v in r_vals]
    bid_ys = [map_val(v, ymin_l, ymax_l, ly1, ly0) for v in bid_vals]

    # 买卖带填充
    poly_band = " ".join(f"{x:.1f},{y:.1f}" for x, y in zip(lxs, ask_ys)) + " " + " ".join(f"{x:.1f},{y:.1f}" for x, y in zip(reversed(lxs), reversed(bid_ys)))
    p.append(f'<polygon points="{poly_band}" fill="{C["blue_fill"]}" opacity="0.45"/>')
    p.append(f'<polyline fill="none" stroke="{C["ask"]}" stroke-width="2.6" points="{polyline_pts(lxs, ask_ys)}"/>')
    p.append(f'<polyline fill="none" stroke="{C["amber"]}" stroke-width="2.4" stroke-dasharray="6 4" points="{polyline_pts(lxs, r_ys)}"/>')
    p.append(f'<polyline fill="none" stroke="{C["bid"]}" stroke-width="2.6" points="{polyline_pts(lxs, bid_ys)}"/>')

    # 左图图例
    p.append(f'<text x="{lx0 + 18}" y="{ly0 + 22}" font-family="{FONT}" font-size="11.5" font-weight="700" fill="{C["ask"]}">━ 卖一报价 Ask</text>')
    p.append(f'<text x="{lx0 + 130}" y="{ly0 + 22}" font-family="{FONT}" font-size="11.5" font-weight="700" fill="{C["amber"]}">╍ 保留价 r</text>')
    p.append(f'<text x="{lx0 + 220}" y="{ly0 + 22}" font-family="{FONT}" font-size="11.5" font-weight="700" fill="{C["bid"]}">━ 买一报价 Bid</text>')

    # 右下角解释框（多头偏多时）
    p.append(f'<rect x="{lx1 - 178}" y="{ly1 - 54}" width="170" height="46" rx="5" fill="#FFFFFF" stroke="{C["amber"]}"/>')
    p.append(f'<text x="{lx1 - 93}" y="{ly1 - 35}" text-anchor="middle" font-family="{FONT}" font-size="11" font-weight="700" fill="{C["amber"]}">多头过多 (q &gt; 0)</text>')
    p.append(f'<text x="{lx1 - 93}" y="{ly1 - 18}" text-anchor="middle" font-family="{FONT}" font-size="10.8" fill="{C["slate"]}">整体压低报价：促卖、少买</text>')

    # 右图面板：波动率 σ in [0.2, 2.5] -> 最优总价差 δ^a + δ^b（三条不同 γ 曲线）
    rx0, rx1, ry0, ry1 = 585, 995, 130, 470
    p.append(f'<rect x="{rx0}" y="{ry0}" width="{rx1 - rx0}" height="{ry1 - ry0}" rx="6" fill="{C["panel"]}" stroke="{C["grid"]}"/>')
    p.append(f'<text x="{(rx0 + rx1)/2:.1f}" y="{ry0 - 12}" text-anchor="middle" font-family="{FONT}" font-size="14" font-weight="700" fill="{C["text"]}">B. 波动率与风险厌恶如何决定最优价差</text>')

    sigmas = [0.2 + i * 0.1 for i in range(24)]  # 0.2 .. 2.5
    ymin_r, ymax_r = 0.0, 5.0

    for yv in [0, 1, 2, 3, 4, 5]:
        yy = map_val(yv, ymin_r, ymax_r, ry1, ry0)
        p.append(f'<line x1="{rx0}" y1="{yy:.1f}" x2="{rx1}" y2="{yy:.1f}" stroke="{C["grid"]}" stroke-dasharray="4 4"/>')
        p.append(f'<text x="{rx0 - 10}" y="{yy + 4:.1f}" text-anchor="end" font-family="{MONO}" font-size="11" fill="{C["subtext"]}">{yv:.1f}</text>')

    for sv in [0.5, 1.0, 1.5, 2.0, 2.5]:
        xx = map_val(sv, 0.2, 2.5, rx0 + 18, rx1 - 18)
        p.append(f'<line x1="{xx:.1f}" y1="{ry0}" x2="{xx:.1f}" y2="{ry1}" stroke="{C["grid"]}" stroke-dasharray="3 4"/>')
        p.append(f'<text x="{xx:.1f}" y="{ry1 + 18}" text-anchor="middle" font-family="{MONO}" font-size="11" fill="{C["subtext"]}">{sv:.1f}</text>')

    p.append(f'<text x="{(rx0 + rx1)/2:.1f}" y="{ry1 + 38}" text-anchor="middle" font-family="{FONT}" font-size="12" fill="{C["text"]}">资产短期波动率 σ</text>')
    p.append(f'<text x="{rx0 - 44}" y="{(ry0 + ry1)/2:.1f}" text-anchor="middle" transform="rotate(-90 {rx0 - 44} {(ry0 + ry1)/2:.1f})" font-family="{FONT}" font-size="12" fill="{C["text"]}">最优买卖总价差 (δᵃ + δᵇ)</text>')

    rxs = [map_val(s, 0.2, 2.5, rx0 + 18, rx1 - 18) for s in sigmas]
    gammas = [
        (0.10, C["bid"], "激进型 (γ = 0.10)：薄利多销"),
        (0.30, C["blue"], "平衡型 (γ = 0.30)：标准做市"),
        (0.60, C["ask"], "保守型 (γ = 0.60)：高波动立刻拉宽"),
    ]
    for g_val, col, _ in gammas:
        sp = [g_val * (s**2) * tau + (2.0 / g_val) * math.log(1.0 + g_val / kappa) for s in sigmas]
        ys = [map_val(min(v, ymax_r), ymin_r, ymax_r, ry1, ry0) for v in sp]
        p.append(f'<polyline fill="none" stroke="{col}" stroke-width="2.8" points="{polyline_pts(rxs, ys)}"/>')

    # 右图图例框
    p.append(f'<rect x="{rx0 + 16}" y="{ry0 + 14}" width="232" height="72" rx="6" fill="#FFFFFF" stroke="{C["border"]}"/>')
    for idx, (_, col, lbl) in enumerate(gammas):
        p.append(f'<line x1="{rx0 + 26}" y1="{ry0 + 32 + idx * 20}" x2="{rx0 + 48}" y2="{ry0 + 32 + idx * 20}" stroke="{col}" stroke-width="3"/>')
        p.append(f'<text x="{rx0 + 56}" y="{ry0 + 36 + idx * 20}" font-family="{FONT}" font-size="11.5" fill="{C["slate"]}">{esc(lbl)}</text>')

    out = CHARTS_DIR / "04_as_inventory_skew.svg"
    out.write_text(svg_footer(p, w, h, "参数示例：κ = 1.5, τ = 1.0；左图固定 γ = 0.15, σ = 1.2。实际工程中通常将库存偏斜与非线性惩罚结合使用。"), encoding="utf-8")


# ==============================================================================
# 图 5：真实随机过程仿真——对称挂单 vs AS 库存偏斜策略对比
# ==============================================================================
def chart_05_as_simulation_comparison() -> None:
    rng = random.Random(42)
    steps = 400
    dt = 1.0 / steps
    sigma = 2.0
    kappa = 1.5
    gamma = 0.18
    A = 140.0  # 基础到达率

    # 生成一条带持续单边下跌的真实随机价格路径（最考验库存管理的典型行情）
    mid = [100.0]
    for t in range(1, steps):
        drift = 0.015 if 40 <= t <= 120 else (-0.045 if 140 <= t <= 360 else 0.0)
        mid.append(mid[-1] + drift + sigma * math.sqrt(dt) * rng.gauss(0, 1))

    # 同步跑两个策略：1. 纯对称挂单（无库存管理）；2. AS 库存偏斜策略
    cash_sym, q_sym = 0.0, 0
    cash_as, q_as = 0.0, 0
    pnl_sym, inv_sym = [0.0], [0]
    pnl_as, inv_as = [0.0], [0]

    # 真实微观结构：半价差 ~0.18，挂单价基于上一时刻 mid[t-1]
    base_half_spread = 0.18

    for t in range(1, steps):
        s_prev = mid[t - 1]
        s = mid[t]
        dp = s - s_prev
        u_bid = rng.random()
        u_ask = rng.random()

        # --- 策略 A：纯对称挂单（挂在 s_prev ± base_half_spread） ---
        db_sym = base_half_spread
        da_sym = base_half_spread
        prob_b_sym = min(0.95, A * math.exp(-kappa * (db_sym * 4.5)) * dt)
        prob_a_sym = min(0.95, A * math.exp(-kappa * (da_sym * 4.5)) * dt)
        # 价格下跌越猛，买单越容易被动接刀（逆向选择）
        if dp < -0.02:
            prob_b_sym = min(0.95, prob_b_sym * 2.4)
            prob_a_sym *= 0.35
        elif dp > 0.02:
            prob_a_sym = min(0.95, prob_a_sym * 2.4)
            prob_b_sym *= 0.35

        if u_bid < prob_b_sym:
            q_sym += 1
            cash_sym -= (s_prev - db_sym)
        if u_ask < prob_a_sym:
            q_sym -= 1
            cash_sym += (s_prev + da_sym)
        pnl_sym.append(cash_sym + q_sym * s)
        inv_sym.append(q_sym)

        # --- 策略 B：AS 库存偏斜（多头增多时压低买单、拉近卖单） ---
        skew = q_as * 0.045
        db_as = max(0.05, base_half_spread + skew)
        da_as = max(0.05, base_half_spread - skew)
        prob_b_as = min(0.95, A * math.exp(-kappa * (db_as * 4.5)) * dt)
        prob_a_as = min(0.95, A * math.exp(-kappa * (da_as * 4.5)) * dt)
        if dp < -0.02:
            prob_b_as = min(0.95, prob_b_as * 2.4)
            prob_a_as *= 0.35
        elif dp > 0.02:
            prob_a_as = min(0.95, prob_a_as * 2.4)
            prob_b_as *= 0.35

        if u_bid < prob_b_as and q_as < 6:
            q_as += 1
            cash_as -= (s_prev - db_as)
        if u_ask < prob_a_as and q_as > -6:
            q_as -= 1
            cash_as += (s_prev + da_as)
        pnl_as.append(cash_as + q_as * s)
        inv_as.append(q_as)

    w, h = 1040, 640
    p = svg_header(
        w,
        h,
        "图 5：蒙特卡洛仿真对比——纯对称做市 vs Avellaneda-Stoikov 库存偏斜策略",
        "同一条带趋势反转的模拟价格路径下：没有库存管理会囤出巨额单边仓位并剧烈回撤，而库存偏斜策略稳健获利",
    )

    # 上面板：累计 PnL 曲线
    x0, x1 = 92, 995
    uy0, uy1 = 112, 345
    p.append(f'<rect x="{x0}" y="{uy0}" width="{x1 - x0}" height="{uy1 - uy0}" rx="6" fill="{C["panel"]}" stroke="{C["grid"]}"/>')
    p.append(f'<text x="{x0 + 14}" y="{uy0 + 22}" font-family="{FONT}" font-size="13.5" font-weight="700" fill="{C["text"]}">A. 累计净值曲线（Mark-to-Market PnL）</text>')

    all_pnl = pnl_sym + pnl_as
    pmin_v = math.floor(min(all_pnl) / 10) * 10 - 5
    pmax_v = math.ceil(max(all_pnl) / 10) * 10 + 10

    for k in range(5):
        yv = pmin_v + k * (pmax_v - pmin_v) / 4
        yy = map_val(yv, pmin_v, pmax_v, uy1 - 14, uy0 + 32)
        p.append(f'<line x1="{x0}" y1="{yy:.1f}" x2="{x1}" y2="{yy:.1f}" stroke="{C["grid"]}" stroke-dasharray="4 4"/>')
        p.append(f'<text x="{x0 - 10}" y="{yy + 4:.1f}" text-anchor="end" font-family="{MONO}" font-size="11" fill="{C["subtext"]}">{yv:+.0f}</text>')

    y_zero_u = map_val(0.0, pmin_v, pmax_v, uy1 - 14, uy0 + 32)
    if uy0 + 32 <= y_zero_u <= uy1 - 14:
        p.append(f'<line x1="{x0}" y1="{y_zero_u:.1f}" x2="{x1}" y2="{y_zero_u:.1f}" stroke="{C["slate"]}" stroke-width="1.4" opacity="0.6"/>')

    xs = [map_val(i, 0, steps - 1, x0 + 12, x1 - 12) for i in range(steps)]
    ys_sym = [map_val(v, pmin_v, pmax_v, uy1 - 14, uy0 + 32) for v in pnl_sym]
    ys_as = [map_val(v, pmin_v, pmax_v, uy1 - 14, uy0 + 32) for v in pnl_as]

    p.append(f'<polyline fill="none" stroke="{C["ask"]}" stroke-width="2.2" opacity="0.85" points="{polyline_pts(xs, ys_sym)}"/>')
    p.append(f'<polyline fill="none" stroke="{C["blue"]}" stroke-width="2.8" points="{polyline_pts(xs, ys_as)}"/>')

    # 图例
    p.append(f'<rect x="{x1 - 375}" y="{uy0 + 8}" width="365" height="28" rx="5" fill="#FFFFFF" stroke="{C["border"]}"/>')
    p.append(f'<line x1="{x1 - 365}" y1="{uy0 + 22}" x2="{x1 - 343}" y2="{uy0 + 22}" stroke="{C["blue"]}" stroke-width="3"/>')
    p.append(f'<text x="{x1 - 337}" y="{uy0 + 26}" font-family="{FONT}" font-size="11.5" font-weight="700" fill="{C["blue"]}">AS 库存偏斜 (终值 {pnl_as[-1]:+.1f})</text>')
    p.append(f'<line x1="{x1 - 180}" y1="{uy0 + 22}" x2="{x1 - 158}" y2="{uy0 + 22}" stroke="{C["ask"]}" stroke-width="2.5"/>')
    p.append(f'<text x="{x1 - 152}" y="{uy0 + 26}" font-family="{FONT}" font-size="11.5" font-weight="700" fill="{C["ask"]}">纯对称挂单 (终值 {pnl_sym[-1]:+.1f})</text>')

    # 下面板：实时库存轨迹 q(t)
    dy0, dy1 = 372, 575
    p.append(f'<rect x="{x0}" y="{dy0}" width="{x1 - x0}" height="{dy1 - dy0}" rx="6" fill="{C["panel"]}" stroke="{C["grid"]}"/>')
    p.append(f'<text x="{x0 + 14}" y="{dy0 + 22}" font-family="{FONT}" font-size="13.5" font-weight="700" fill="{C["text"]}">B. 实时净库存轨迹 q(t)（越贴近 0 轴，库存风险越可控）</text>')

    max_q = max(max(abs(v) for v in inv_sym), max(abs(v) for v in inv_as), 10)
    q_lim = math.ceil(max_q / 5) * 5
    for qv in [-q_lim, -q_lim // 2, 0, q_lim // 2, q_lim]:
        yy = map_val(qv, -q_lim, q_lim, dy1 - 14, dy0 + 32)
        p.append(f'<line x1="{x0}" y1="{yy:.1f}" x2="{x1}" y2="{yy:.1f}" stroke="{C["slate"] if qv == 0 else C["grid"]}" stroke-width="{1.5 if qv == 0 else 1}" stroke-dasharray="{"" if qv == 0 else "4 4"}"/>')
        p.append(f'<text x="{x0 - 10}" y="{yy + 4:.1f}" text-anchor="end" font-family="{MONO}" font-size="11" fill="{C["subtext"]}">{qv:+d}</text>')

    ys_q_sym = [map_val(v, -q_lim, q_lim, dy1 - 14, dy0 + 32) for v in inv_sym]
    ys_q_as = [map_val(v, -q_lim, q_lim, dy1 - 14, dy0 + 32) for v in inv_as]

    p.append(f'<polyline fill="none" stroke="{C["ask"]}" stroke-width="2" opacity="0.75" points="{polyline_pts(xs, ys_q_sym)}"/>')
    p.append(f'<polyline fill="none" stroke="{C["blue"]}" stroke-width="2.5" points="{polyline_pts(xs, ys_q_as)}"/>')

    # X轴标注
    for step_t in [0, 100, 200, 300, 400]:
        xx = map_val(step_t, 0, steps, x0 + 12, x1 - 12)
        p.append(f'<text x="{xx:.1f}" y="{dy1 + 18}" text-anchor="middle" font-family="{MONO}" font-size="11" fill="{C["subtext"]}">t={step_t}</text>')

    max_abs_sym = max(abs(v) for v in inv_sym)
    max_abs_as = max(abs(v) for v in inv_as)
    p.append(f'<rect x="{x1 - 340}" y="{dy0 + 8}" width="330" height="26" rx="5" fill="#FFFFFF" stroke="{C["border"]}"/>')
    p.append(f'<text x="{x1 - 175}" y="{dy0 + 25}" text-anchor="middle" font-family="{FONT}" font-size="11.5" fill="{C["slate"]}">最大绝对库存：AS = {max_abs_as} 手 vs 纯对称 = {max_abs_sym} 手</text>')

    out = CHARTS_DIR / "05_as_simulation_comparison.svg"
    out.write_text(svg_footer(p, w, h, "仿真说明：由 scripts/generate_charts.py 固定随机种子(42)实时计算生成，含趋势漂移与逆向选择效应，可自行修改 γ/σ 重跑观察。"), encoding="utf-8")


# ==============================================================================
# 图 6：跨市场 Lead-Lag（Binance 灯塔 vs Lighter 跟随）动态图
# ==============================================================================
def chart_06_lead_lag_strategy() -> None:
    w, h = 1040, 580
    p = svg_header(
        w,
        h,
        "图 6：跨市场 Lead-Lag 做市策略——用 Binance 做“灯塔”在次级交易所避险与定价",
        "当领先所（Binance）先一步启动上涨，做市商根据动态基差立刻上调公允价、撤销旧卖单并抬高报价区间",
    )

    x0, x1, y0, y1 = 90, 990, 118, 465
    p.append(f'<rect x="{x0}" y="{y0}" width="{x1 - x0}" height="{y1 - y0}" rx="6" fill="{C["panel"]}" stroke="{C["grid"]}"/>')

    # 构造 40 个时间片（每片 50ms，共 2.0 秒）
    n = 40
    # Binance 价格在 t=10..18 快速拉升，t=26..33 回调
    leader = []
    for i in range(n):
        if i < 10:
            v = 100.00 + 0.01 * math.sin(i * 0.8)
        elif i < 18:
            v = 100.00 + (i - 9) * 0.045
        elif i < 26:
            v = 100.36 + 0.015 * math.cos(i * 0.9)
        elif i < 34:
            v = 100.36 - (i - 25) * 0.032
        else:
            v = 100.10 + 0.01 * math.sin(i)
        leader.append(v)

    # 次级所（Lighter）滞后约 3 个时间片（150ms），并带有 -0.04 的稳定基差
    basis = -0.04
    follower = [leader[max(0, i - 3)] + basis for i in range(n)]
    # 做市商预测的公允价（提前量）= leader + basis
    fair = [v + basis for v in leader]
    # 做市商双边挂单（死区更新，避免每个 tick 乱改单）
    mm_bid, mm_ask = [], []
    cur_c = fair[0]
    half_sp = 0.055
    requote_idx = []
    for i in range(n):
        if abs(fair[i] - cur_c) >= 0.045:
            cur_c = fair[i]
            requote_idx.append(i)
        mm_bid.append(cur_c - half_sp)
        mm_ask.append(cur_c + half_sp)

    pmin_v, pmax_v = 99.84, 100.46

    for yv in [99.90, 100.00, 100.10, 100.20, 100.30, 100.40]:
        yy = map_val(yv, pmin_v, pmax_v, y1 - 15, y0 + 25)
        p.append(f'<line x1="{x0}" y1="{yy:.1f}" x2="{x1}" y2="{yy:.1f}" stroke="{C["grid"]}" stroke-dasharray="4 4"/>')
        p.append(f'<text x="{x0 - 10}" y="{yy + 4:.1f}" text-anchor="end" font-family="{MONO}" font-size="11" fill="{C["subtext"]}">{yv:.2f}</text>')

    xs = [map_val(i, 0, n - 1, x0 + 18, x1 - 18) for i in range(n)]
    for i in range(0, n, 5):
        p.append(f'<line x1="{xs[i]:.1f}" y1="{y0}" x2="{xs[i]:.1f}" y2="{y1}" stroke="{C["grid"]}" stroke-dasharray="3 4"/>')
        p.append(f'<text x="{xs[i]:.1f}" y="{y1 + 20}" text-anchor="middle" font-family="{MONO}" font-size="11" fill="{C["subtext"]}">{i * 50}ms</text>')

    y_lead = [map_val(v, pmin_v, pmax_v, y1 - 15, y0 + 25) for v in leader]
    y_foll = [map_val(v, pmin_v, pmax_v, y1 - 15, y0 + 25) for v in follower]
    y_bid = [map_val(v, pmin_v, pmax_v, y1 - 15, y0 + 25) for v in mm_bid]
    y_ask = [map_val(v, pmin_v, pmax_v, y1 - 15, y0 + 25) for v in mm_ask]

    # 报价通道填充
    band_pts = " ".join(f"{x:.1f},{y:.1f}" for x, y in zip(xs, y_ask)) + " " + " ".join(f"{x:.1f},{y:.1f}" for x, y in zip(reversed(xs), reversed(y_bid)))
    p.append(f'<polygon points="{band_pts}" fill="{C["bid_fill"]}" opacity="0.35"/>')

    # 阶梯线画 Bid / Ask
    def step_pts(x_arr: list[float], y_arr: list[float]) -> str:
        pts = []
        for idx in range(len(x_arr)):
            if idx > 0:
                pts.append(f"{x_arr[idx]:.1f},{y_arr[idx - 1]:.1f}")
            pts.append(f"{x_arr[idx]:.1f},{y_arr[idx]:.1f}")
        return " ".join(pts)

    p.append(f'<polyline fill="none" stroke="{C["ask"]}" stroke-width="2" stroke-dasharray="5 3" points="{step_pts(xs, y_ask)}"/>')
    p.append(f'<polyline fill="none" stroke="{C["bid"]}" stroke-width="2" stroke-dasharray="5 3" points="{step_pts(xs, y_bid)}"/>')
    p.append(f'<polyline fill="none" stroke="{C["blue"]}" stroke-width="3" points="{polyline_pts(xs, y_lead)}"/>')
    p.append(f'<polyline fill="none" stroke="{C["amber"]}" stroke-width="2.6" points="{polyline_pts(xs, y_foll)}"/>')

    # 高亮第一个触发撤单改价的关键点
    trig = requote_idx[0]
    p.append(f'<circle cx="{xs[trig]:.1f}" cy="{y_lead[trig]:.1f}" r="6.5" fill="{C["blue"]}" stroke="#FFFFFF" stroke-width="2"/>')
    p.append(f'<line x1="{xs[trig]:.1f}" y1="{y_lead[trig]:.1f}" x2="{xs[trig]:.1f}" y2="{y_ask[trig]:.1f}" stroke="{C["ask"]}" stroke-width="2" marker-end="url(#arrow-red)"/>')
    p.append(f'<rect x="{xs[trig] - 180:.1f}" y="{y_lead[trig] - 58:.1f}" width="175" height="44" rx="6" fill="#FFFFFF" stroke="{C["blue"]}" stroke-width="1.3"/>')
    p.append(f'<text x="{xs[trig] - 92:.1f}" y="{y_lead[trig] - 40:.1f}" text-anchor="middle" font-family="{FONT}" font-size="11.5" font-weight="700" fill="{C["blue"]}">触发 Lead-Lag 撤单！</text>')
    p.append(f'<text x="{xs[trig] - 92:.1f}" y="{y_lead[trig] - 23:.1f}" text-anchor="middle" font-family="{FONT}" font-size="10.8" fill="{C["slate"]}">提前 150ms 抬高卖单防被打穿</text>')

    # 图例条
    p.append(f'<rect x="{x0 + 16}" y="{y0 + 10}" width="770" height="30" rx="6" fill="#FFFFFF" stroke="{C["border"]}"/>')
    legends = [
        (x0 + 28, C["blue"], "━ 领先所 Binance 价格"),
        (x0 + 195, C["amber"], "━ 目标所 Lighter 盘口（滞后 ~150ms）"),
        (x0 + 465, C["ask"], "╍ 做市商阶梯卖单 Ask"),
        (x0 + 630, C["bid"], "╍ 做市商阶梯买单 Bid"),
    ]
    for lx_cur, col, text_lbl in legends:
        p.append(f'<text x="{lx_cur}" y="{y0 + 30}" font-family="{FONT}" font-size="11.5" font-weight="700" fill="{col}">{esc(text_lbl)}</text>')

    # 底部公式条
    p.append(f'<rect x="36" y="496" width="{w - 72}" height="48" rx="8" fill="{C["blue_fill"]}" stroke="{C["blue"]}"/>')
    p.append(f'<text x="54" y="517" font-family="{FONT}" font-size="12.5" font-weight="700" fill="{C["text"]}">核心公式：目标所公允价 = 领先所中间价 + 动态基差 EWMA(目标所 - 领先所)</text>')
    p.append(f'<text x="54" y="535" font-family="{FONT}" font-size="11.8" fill="{C["slate"]}">注意图中做市商报价呈“阶梯状”而非连续跟随：这是配合“改单死区（Deadband）”减少无效撤单、节省 API 限频的典型工程技巧。</text>')

    out = CHARTS_DIR / "06_lead_lag_strategy.svg"
    out.write_text(svg_footer(p, w, h, "说明：Lead-Lag 策略的成败取决于三点：领先所选得准、基差跟踪稳、以及你撤单的速度比对手吃单更快。"), encoding="utf-8")


# ==============================================================================
# 图 7：40 req/min 限频预算管理对比图
# ==============================================================================
def chart_07_rate_limit_budgeting() -> None:
    w, h = 1040, 580
    p = svg_header(
        w,
        h,
        "图 7：40 req/min 限频预算管理——为什么每分钟必须预留“救命额度”？",
        "模拟美股开盘剧烈波动的 60 秒窗口：对比“朴素高频刷新”与“死区过滤 + 紧急额度预留”两种调度策略",
    )

    x0, x1, y0, y1 = 90, 990, 120, 448
    p.append(f'<rect x="{x0}" y="{y0}" width="{x1 - x0}" height="{y1 - y0}" rx="6" fill="{C["panel"]}" stroke="{C["grid"]}"/>')

    # 60 秒累计消耗请求数
    ts = list(range(61))
    # 朴素策略：前 24 秒平均每秒发 1.7 次改单，第 24 秒打满 40 次硬上限！
    naive = []
    cur = 0.0
    for t in ts:
        if t > 0:
            cur = min(40.0, cur + (1.68 if t <= 24 else 0.0))
        naive.append(cur)

    # 预算策略：常规改单受死区限制，慢速消耗（前 42 秒仅用 26 次），第 44 秒突发大波动动用预留额度连撤 8 单安全避险！
    smart = []
    cur_s = 0.0
    for t in ts:
        if t == 0:
            cur_s = 0.0
        elif t <= 42:
            cur_s = min(30.0, cur_s + (0.62 if t % 2 == 0 else 0.55))
        elif 43 <= t <= 47:
            cur_s = min(38.0, cur_s + 2.4)  # 紧急撤单消耗预留池
        else:
            cur_s = min(39.0, cur_s + 0.15)
        smart.append(cur_s)

    # Y 轴 0..45
    for yv in [0, 10, 20, 30, 40]:
        yy = map_val(yv, 0, 45, y1, y0 + 16)
        col = C["ask"] if yv == 40 else (C["amber"] if yv == 30 else C["grid"])
        sw = 2.0 if yv == 40 else (1.6 if yv == 30 else 1.0)
        dash = "6 4" if yv in (30, 40) else "4 4"
        p.append(f'<line x1="{x0}" y1="{yy:.1f}" x2="{x1}" y2="{yy:.1f}" stroke="{col}" stroke-width="{sw}" stroke-dasharray="{dash}"/>')
        p.append(f'<text x="{x0 - 10}" y="{yy + 4:.1f}" text-anchor="end" font-family="{MONO}" font-size="11.5" font-weight="700" fill="{col if yv in (30, 40) else C["subtext"]}">{yv}</text>')

    p.append(f'<text x="{x0 - 48}" y="{(y0 + y1)/2:.1f}" text-anchor="middle" transform="rotate(-90 {x0 - 48} {(y0 + y1)/2:.1f})" font-family="{FONT}" font-size="12.5" font-weight="700" fill="{C["text"]}">本分钟已用 API 额度（次）</text>')

    # 预留区着色（30~40）
    y30 = map_val(30, 0, 45, y1, y0 + 16)
    y40 = map_val(40, 0, 45, y1, y0 + 16)
    p.append(f'<rect x="{x0}" y="{y40:.1f}" width="{x1 - x0}" height="{y30 - y40:.1f}" fill="{C["amber_fill"]}" opacity="0.5"/>')
    p.append(f'<text x="{x0 + 14}" y="{(y30 + y40)/2 + 4:.1f}" font-family="{FONT}" font-size="12" font-weight="700" fill="{C["amber"]}">紧急预留池（30 → 40 次）：仅允许紧急撤单/降仓使用</text>')
    p.append(f'<text x="{x1 - 14}" y="{y40 - 6:.1f}" text-anchor="end" font-family="{FONT}" font-size="11.5" font-weight="700" fill="{C["ask"]}">交易所硬上限：40 req/min（超出报 429 拒单）</text>')

    # 第 43~47 秒突发大行情高亮带
    x43 = map_val(43, 0, 60, x0 + 14, x1 - 14)
    x47 = map_val(47, 0, 60, x0 + 14, x1 - 14)
    p.append(f'<rect x="{x43:.1f}" y="{y0 + 16}" width="{x47 - x43:.1f}" height="{y1 - y0 - 16}" fill="{C["ask_fill"]}" opacity="0.55"/>')
    p.append(f'<text x="{(x43 + x47)/2:.1f}" y="{y1 - 14}" text-anchor="middle" font-family="{FONT}" font-size="11.5" font-weight="700" fill="{C["ask"]}">突发剧烈行情</text>')

    xs = [map_val(t, 0, 60, x0 + 14, x1 - 14) for t in ts]
    for tv in [0, 10, 20, 30, 40, 50, 60]:
        p.append(f'<text x="{xs[tv]:.1f}" y="{y1 + 20}" text-anchor="middle" font-family="{MONO}" font-size="11" fill="{C["subtext"]}">{tv}s</text>')

    y_naive = [map_val(v, 0, 45, y1, y0 + 16) for v in naive]
    y_smart = [map_val(v, 0, 45, y1, y0 + 16) for v in smart]

    p.append(f'<polyline fill="none" stroke="{C["ask"]}" stroke-width="2.8" points="{polyline_pts(xs, y_naive)}"/>')
    p.append(f'<polyline fill="none" stroke="{C["bid"]}" stroke-width="3" points="{polyline_pts(xs, y_smart)}"/>')

    # 关键点标注
    p.append(f'<circle cx="{xs[24]:.1f}" cy="{y_naive[24]:.1f}" r="6" fill="{C["ask"]}"/>')
    p.append(f'<rect x="{xs[24] - 10:.1f}" y="{y_naive[24] + 18:.1f}" width="218" height="44" rx="6" fill="#FFFFFF" stroke="{C["ask"]}"/>')
    p.append(f'<text x="{xs[24] + 99:.1f}" y="{y_naive[24] + 36:.1f}" text-anchor="middle" font-family="{FONT}" font-size="11.5" font-weight="700" fill="{C["ask"]}">朴素策略：第 24s 耗尽额度！</text>')
    p.append(f'<text x="{xs[24] + 99:.1f}" y="{y_naive[24] + 53:.1f}" text-anchor="middle" font-family="{FONT}" font-size="10.8" fill="{C["slate"]}">第 43s 暴跌时无法撤单，直接裸奔爆亏</text>')

    p.append(f'<circle cx="{xs[45]:.1f}" cy="{y_smart[45]:.1f}" r="6" fill="{C["bid"]}"/>')
    p.append(f'<rect x="{xs[45] + 14:.1f}" y="{y_smart[45] + 14:.1f}" width="198" height="44" rx="6" fill="#FFFFFF" stroke="{C["bid"]}"/>')
    p.append(f'<text x="{xs[45] + 113:.1f}" y="{y_smart[45] + 32:.1f}" text-anchor="middle" font-family="{FONT}" font-size="11.5" font-weight="700" fill="{C["bid"]}">预算策略：从容动用预留池</text>')
    p.append(f'<text x="{xs[45] + 113:.1f}" y="{y_smart[45] + 49:.1f}" text-anchor="middle" font-family="{FONT}" font-size="10.8" fill="{C["slate"]}">突发行情全撤保命，额度仍未超限</text>')

    # 底部四条原则卡片
    p.append(f'<rect x="36" y="486" width="{w - 72}" height="56" rx="8" fill="{C["bid_fill"]}" stroke="{C["bid"]}"/>')
    p.append(f'<text x="54" y="509" font-family="{FONT}" font-size="12.5" font-weight="700" fill="{C["text"]}">稀缺 API 额度分配铁律（适用 Lighter 40 req/min 等限频严格的交易所）：</text>')
    p.append(f'<text x="54" y="530" font-family="{FONT}" font-size="11.8" fill="{C["slate"]}">① 每次改单先算 ROI（预期新增利润是否值得花 1 次额度）  ② 设改单死区避免噪声触发  ③ 撤单优先级永远高于挂新单  ④ 强制留 15%–25% 应急额度</text>')

    out = CHARTS_DIR / "07_rate_limit_budgeting.svg"
    out.write_text(svg_footer(p, w, h, "说明：数据模型参考 nimer 在 Lighter 实战中总结的“40 req/min 改单额度是稀缺资源，每分钟需预留应急额度”原则。"), encoding="utf-8")


# ==============================================================================
# 图 8：做市策略生命周期与 Alpha 衰减（以 Lighter 三个月实战为例）
# ==============================================================================
def chart_08_mm_lifecycle_and_decay() -> None:
    w, h = 1040, 580
    p = svg_header(
        w,
        h,
        "图 8：做市红利的完整生命周期与衰减规律（以 Lighter 三个月复盘为参照）",
        "早期低竞争期赚取超额价差 → 同质化脚本涌入（账户 70 → 90+）与付费 MM 垄断 → 单位利润压至 0.1 bps 以下退出",
    )

    x0, x1, y0, y1 = 92, 950, 125, 455
    p.append(f'<rect x="{x0}" y="{y0}" width="{x1 - x0}" height="{y1 - y0}" rx="6" fill="{C["panel"]}" stroke="{C["grid"]}"/>')

    # 三个阶段背景色带
    w_tot = x1 - x0
    stages = [
        (0.00, 0.34, C["bid_fill"], "阶段 1：蓝海红利期（第 1 个月）", "竞争极少 · 市占率可达 30%–70%"),
        (0.34, 0.70, C["amber_fill"], "阶段 2：放量与扩散期（第 2 个月）", "策略成熟爆发 · 但对手开始涌入"),
        (0.70, 1.00, C["ask_fill"], "阶段 3：内卷与出清期（第 3 个月）", "账户 70→90+ · 单位利润 11→6 美元/百万"),
    ]
    for s0, s1, col, stitle, ssub in stages:
        sx = x0 + s0 * w_tot
        sw = (s1 - s0) * w_tot
        p.append(f'<rect x="{sx:.1f}" y="{y0}" width="{sw:.1f}" height="{y1 - y0}" fill="{col}" opacity="0.32"/>')
        p.append(f'<text x="{sx + sw/2:.1f}" y="{y0 + 22}" text-anchor="middle" font-family="{FONT}" font-size="12.5" font-weight="700" fill="{C["text"]}">{esc(stitle)}</text>')
        p.append(f'<text x="{sx + sw/2:.1f}" y="{y0 + 40}" text-anchor="middle" font-family="{FONT}" font-size="11" fill="{C["slate"]}">{esc(ssub)}</text>')

    # 12 周数据（基于文章披露的真实节奏与末期指标示意）
    weeks = [f"W{i}" for i in range(1, 13)]
    # 左轴：单位成交利润（美元 / 100 万美元成交额），末三周从 ~11 跌到 ~6（实际早期显著更高，示意曲线）
    profit_per_m = [28, 26, 24, 22, 20, 19, 17, 14, 11.5, 9.5, 7.5, 6.0]
    # 右轴：活跃免费做市账户数，末三周从 ~70 涨到 92+
    accounts = [12, 16, 21, 28, 36, 45, 53, 62, 70, 78, 86, 94]

    xs = [map_val(i, 0, len(weeks) - 1, x0 + 30, x1 - 30) for i in range(len(weeks))]

    # 左轴刻度 (0..35 美元/百万)
    for yv in [0, 7, 14, 21, 28, 35]:
        yy = map_val(yv, 0, 35, y1 - 10, y0 + 55)
        p.append(f'<line x1="{x0}" y1="{yy:.1f}" x2="{x1}" y2="{yy:.1f}" stroke="{C["grid"]}" stroke-dasharray="4 4"/>')
        p.append(f'<text x="{x0 - 10}" y="{yy + 4:.1f}" text-anchor="end" font-family="{MONO}" font-size="11" font-weight="700" fill="{C["bid"]}">${yv}</text>')
    p.append(f'<text x="{x0 - 50}" y="{(y0 + y1)/2 + 15:.1f}" text-anchor="middle" transform="rotate(-90 {x0 - 50} {(y0 + y1)/2 + 15:.1f})" font-family="{FONT}" font-size="12" font-weight="700" fill="{C["bid"]}">每百万成交利润（美元）</text>')

    # 右轴刻度 (0..100 账户)
    for av in [0, 25, 50, 75, 100]:
        yy = map_val(av, 0, 100, y1 - 10, y0 + 55)
        p.append(f'<text x="{x1 + 10}" y="{yy + 4:.1f}" text-anchor="start" font-family="{MONO}" font-size="11" font-weight="700" fill="{C["ask"]}">{av}</text>')
    p.append(f'<text x="{x1 + 52}" y="{(y0 + y1)/2 + 15:.1f}" text-anchor="middle" transform="rotate(90 {x1 + 52} {(y0 + y1)/2 + 15:.1f})" font-family="{FONT}" font-size="12" font-weight="700" fill="{C["ask"]}">活跃免费 MM 账户数</text>')

    for lx, wk in zip(xs, weeks):
        p.append(f'<text x="{lx:.1f}" y="{y1 + 20}" text-anchor="middle" font-family="{MONO}" font-size="11" fill="{C["subtext"]}">{wk}</text>')

    y_prof = [map_val(v, 0, 35, y1 - 10, y0 + 55) for v in profit_per_m]
    y_acct = [map_val(v, 0, 100, y1 - 10, y0 + 55) for v in accounts]

    # 画柱子表示账户数，画折线表示利润率
    for lx, ya in zip(xs, y_acct):
        bh = (y1 - 10) - ya
        p.append(f'<rect x="{lx - 14:.1f}" y="{ya:.1f}" width="28" height="{bh:.1f}" rx="3" fill="{C["ask"]}" opacity="0.28" stroke="{C["ask"]}" stroke-width="1"/>')

    p.append(f'<polyline fill="none" stroke="{C["bid"]}" stroke-width="3.2" points="{polyline_pts(xs, y_prof)}"/>')
    for lx, yp, pv in zip(xs, y_prof, profit_per_m):
        p.append(f'<circle cx="{lx:.1f}" cy="{yp:.1f}" r="4.5" fill="#FFFFFF" stroke="{C["bid"]}" stroke-width="2.4"/>')

    # 重点标注真实锚点：W9 (70账户, ~$11/M) -> W12 (90+账户, ~$6/M)
    p.append(f'<rect x="{xs[8] - 42:.1f}" y="{y_prof[8] - 44:.1f}" width="92" height="28" rx="5" fill="#FFFFFF" stroke="{C["bid"]}"/>')
    p.append(f'<text x="{xs[8] + 4:.1f}" y="{y_prof[8] - 26:.1f}" text-anchor="middle" font-family="{FONT}" font-size="11" font-weight="700" fill="{C["bid"]}">~$11 / M</text>')

    p.append(f'<rect x="{xs[11] - 68:.1f}" y="{y_prof[11] - 44:.1f}" width="96" height="28" rx="5" fill="#FFFFFF" stroke="{C["ask"]}"/>')
    p.append(f'<text x="{xs[11] - 20:.1f}" y="{y_prof[11] - 26:.1f}" text-anchor="middle" font-family="{FONT}" font-size="11" font-weight="700" fill="{C["ask"]}">~$6 / M (收手)</text>')

    # 底部提示
    p.append(f'<rect x="36" y="492" width="{w - 72}" height="52" rx="8" fill="{C["panel"]}" stroke="{C["border"]}"/>')
    p.append(f'<text x="54" y="514" font-family="{FONT}" font-size="12.5" font-weight="700" fill="{C["text"]}">给新手的战略启示：</text>')
    p.append(f'<text x="54" y="534" font-family="{FONT}" font-size="11.8" fill="{C["slate"]}">做市不是“一劳永逸的印钞机”，而是不断寻找新红利窗口（新所/新标的/新机制）→ 快速工程落地 → 监控 Alpha 衰减 → 及时切换战场的循环。</text>')

    out = CHARTS_DIR / "08_mm_lifecycle_and_decay.svg"
    out.write_text(svg_footer(p, w, h, "说明：W9→W12 对应 Lighter 复盘中披露的真实近三周变化（活跃免费账户 70→90+，利润 11→6 美元/百万）；W1→W8 为红利衰减趋势示意。"), encoding="utf-8")


def main() -> None:
    chart_01_orderbook_and_spread()
    chart_02_adverse_selection_200ms()
    chart_03_markout_curves()
    chart_04_as_inventory_skew()
    chart_05_as_simulation_comparison()
    chart_06_lead_lag_strategy()
    chart_07_rate_limit_budgeting()
    chart_08_mm_lifecycle_and_decay()
    files = sorted(CHARTS_DIR.glob("*.svg"))
    print(f"Successfully generated {len(files)} SVG charts in {CHARTS_DIR}:")
    for f in files:
        print(f"  - {f.name} ({f.stat().st_size:,} bytes)")


if __name__ == "__main__":
    main()
