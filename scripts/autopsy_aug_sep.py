"""法医级尸检：为什么 2026-08-19 ~ 2026-09-27 期间策略表现突然反转？（对比 07-15 / 08-14 / 08-21 / 09-15 / 10-25）"""

from __future__ import annotations

import zipfile
from pathlib import Path

import numpy as np
import polars as pl

ROOT = Path(__file__).resolve().parent.parent


def main() -> None:
    df = pl.read_parquet(ROOT / "outputs/v4_6month_btc15m_full183d.parquet")
    for ds in ["2026-07-15", "2026-08-14", "2026-08-21", "2026-09-15", "2026-10-25"]:
        sub1 = df.filter((pl.col("date") == ds) & (pl.col("config") == "C1_Bn104_Hold180"))
        sub6 = df.filter((pl.col("date") == ds) & (pl.col("config") == "C6_S6Proxy15_Hold180"))
        sub2 = df.filter((pl.col("date") == ds) & (pl.col("config") == "C2_Bn104_Nex0"))
        print(f"\n==================== {ds} ====================")
        for tag, s in [("C1_Bn104_Hold180", sub1), ("C2_Bn104_Nex0   ", sub2), ("C6_S6_Hold180   ", sub6)]:
            gp = s["gross_pnl"].sum()
            fe = s["fee"].sum()
            npnl = s["net_pnl"].sum()
            fl = s["fills"].sum()
            ts = s["taker_sent"].sum()
            iok = s["ioc_filled"].sum()
            eq = s["pos_end"].abs().mean()
            print(f"  {tag} | gross={gp:+7.1f} fee={fe:6.1f} net={npnl:+7.1f} | fills={fl:4d} tsent={ts:4d} iok={iok:4d} | end_q={eq:.2f}")

        # Inspect L2 & Trades & Alpha Microscope (signed +2s gross edge after 15ms / 104ms / 300ms!)
        zp = ROOT / f"data/polymarket/l2/btc-15m/{ds}_btc-15m.zip"
        p_vis = ROOT / f"data/binance_vision/aggTrades/BTCUSDT/{ds}_BTCUSDT.zip"
        p_tk = ROOT / f"data/binance_spot/trades/BTCUSDT/{ds}_BTCUSDT.csv.gz"
        if p_tk.exists():
            b = pl.read_csv(p_tk, columns=["timestamp", "price"])
            bts = b["timestamp"].to_numpy() // 1000
            bpx = b["price"].to_numpy()
        else:
            with zipfile.ZipFile(p_vis) as z:
                b = pl.read_csv(z.open(z.namelist()[0]), has_header=False, columns=[1, 5])
            bpx = b.to_series(0).to_numpy()
            bts = b.to_series(1).to_numpy() // 1000

        with zipfile.ZipFile(zp) as zf:
            mems = sorted([x for x in zf.namelist() if x.endswith(".parquet")])
            l2_0 = pl.read_parquet(zf.open(mems[40]))
            ev_c = l2_0.group_by("event_type").len().to_dict(as_series=False)
            bks = l2_0.filter(pl.col("event_type") == "book")
            print(f"  L2 events: {dict(zip(ev_c['event_type'], ev_c['len']))}")
            if len(bks):
                print(f"  Book top3 bids: px={bks['bid_prices'][0][:3]} sz={bks['bid_sizes'][0][:3]}")
                print(f"  Book top3 asks: px={bks['ask_prices'][0][:3]} sz={bks['ask_sizes'][0][:3]}")

            # Compute exact Alpha Microscope: when |sig_bn_500| >= 1.0c (with base_sigma_s=0.00028),
            # what is (mid_{t+2s} - ask_{t+lat}) in cents at lat = 50ms, 150ms, 300ms?
            e50, e150, e300, dmid_2s, spr_list = [], [], [], [], []
            for n in mems[10:50]:
                ws = int(n.split("-")[-1].split(".")[0])
                l2 = pl.read_parquet(zf.open(n)).filter(
                    pl.col("best_bid").is_not_null() & pl.col("best_ask").is_not_null() & (pl.col("best_ask") > pl.col("best_bid"))
                )
                if len(l2) < 50:
                    continue
                pts = l2["timestamp"].dt.epoch("ms").to_numpy()
                bb = l2["best_bid"].to_numpy()
                ba = l2["best_ask"].to_numpy()
                pm = 0.5 * (bb + ba)
                g = np.arange(ws * 1000 + 15000, (ws + 900) * 1000 - 80000, 50, dtype=np.int64)
                ip = np.searchsorted(pts, g, side="right") - 1
                ib = np.searchsorted(bts, g, side="right") - 1
                ok = (ip >= 0) & (ib >= 0)
                if np.sum(ok) < 100:
                    continue
                g = g[ok]
                m = pm[ip[ok]]
                bid = bb[ip[ok]]
                ask = ba[ip[ok]]
                p = bpx[ib[ok]]
                rem = np.maximum(((ws + 900) * 1000 - g) / 1000.0, 10.0)
                phi = np.maximum(0.05, 1.5957 * m * (1.0 - m))
                sig = (phi[10:] / (0.00028 * np.sqrt(rem[10:]))) * np.log(p[10:] / p[:-10])
                N = len(sig) - 45
                if N <= 0:
                    continue
                s = sig[:N]
                m0 = m[10 : 10 + N]
                m2 = m[50 : 50 + N]
                a50, b50 = ask[11 : 11 + N], bid[11 : 11 + N]
                a150, b150 = ask[13 : 13 + N], bid[13 : 13 + N]
                a300, b300 = ask[16 : 16 + N], bid[16 : 16 + N]
                pos_m = (s >= 0.0105) & (m0 >= 0.15) & (m0 <= 0.85)
                neg_m = (s <= -0.0105) & (m0 >= 0.15) & (m0 <= 0.85)
                if np.any(pos_m):
                    e50.extend((m2[pos_m] - a50[pos_m]) * 100.0)
                    e150.extend((m2[pos_m] - a150[pos_m]) * 100.0)
                    e300.extend((m2[pos_m] - a300[pos_m]) * 100.0)
                    dmid_2s.extend((m2[pos_m] - m0[pos_m]) * 100.0)
                    spr_list.extend((ask[10 : 10 + N][pos_m] - bid[10 : 10 + N][pos_m]) * 100.0)
                if np.any(neg_m):
                    e50.extend((b50[neg_m] - m2[neg_m]) * 100.0)
                    e150.extend((b150[neg_m] - m2[neg_m]) * 100.0)
                    e300.extend((b300[neg_m] - m2[neg_m]) * 100.0)
                    dmid_2s.extend((m0[neg_m] - m2[neg_m]) * 100.0)
                    spr_list.extend((ask[10 : 10 + N][neg_m] - bid[10 : 10 + N][neg_m]) * 100.0)
            print(
                f"  Alpha Microscope (n={len(e50):4d}, sp={np.mean(spr_list):.2f}c): "
                f"dmid+2s={np.mean(dmid_2s):+.2f}c | ask@50ms->+2s={np.mean(e50):+.2f}c | "
                f"ask@150ms->+2s={np.mean(e150):+.2f}c | ask@300ms->+2s={np.mean(e300):+.2f}c"
            )


if __name__ == "__main__":
    main()
