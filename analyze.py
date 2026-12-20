import sys, glob, math
import numpy as np
import pandas as pd
from statistics import NormalDist

VOL = {"btc": 0.45, "eth": 0.60}
ND = NormalDist()

def fair(s, k, tl, vol):
    sd = vol * math.sqrt(max(tl, 0.5) / 31536000)
    return ND.cdf((math.log(s / k) - 0.5 * sd * sd) / sd)

def implied_px(k, tl, vol, mid):
    sd = vol * math.sqrt(max(tl, 0.5) / 31536000)
    return k * math.exp(ND.inv_cdf(mid) * sd + 0.5 * sd * sd)

def load(prefix):
    b = pd.read_csv(prefix + "_book3.csv")
    w = pd.read_csv(prefix + "_windows.csv", header=None,
                    names=["ts", "tag", "mid", "strike_w", "settle", "inv", "fills", "pnl", "total"])
    w["up"] = (w["settle"] >= w["strike_w"]).astype(int)
    b = b.merge(w[["mid", "up", "settle"]].drop_duplicates("mid"), on="mid", how="inner")
    b["ts"] = pd.to_datetime(b["ts_utc"])
    b["asset"] = b["tag"].str.split("-").str[0]
    b["dur"] = b["tag"].str.split("-").str[-1].map({"5m": 300, "15m": 900})
    b["tl"] = b["dur"] - b["since"]
    b["bmid"] = (b["bid"] + b["ask"]) / 2
    b = b[(b["bid"] > 0) & (b["ask"] > b["bid"])]
    return b

def brier(df, col):
    return float(((df[col] - df["up"]) ** 2).mean())

def main(prefix):
    b = load(prefix)
    if b.empty:
        print("no closed windows with book data yet")
        return
    print("windows:", b["mid"].nunique(), " rows:", len(b))
    b["tlb"] = pd.cut(b["tl"], [0, 30, 60, 120, 180, 240, 300, 900])
    g = b.groupby("tlb", observed=True)
    out = pd.DataFrame({
        "n": g.size(),
        "brier_book_mid": g.apply(lambda d: brier(d, "bmid")),
        "brier_model": g.apply(lambda d: brier(d, "fair")),
    })
    print("\nBrier by time left (lower is better)")
    print(out.round(4).to_string())

    print("\nModel vol scale scan (Brier of model with vol x scale)")
    rows = []
    for sc in (0.5, 0.75, 1.0, 1.5, 2.0, 3.0):
        f = [fair(r.px, r.strike, r.tl, VOL[r.asset] * sc) for r in b.itertuples()]
        rows.append((sc, float(((np.array(f) - b["up"].values) ** 2).mean())))
    print(pd.DataFrame(rows, columns=["scale", "brier"]).round(4).to_string(index=False))

    print("\nImplied underlying price from book mid vs reference prices (bps, mid 0.05-0.95)")
    c = b[(b["bmid"] > 0.05) & (b["bmid"] < 0.95) & (b["tl"] > 20)].copy()
    c["imp"] = [implied_px(r.strike, r.tl, VOL[r.asset], r.bmid) for r in c.itertuples()]
    refs = {"bot_px": "px", "candle_px": "px_candle", "perp_mark": "perp_mark", "perp_index": "perp_index", "perp_last": "perp_last"}
    res = []
    for name, col in refs.items():
        d = c[c[col] > 0]
        if d.empty:
            continue
        e = (d["imp"] / d[col] - 1) * 1e4
        res.append((name, len(d), e.mean(), e.abs().mean(), math.sqrt((e ** 2).mean())))
    print(pd.DataFrame(res, columns=["ref", "n", "mean_bps", "mae_bps", "rmse_bps"]).round(2).to_string(index=False))

    print("\nLead/lag: corr(d implied(t), d ref(t+lag)) over 1s bins; positive lag = implied (book) leads, ref follows; negative lag = ref leads")
    c["sec"] = c["ts"].dt.floor("s")
    res = []
    for lag in range(-5, 6):
        row = {"lag_s": lag}
        for name, col in refs.items():
            xs, ys = [], []
            for mid, d in c[c[col] > 0].groupby("mid"):
                s = d.groupby("sec").agg(imp=("imp", "last"), ref=(col, "last"))
                s = s.asfreq("s").ffill(limit=3)
                di = np.log(s["imp"]).diff()
                dr = np.log(s["ref"]).diff().shift(-lag)
                m = di.notna() & dr.notna()
                xs.append(di[m].values)
                ys.append(dr[m].values)
            if xs:
                x, y = np.concatenate(xs), np.concatenate(ys)
                row[name] = float(np.corrcoef(x, y)[0, 1]) if len(x) > 30 and x.std() > 0 and y.std() > 0 else float("nan")
        res.append(row)
    print(pd.DataFrame(res).round(3).to_string(index=False))

    print("\nAge of bot price at snapshot (s):")
    epoch = (b["ts"] - pd.Timestamp("1970-01-01")).dt.total_seconds()
    print((epoch - b["px_ts"]).describe().round(2).to_string())
    print("\nBasis perp vs candle (bps):")
    print(b["basis_bp"].describe().round(2).to_string())

if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "paper")
