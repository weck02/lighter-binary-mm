import csv, math, time, argparse, datetime as dt
import requests

BASE = "https://mainnet.zklighter.elliot.ai/api/v1"
SPOT = "https://api.coinbase.com/v2/prices/{}-USD/spot"
TAGS = ["btc-updown-15m", "eth-updown-15m"]
VOL = {"BTC": 0.45, "ETH": 0.60}

def ncdf(x):
    return 0.5 * (1 + math.erf(x / math.sqrt(2)))

def fair(s, k, tl, vol):
    if tl <= 0:
        return 1.0 if s > k else 0.0
    sd = vol * math.sqrt(tl / 31536000)
    return ncdf((math.log(s / k) - 0.5 * sd * sd) / sd)

def delta(s, k, tl, vol, h=0.001):
    return (fair(s * (1 + h), k, tl, vol) - fair(s * (1 - h), k, tl, vol)) / (2 * h * s)

def spot(sym):
    return float(requests.get(SPOT.format(sym), timeout=5).json()["data"]["amount"])

def events(tag):
    r = requests.get(BASE + "/events", params={"active": "true", "tag": tag, "sort": "start_at",
                     "order": "asc", "limit": 2}, timeout=5).json()
    return r.get("events", [])

class Win:
    def __init__(self, mid, tag, end_ms, strike):
        self.mid, self.tag, self.end_ms, self.strike = mid, tag, end_ms, strike
        self.inv = 0
        self.cash = 0.0
        self.qty = 0.0
        self.pcash = 0.0
        self.fills = 0
        self.qb = None
        self.qa = None

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--edge", type=float, default=0.01)
    ap.add_argument("--size", type=int, default=5)
    ap.add_argument("--max-inv", type=int, default=30)
    ap.add_argument("--skew", type=float, default=0.002)
    ap.add_argument("--hedge-thr", type=float, default=1000.0)
    ap.add_argument("--slip", type=float, default=1e-4)
    ap.add_argument("--pull", type=int, default=20)
    ap.add_argument("--hedge", type=int, default=1)
    ap.add_argument("--poll", type=float, default=2.0)
    ap.add_argument("--max-start-lag", type=int, default=15)
    a = ap.parse_args()
    wins = {}
    done = set()
    total = 0.0
    tf = open("paper_trades.csv", "a", newline="")
    wf = open("paper_windows.csv", "a", newline="")
    tw, ww = csv.writer(tf), csv.writer(wf)
    while True:
        now = time.time()
        for tag in TAGS:
            sym = tag.split("-")[0].upper()
            try:
                evs = events(tag)
                px = spot(sym)
            except Exception as e:
                print("error:", e, flush=True)
                continue
            for w in list(wins.values()):
                if w.tag == tag and now * 1000 >= w.end_ms:
                    sT = px
                    pay = w.inv * (1.0 if sT > w.strike else 0.0)
                    pnl = w.cash + pay
                    if a.hedge and w.qty:
                        pnl += w.pcash + w.qty * sT - abs(w.qty * sT) * a.slip
                    total += pnl
                    ww.writerow([dt.datetime.utcnow().isoformat(), tag, w.mid, w.strike, sT, w.inv, w.fills, round(pnl, 4), round(total, 4)])
                    wf.flush()
                    print("window", tag, w.mid, "inv", w.inv, "fills", w.fills, "pnl %.3f total %.3f" % (pnl, total), flush=True)
                    del wins[w.mid]
                    done.add(w.mid)
            cur = [e for e in evs if e["order_books"] and e["order_books"][0]["end_timestamp"] > now * 1000]
            if not cur:
                continue
            ob = cur[0]["order_books"][0]
            mid, end_ms = ob["market_id"], ob["end_timestamp"]
            if mid in done:
                continue
            tl = end_ms / 1000 - now
            if mid not in wins:
                lag = 900 - tl
                if lag > a.max_start_lag:
                    done.add(mid)
                    continue
                wins[mid] = Win(mid, tag, end_ms, px)
            w = wins[mid]
            st = ob["stats"]
            bb, ba = float(st["best_bid_price"]), float(st["best_ask_price"])
            if tl < a.pull or bb <= 0 or ba <= 0 or ba <= bb:
                continue
            vol = VOL[sym]
            if w.qb is not None and ba <= w.qb and w.inv < a.max_inv:
                w.cash -= w.qb * a.size
                w.inv += a.size
                w.fills += 1
                tw.writerow([dt.datetime.utcnow().isoformat(), tag, mid, "BUY", w.qb, a.size, px])
                tf.flush()
            elif w.qa is not None and bb >= w.qa and w.inv > -a.max_inv:
                w.cash += w.qa * a.size
                w.inv -= a.size
                w.fills += 1
                tw.writerow([dt.datetime.utcnow().isoformat(), tag, mid, "SELL", w.qa, a.size, px])
                tf.flush()
            f = fair(px, w.strike, tl, vol) - a.skew * w.inv
            qb = round(min(bb, f - a.edge), 2)
            qa = round(max(ba, f + a.edge), 2)
            w.qb = qb if qb >= 0.01 else None
            w.qa = qa if qa <= 0.99 else None
            if a.hedge and tl > 60:
                target = -w.inv * delta(px, w.strike, tl, vol) * px
                cur_not = w.qty * px
                if abs(target - cur_not) > a.hedge_thr:
                    d = target - cur_not
                    w.qty += d / px
                    w.pcash -= d + abs(d) * a.slip
        time.sleep(a.poll)

if __name__ == "__main__":
    main()
