import csv, math, time, json, argparse, logging, threading, datetime as dt
from collections import deque
from statistics import NormalDist
import requests
import websocket

BASE = "https://mainnet.zklighter.elliot.ai/api/v1"
WS_URL = "wss://mainnet.zklighter.elliot.ai/stream"
log = logging.getLogger("paper")
VOL = {"BTC": 0.45, "ETH": 0.60}
FEED = None

def ncdf(x):
    return 0.5 * (1 + math.erf(x / math.sqrt(2)))

def fair(s, k, tl, vol):
    if tl <= 0:
        return 1.0 if s >= k else 0.0
    sd = vol * math.sqrt(tl / 31536000)
    return ncdf((math.log(s / k) - 0.5 * sd * sd) / sd)

def delta(s, k, tl, vol, h=0.001):
    return (fair(s * (1 + h), k, tl, vol) - fair(s * (1 - h), k, tl, vol)) / (2 * h * s)

def num(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return 0.0

def implied_strike(s, tl, vol, mid):
    if tl <= 0 or not 0.01 < mid < 0.99:
        return None
    sd = vol * math.sqrt(tl / 31536000)
    return s * math.exp(-(NormalDist().inv_cdf(mid) * sd + 0.5 * sd * sd))

def get(path, params):
    r = requests.get(BASE + path, params=params, timeout=5)
    try:
        j = r.json()
    except ValueError:
        log.info("api %s http=%s non-json body=%r", path, r.status_code, r.text[:120])
        return {}
    if r.status_code != 200 or j.get("code") not in (200, None):
        log.info("api %s http=%s code=%s msg=%s", path, r.status_code, j.get("code"), j.get("message"))
    return j

def events(tag):
    return get("/events", {"active": "true", "tag": tag, "sort": "start_at", "order": "asc", "limit": 3}).get("events", [])

def rest_price_at(sym, dur, ts):
    r = get("/upDownCandles", {"symbol": sym.lower(), "duration": dur, "resolution": "1s",
                               "start_timestamp": int(ts - 120), "end_timestamp": int(ts + 1), "limit": 200})
    cs = [c for c in r.get("candles", []) if c["timestamp"] <= ts]
    return float(cs[-1]["close"]) if cs else None

class Feed:
    def __init__(self, series):
        self.series = series
        self.stats = {}
        self.cand = {s: deque(maxlen=3000) for s in series}
        self.lock = threading.Lock()
        self.last_msg = 0.0
        self.nmsg = 0

    def start(self):
        threading.Thread(target=self.run, daemon=True).start()

    def run(self):
        while True:
            try:
                ws = websocket.WebSocketApp(WS_URL, on_open=self.on_open, on_message=self.on_message,
                                            on_error=lambda w, e: log.info("ws error: %s", e),
                                            on_close=lambda w, c, m: log.info("ws closed %s %s", c, m))
                ws.run_forever(ping_interval=20, ping_timeout=10)
            except Exception as e:
                log.info("ws exception: %s", e)
            time.sleep(3)

    def on_open(self, ws):
        ws.send(json.dumps({"type": "subscribe", "channel": "bo_market_stats/all"}))
        for sym, dur in self.series:
            ws.send(json.dumps({"type": "subscribe", "channel": "up_down_candle/%s/%s/1s" % (sym, dur)}))
        log.info("ws connected, subscribed bo_market_stats/all and %s", self.series)

    def on_message(self, ws, raw):
        try:
            m = json.loads(raw)
        except ValueError:
            return
        if m.get("type") == "ping":
            ws.send(json.dumps({"type": "pong"}))
            return
        self.last_msg = time.time()
        self.nmsg += 1
        if "bo_market_stats" in m:
            self.handle_stats(m["bo_market_stats"])
        if "candles" in m:
            self.handle_candles(m["candles"])

    def handle_stats(self, o):
        if not isinstance(o, dict):
            return
        items = [o] if "market_id" in o else list(o.values())
        with self.lock:
            for v in items:
                if isinstance(v, dict) and "market_id" in v:
                    self.stats[int(v["market_id"])] = v

    def handle_candles(self, cs):
        with self.lock:
            for c in cs:
                d = self.cand.get((str(c.get("symbol", "")).lower(), c.get("duration")))
                if d is None:
                    continue
                ts, px = int(c["timestamp"]), float(c["close"])
                if d and d[-1][0] == ts:
                    d[-1] = (ts, px)
                elif not d or ts > d[-1][0]:
                    d.append((ts, px))
                else:
                    items = sorted(set(list(d) + [(ts, px)]))
                    d.clear()
                    d.extend(items)

    def last(self, sym, dur):
        with self.lock:
            d = self.cand[(sym.lower(), dur)]
            return (d[-1][1], d[-1][0]) if d else (None, None)

    def at(self, sym, dur, ts):
        with self.lock:
            for t, p in reversed(self.cand[(sym.lower(), dur)]):
                if t <= ts:
                    return p
        return None

    def book(self, mid):
        with self.lock:
            return self.stats.get(mid)

class Win:
    def __init__(self, mid, tag, end_ms, start_s, strike):
        self.mid, self.tag, self.end_ms, self.start_s, self.strike = mid, tag, end_ms, start_s, strike
        self.inv = 0
        self.cash = 0.0
        self.qty = 0.0
        self.pcash = 0.0
        self.fills = 0
        self.qb = None
        self.qa = None

def main():
    global FEED
    ap = argparse.ArgumentParser()
    ap.add_argument("--edge", type=float, default=0.01)
    ap.add_argument("--size", type=int, default=5)
    ap.add_argument("--max-inv", type=int, default=30)
    ap.add_argument("--skew", type=float, default=0.002)
    ap.add_argument("--hedge-thr", type=float, default=1000.0)
    ap.add_argument("--slip", type=float, default=1e-4)
    ap.add_argument("--pull", type=int, default=20)
    ap.add_argument("--hedge", type=int, default=1)
    ap.add_argument("--poll", type=float, default=1.0)
    ap.add_argument("--max-start-lag", type=int, default=15)
    ap.add_argument("--tags", default="btc-updown-15m,eth-updown-15m")
    ap.add_argument("--window", type=int, default=900)
    ap.add_argument("--hedge-stop", type=int, default=60)
    ap.add_argument("--prefix", default="paper")
    ap.add_argument("--status", type=float, default=10.0)
    ap.add_argument("--events-every", type=float, default=20.0)
    a = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", datefmt="%H:%M:%S")
    tags = [t.strip() for t in a.tags.split(",") if t.strip()]
    series = sorted({(t.split("-")[0].lower(), t.split("-")[-1]) for t in tags})
    FEED = Feed(series)
    FEED.start()
    log.info("start v3 websocket tags=%s edge=%s size=%s max_inv=%s skew=%s hedge=%s thr=%s slip=%s pull=%s hedge_stop=%s",
             tags, a.edge, a.size, a.max_inv, a.skew, a.hedge, a.hedge_thr, a.slip, a.pull, a.hedge_stop)
    last_status, last_empty, last_rest = {}, {}, {}
    evc = {}
    wins, done = {}, set()
    total = 0.0
    tf = open(a.prefix + "_trades.csv", "a", newline="")
    wf = open(a.prefix + "_windows.csv", "a", newline="")
    tw, ww = csv.writer(tf), csv.writer(wf)
    while True:
        now = time.time()
        for tag in tags:
            sym, dur = tag.split("-")[0].upper(), tag.split("-")[-1]
            px, pts = FEED.last(sym, dur)
            if px is None:
                if now - last_empty.get(tag + "c", 0) > 30:
                    last_empty[tag + "c"] = now
                    log.info("%s no candles from websocket yet (msgs=%d)", tag, FEED.nmsg)
                continue
            ent = evc.get(tag)
            live = None
            if ent:
                live = [e for e in ent[1] if e.get("order_books") and e["start_at"] <= now * 1000 < e["end_at"]]
            age = now - ent[0] if ent else 1e9
            if not live and age > 3 or age > a.events_every:
                try:
                    evc[tag] = (now, events(tag))
                except Exception as e:
                    evc[tag] = (now, ent[1] if ent else [])
                    log.info("%s events error: %s", tag, e)
                live = [e for e in evc[tag][1] if e.get("order_books") and e["start_at"] <= now * 1000 < e["end_at"]]
            for w in list(wins.values()):
                if w.tag != tag or now * 1000 < w.end_ms:
                    continue
                sT = FEED.at(sym, dur, int(w.end_ms / 1000))
                if sT is None:
                    if now * 1000 < w.end_ms + 30000:
                        continue
                    sT = px
                    log.info("%s settle price missing, using latest %.2f", tag, px)
                pay = w.inv * (1.0 if sT >= w.strike else 0.0)
                pnl = w.cash + pay
                if a.hedge and w.qty:
                    pnl += w.pcash + w.qty * sT - abs(w.qty * sT) * a.slip
                total += pnl
                ww.writerow([dt.datetime.utcnow().isoformat(), tag, w.mid, w.strike, sT, w.inv, w.fills, round(pnl, 4), round(total, 4)])
                wf.flush()
                log.info("%s CLOSE mid=%s strike=%.2f settle=%.2f result=%s inv=%s fills=%s opt_cash=%.3f payout=%.3f perp_qty=%.5f perp_pnl=%.3f pnl=%.3f total=%.3f",
                         tag, w.mid, w.strike, sT, "UP" if sT >= w.strike else "DOWN", w.inv, w.fills, w.cash, pay,
                         w.qty, pnl - w.cash - pay, pnl, total)
                del wins[w.mid]
                done.add(w.mid)
            if not live:
                if now - last_empty.get(tag, 0) > 30:
                    last_empty[tag] = now
                    log.info("%s no live event - check the tag", tag)
                continue
            ev = live[0]
            ob = ev["order_books"][0]
            mid, end_ms, start_s = ob["market_id"], ev["end_at"], int(ev["start_at"] / 1000)
            if mid in done:
                continue
            tl = end_ms / 1000 - now
            if mid not in wins:
                k = FEED.at(sym, dur, start_s)
                if k is None and now - last_rest.get(mid, 0) > 5:
                    last_rest[mid] = now
                    try:
                        k = rest_price_at(sym, dur, start_s)
                    except Exception as e:
                        log.info("%s start price error: %s", tag, e)
                if k is None:
                    if now - last_status.get("s%s" % mid, 0) > 10:
                        last_status["s%s" % mid] = now
                        log.info("%s mid=%s start price not available yet", tag, mid)
                    continue
                log.info("%s OPEN mid=%s strike=%.2f (chainlink at start) joined %.0fs after start, end_in=%.0fs",
                         tag, mid, k, now - start_s, tl)
                wins[mid] = Win(mid, tag, end_ms, start_s, k)
            w = wins[mid]
            st = FEED.book(mid) or {}
            bb, ba = num(st.get("best_bid_price")), num(st.get("best_ask_price"))
            if tl < a.pull or bb <= 0 or ba <= 0 or ba <= bb:
                if now - last_status.get(mid, 0) > a.status:
                    last_status[mid] = now
                    log.info("%s mid=%s tl=%.0fs idle (bid=%s ask=%s) ws_age=%.0fs", tag, mid, tl, bb, ba, now - FEED.last_msg)
                continue
            vol = VOL[sym]
            if w.qb is not None and ba <= w.qb and w.inv < a.max_inv:
                w.cash -= w.qb * a.size
                w.inv += a.size
                w.fills += 1
                log.info("%s FILL BUY %s @ %.2f (book ask %.2f) inv=%s px=%.2f", tag, a.size, w.qb, ba, w.inv, px)
                tw.writerow([dt.datetime.utcnow().isoformat(), tag, mid, "BUY", w.qb, a.size, px])
                tf.flush()
            elif w.qa is not None and bb >= w.qa and w.inv > -a.max_inv:
                w.cash += w.qa * a.size
                w.inv -= a.size
                w.fills += 1
                log.info("%s FILL SELL %s @ %.2f (book bid %.2f) inv=%s px=%.2f", tag, a.size, w.qa, bb, w.inv, px)
                tw.writerow([dt.datetime.utcnow().isoformat(), tag, mid, "SELL", w.qa, a.size, px])
                tf.flush()
            f = fair(px, w.strike, tl, vol) - a.skew * w.inv
            qb = round(min(bb, f - a.edge), 2)
            qa = round(max(ba, f + a.edge), 2)
            w.qb = qb if qb >= 0.01 else None
            w.qa = qa if qa <= 0.99 else None
            if now - last_status.get(mid, 0) > a.status:
                last_status[mid] = now
                ik = implied_strike(px, tl, vol, (bb + ba) / 2)
                log.info("%s mid=%s tl=%.0fs px=%.2f(age %.0fs) strike=%.2f book=%.2f/%.2f fair=%.3f impl_strike=%s quotes=%s/%s inv=%s perp_qty=%.5f ws_age=%.0fs",
                         tag, mid, tl, px, now - pts, w.strike, bb, ba, f + a.skew * w.inv,
                         "n/a" if ik is None else "%.2f(%+.2f)" % (ik, ik - w.strike), w.qb, w.qa, w.inv, w.qty, now - FEED.last_msg)
            if a.hedge and (tl > a.hedge_stop or (w.inv == 0 and w.qty)):
                target = -w.inv * delta(px, w.strike, tl, vol) * px
                cur_not = w.qty * px
                if abs(target - cur_not) > a.hedge_thr:
                    d = target - cur_not
                    log.info("%s HEDGE notional %.0f -> %.0f (trade %.0f) px=%.2f", tag, cur_not, target, d, px)
                    w.qty += d / px
                    w.pcash -= d + abs(d) * a.slip
        time.sleep(a.poll)

if __name__ == "__main__":
    main()
