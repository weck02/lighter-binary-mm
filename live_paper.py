import csv, os, math, time, json, argparse, logging, threading, datetime as dt
from collections import deque
from statistics import NormalDist
import requests
import websocket

BASE = "https://mainnet.zklighter.elliot.ai/api/v1"
WS_URL = "wss://mainnet.zklighter.elliot.ai/stream"
log = logging.getLogger("paper")
VOL = {"BTC": 0.45, "ETH": 0.60}
FEED = None
POLL = None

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
    r = requests.get(BASE + path, params=params, timeout=4)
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

def implied_vol(px, k, tl, mid):
    if tl <= 0 or not 0.05 < mid < 0.95:
        return None
    z = NormalDist().inv_cdf(mid)
    x = math.log(px / k)
    d = z * z + 2 * x
    if d < 0:
        return None
    cands = [c for c in (-z + math.sqrt(d), -z - math.sqrt(d)) if c > 0]
    if not cands:
        return None
    return min(cands) / math.sqrt(tl / 31536000)

class EventPoller:
    def __init__(self, tags, every):
        self.tags = tags
        self.every = every
        self.data = {}
        self.lock = threading.Lock()

    def start(self):
        threading.Thread(target=self.run, daemon=True).start()

    def get(self, tag):
        with self.lock:
            return self.data.get(tag)

    def step(self):
        now = time.time()
        for tag in self.tags:
            ent = self.get(tag)
            need = ent is None
            if ent is not None:
                live = [e for e in ent[1] if e.get("order_books") and e["start_at"] <= now * 1000 < e["end_at"]]
                age = now - ent[0]
                need = age > self.every or (not live and age > 2)
            if not need:
                continue
            try:
                evs = events(tag)
            except Exception as e:
                log.info("%s events error: %s", tag, e)
                evs = []
            if not evs and ent is not None:
                evs = ent[1]
            with self.lock:
                self.data[tag] = (time.time(), evs)

    def run(self):
        while True:
            try:
                self.step()
            except Exception as e:
                log.info("poller error: %s", e)
            time.sleep(0.5)

class Feed:
    def __init__(self, series):
        self.series = series
        self.stats = {}
        self.cand = {s: deque(maxlen=3000) for s in series}
        self.lock = threading.Lock()
        self.last_msg = 0.0
        self.nmsg = 0
        self.ws = None
        self.trade_subs = set()
        self.trades = {}
        self.perp = {}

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

    def sub_trade(self, mid):
        self.trade_subs.add(mid)
        try:
            if self.ws is not None:
                self.ws.send(json.dumps({"type": "subscribe", "channel": "trade/%s" % mid}))
        except Exception as e:
            log.info("trade subscribe error: %s", e)

    def unsub_trade(self, mid):
        self.trade_subs.discard(mid)
        with self.lock:
            self.trades.pop(mid, None)
        try:
            if self.ws is not None:
                self.ws.send(json.dumps({"type": "unsubscribe", "channel": "trade/%s" % mid}))
        except Exception as e:
            log.info("trade unsubscribe error: %s", e)

    def pop_trades(self, mid):
        with self.lock:
            out = self.trades.get(mid, [])
            self.trades[mid] = []
        return out

    def handle_trades(self, ts):
        now = time.time()
        with self.lock:
            for t in ts:
                try:
                    if t.get("type", "trade") != "trade":
                        continue
                    mid = int(t["market_id"])
                    self.trades.setdefault(mid, []).append((now, float(t["price"]), float(t["size"]), not bool(t["is_maker_ask"])))
                except (KeyError, TypeError, ValueError):
                    continue

    def on_open(self, ws):
        self.ws = ws
        ws.send(json.dumps({"type": "subscribe", "channel": "bo_market_stats/all"}))
        ws.send(json.dumps({"type": "subscribe", "channel": "market_stats/all"}))
        for sym, dur in self.series:
            ws.send(json.dumps({"type": "subscribe", "channel": "up_down_candle/%s/%s/1s" % (sym, dur)}))
        for mid in list(self.trade_subs):
            ws.send(json.dumps({"type": "subscribe", "channel": "trade/%s" % mid}))
        log.info("ws connected, subscribed bo_market_stats/all, %s and trades %s", self.series, sorted(self.trade_subs))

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
        if "market_stats" in m:
            self.handle_perp(m["market_stats"])
        if "candles" in m:
            self.handle_candles(m["candles"])
        if "trades" in m and not str(m.get("type", "")).startswith("subscribed"):
            self.handle_trades(m["trades"])

    def handle_stats(self, o):
        if not isinstance(o, dict):
            return
        items = [o] if "market_id" in o else list(o.values())
        with self.lock:
            for v in items:
                if isinstance(v, dict) and "market_id" in v:
                    self.stats[int(v["market_id"])] = v

    def handle_perp(self, o):
        if not isinstance(o, dict):
            return
        items = [o] if "symbol" in o else list(o.values())
        now = time.time()
        with self.lock:
            for v in items:
                if isinstance(v, dict) and v.get("symbol") in ("BTC", "ETH"):
                    self.perp[v["symbol"]] = (now, num(v.get("mark_price")), num(v.get("index_price")), num(v.get("last_trade_price")))

    def get_perp(self, sym):
        with self.lock:
            return self.perp.get(sym, (0.0, 0.0, 0.0, 0.0))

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
        self.qb_t = self.qa_t = 0.0
        self.qb_vol = self.qa_vol = 0.0
        self.qb_left = self.qa_left = 0.0

def main():
    global FEED, POLL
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
    ap.add_argument("--warmup", type=float, default=15.0)
    ap.add_argument("--max-disagree", type=float, default=0.10)
    ap.add_argument("--fill-model", default="trade")
    ap.add_argument("--queue", type=float, default=10.0)
    ap.add_argument("--latency", type=float, default=0.3)
    ap.add_argument("--snap-secs", type=float, default=300.0)
    ap.add_argument("--px-source", default="perp")
    ap.add_argument("--perp-field", default="mark")
    ap.add_argument("--basis-tau", type=float, default=300.0)
    ap.add_argument("--settle-delay", type=float, default=3.0)
    ap.add_argument("--vol-mode", default="adaptive")
    ap.add_argument("--vol-btc", type=float, default=0.21)
    ap.add_argument("--vol-eth", type=float, default=0.25)
    ap.add_argument("--vol-tau", type=float, default=600.0)
    ap.add_argument("--blend-start", type=float, default=90.0)
    ap.add_argument("--blend-end", type=float, default=20.0)
    ap.add_argument("--strike-refresh", type=float, default=5.0)
    ap.add_argument("--fair-clip", type=float, default=0.02)
    a = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", datefmt="%H:%M:%S")
    tags = [t.strip() for t in a.tags.split(",") if t.strip()]
    series = sorted({(t.split("-")[0].lower(), t.split("-")[-1]) for t in tags})
    FEED = Feed(series)
    FEED.start()
    POLL = EventPoller(tags, a.events_every)
    POLL.start()
    volstate = {"BTC": a.vol_btc, "ETH": a.vol_eth}
    vol_t = {}
    log.info("start v5 lighter-only px_source=%s tags=%s edge=%s size=%s max_inv=%s skew=%s hedge=%s thr=%s slip=%s pull=%s hedge_stop=%s",
             a.px_source, tags, a.edge, a.size, a.max_inv, a.skew, a.hedge, a.hedge_thr, a.slip, a.pull, a.hedge_stop)
    last_status, last_empty, last_rest = {}, {}, {}
    wins, done = {}, set()
    total = 0.0
    tf = open(a.prefix + "_trades.csv", "a", newline="")
    wf = open(a.prefix + "_windows.csv", "a", newline="")
    bpath = a.prefix + "_book3.csv"
    new_book = not os.path.exists(bpath) or os.path.getsize(bpath) == 0
    bf = open(bpath, "a", newline="")
    tw, ww, bw = csv.writer(tf), csv.writer(wf), csv.writer(bf)
    if new_book:
        bw.writerow(["ts_utc", "tag", "mid", "since", "px", "px_ts", "strike", "bid", "ask", "fair", "qb", "qa", "inv", "perp_mark", "perp_index", "perp_last", "perp_ts", "px_candle", "candle_ts", "basis_bp"])
    fpath = a.prefix + "_flow.csv"
    new_flow = not os.path.exists(fpath) or os.path.getsize(fpath) == 0
    ff = open(fpath, "a", newline="")
    fw = csv.writer(ff)
    if new_flow:
        fw.writerow(["ts_utc", "tag", "mid", "since", "trade_px", "trade_size", "taker_sells", "bid", "ask", "px", "strike"])
    last_snap = {}
    basis = {}
    fidx = {"mark": 1, "index": 2, "last": 3}[a.perp_field]
    while True:
        now = time.time()
        for tag in tags:
            sym, dur = tag.split("-")[0].upper(), tag.split("-")[-1]
            px_c, pts_c = FEED.last(sym, dur)
            px, pts = px_c, pts_c
            pp = FEED.get_perp(sym)
            if px_c is not None and pp[fidx] > 0 and now - pp[0] < 5 and now - pts_c < 10:
                raw_bp = (pp[fidx] / px_c - 1) * 1e4
                prev = basis.get(sym)
                if prev is None:
                    basis[sym] = (raw_bp, now)
                else:
                    al = 1 - math.exp(-max(now - prev[1], 0.0) / a.basis_tau)
                    basis[sym] = (prev[0] + al * (raw_bp - prev[0]), now)
            px_est = None
            if a.px_source == "perp" and px_c is not None and sym in basis and pp[fidx] > 0 and now - pp[0] < 5:
                px_est = pp[fidx] / (1 + basis[sym][0] / 1e4)
                px, pts = px_est, pp[0]
            if px is None:
                if now - last_empty.get(tag + "c", 0) > 30:
                    last_empty[tag + "c"] = now
                    log.info("%s no candles from websocket yet (msgs=%d)", tag, FEED.nmsg)
                continue
            ent = POLL.get(tag)
            live = None
            if ent:
                live = [e for e in ent[1] if e.get("order_books") and e["start_at"] <= now * 1000 < e["end_at"]]
            for w in list(wins.values()):
                if w.tag != tag or now * 1000 < w.end_ms + a.settle_delay * 1000:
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
                FEED.unsub_trade(w.mid)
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
            if px_est is not None and px_c is not None and now - pts_c < 5:
                wgt = min(1.0, max(0.0, (tl - a.blend_end) / (a.blend_start - a.blend_end)))
                px = wgt * px_est + (1 - wgt) * px_c
                pts = pp[0] if wgt >= 0.5 else pts_c
            if mid not in wins:
                k = FEED.at(sym, dur, start_s)
                if k is None and now - last_rest.get(mid, 0) > 10:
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
                log.info("%s OPEN mid=%s strike=%.2f (up_down_candle at start) joined %.0fs after start, end_in=%.0fs",
                         tag, mid, k, now - start_s, tl)
                wins[mid] = Win(mid, tag, end_ms, start_s, k)
                FEED.sub_trade(mid)
            w = wins[mid]
            st = FEED.book(mid) or {}
            bb, ba = num(st.get("best_bid_price")), num(st.get("best_ask_price"))
            trs = FEED.pop_trades(mid)
            since = now - start_s
            two_sided = bb > 0 and ba > 0 and ba > bb
            if since < a.strike_refresh:
                k2 = FEED.at(sym, dur, start_s)
                if k2 is not None:
                    w.strike = k2
            if trs:
                for rt, tp, tsz, taker_sells in trs:
                    fw.writerow([dt.datetime.utcnow().isoformat(), tag, mid, round(rt - start_s, 2), tp, tsz, int(taker_sells), bb, ba, round(px, 4), w.strike])
                ff.flush()
            vol = volstate[sym]
            fraw = min(1 - a.fair_clip, max(a.fair_clip, fair(px, w.strike, tl, vol)))
            if a.vol_mode == "adaptive" and two_sided and 30 < tl < end_ms / 1000 - start_s - 20 and abs(math.log(px / w.strike)) > 1e-4:
                iv = implied_vol(px, w.strike, tl, (bb + ba) / 2)
                if iv is not None:
                    iv = min(1.5, max(0.05, iv))
                    al = 1 - math.exp(-max(now - vol_t.get(sym, now), 1.0) / a.vol_tau) if sym in vol_t else 0.2
                    volstate[sym] += al * (iv - volstate[sym])
                    vol_t[sym] = now
            if two_sided and (since <= a.snap_secs or now - last_snap.get(mid, 0) >= 10):
                last_snap[mid] = now
                bw.writerow([dt.datetime.utcnow().isoformat(), tag, mid, round(since, 2), px, round(pts, 2), w.strike, bb, ba, round(fraw, 4), w.qb, w.qa, w.inv, pp[1], pp[2], pp[3], round(pp[0], 2), px_c, pts_c, round(basis[sym][0], 3) if sym in basis else ""])
                bf.flush()
            reason = None
            if tl < a.pull:
                reason = "pull"
            elif not two_sided:
                reason = "one-sided"
            elif since < a.warmup:
                reason = "warmup"
            elif abs(fraw - (bb + ba) / 2) > a.max_disagree:
                reason = "disagree"
            if reason:
                w.qb = w.qa = None
                if now - last_status.get(mid, 0) > a.status:
                    last_status[mid] = now
                    log.info("%s mid=%s tl=%.0fs NOQUOTE(%s) book=%.2f/%.2f fair=%.3f px=%.2f strike=%.2f inv=%s ws_age=%.0fs",
                             tag, mid, tl, reason, bb, ba, fraw, px, w.strike, w.inv, now - FEED.last_msg)
            else:
                for rt, tp, tsz, taker_sells in trs:
                    if a.fill_model != "trade":
                        break
                    if taker_sells and w.qb is not None and rt >= w.qb_t + a.latency and w.inv < a.max_inv:
                        if tp < w.qb - 1e-9:
                            avail = tsz
                        elif abs(tp - w.qb) < 1e-9:
                            w.qb_vol += tsz
                            avail = min(tsz, max(0.0, w.qb_vol - a.queue))
                        else:
                            avail = 0.0
                        q = min(avail, w.qb_left, a.max_inv - w.inv)
                        if q > 0:
                            w.cash -= w.qb * q
                            w.inv += q
                            w.fills += 1
                            w.qb_left -= q
                            log.info("%s FILL BUY %.2f @ %.2f (trade px %.2f size %.2f) inv=%.2f px=%.2f", tag, q, w.qb, tp, tsz, w.inv, px)
                            tw.writerow([dt.datetime.utcnow().isoformat(), tag, mid, "BUY", w.qb, q, px, tp])
                            tf.flush()
                            if w.qb_left <= 1e-9:
                                w.qb_t, w.qb_vol, w.qb_left = now, 0.0, a.size
                    elif (not taker_sells) and w.qa is not None and rt >= w.qa_t + a.latency and w.inv > -a.max_inv:
                        if tp > w.qa + 1e-9:
                            avail = tsz
                        elif abs(tp - w.qa) < 1e-9:
                            w.qa_vol += tsz
                            avail = min(tsz, max(0.0, w.qa_vol - a.queue))
                        else:
                            avail = 0.0
                        q = min(avail, w.qa_left, a.max_inv + w.inv)
                        if q > 0:
                            w.cash += w.qa * q
                            w.inv -= q
                            w.fills += 1
                            w.qa_left -= q
                            log.info("%s FILL SELL %.2f @ %.2f (trade px %.2f size %.2f) inv=%.2f px=%.2f", tag, q, w.qa, tp, tsz, w.inv, px)
                            tw.writerow([dt.datetime.utcnow().isoformat(), tag, mid, "SELL", w.qa, q, px, tp])
                            tf.flush()
                            if w.qa_left <= 1e-9:
                                w.qa_t, w.qa_vol, w.qa_left = now, 0.0, a.size
                if a.fill_model == "touch":
                    if w.qb is not None and ba <= w.qb and w.inv < a.max_inv:
                        w.cash -= w.qb * a.size
                        w.inv += a.size
                        w.fills += 1
                        log.info("%s FILL BUY(touch) %s @ %.2f (book ask %.2f) inv=%s px=%.2f", tag, a.size, w.qb, ba, w.inv, px)
                    elif w.qa is not None and bb >= w.qa and w.inv > -a.max_inv:
                        w.cash += w.qa * a.size
                        w.inv -= a.size
                        w.fills += 1
                        log.info("%s FILL SELL(touch) %s @ %.2f (book bid %.2f) inv=%s px=%.2f", tag, a.size, w.qa, bb, w.inv, px)
                f = fraw - a.skew * w.inv
                qb = round(min(bb, f - a.edge), 2)
                qa = round(max(ba, f + a.edge), 2)
                nqb = qb if (qb >= 0.01 and w.inv < a.max_inv) else None
                nqa = qa if (qa <= 0.99 and w.inv > -a.max_inv) else None
                if nqb != w.qb:
                    w.qb, w.qb_t, w.qb_vol, w.qb_left = nqb, now, 0.0, a.size
                if nqa != w.qa:
                    w.qa, w.qa_t, w.qa_vol, w.qa_left = nqa, now, 0.0, a.size
                if now - last_status.get(mid, 0) > a.status:
                    last_status[mid] = now
                    ik = implied_strike(px, tl, vol, (bb + ba) / 2)
                    log.info("%s mid=%s tl=%.0fs px=%.2f(age %.0fs) strike=%.2f book=%.2f/%.2f fair=%.3f impl_strike=%s quotes=%s/%s inv=%.2f perp_qty=%.5f ws_age=%.0fs vol=%.3f",
                             tag, mid, tl, px, now - pts, w.strike, bb, ba, fraw,
                             "n/a" if ik is None else "%.2f(%+.2f)" % (ik, ik - w.strike), w.qb, w.qa, w.inv, w.qty, now - FEED.last_msg, vol)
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
