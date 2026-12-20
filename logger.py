import requests, time, csv, datetime as dt
BASE = "https://mainnet.zklighter.elliot.ai/api/v1"
TAGS = ["btc-updown-15m", "eth-updown-15m"]  # verify tags against the events response
SPOT = "https://api.coinbase.com/v2/prices/{}-USD/spot"

def spot(sym):
    return float(requests.get(SPOT.format(sym), timeout=5).json()["data"]["amount"])

with open("lighter_bo_log.csv", "a", newline="") as f:
    w = csv.writer(f)
    while True:
        for tag in TAGS:
            try:
                r = requests.get(f"{BASE}/events", params={"active": "true", "tag": tag,
                                 "sort": "start_at", "order": "asc", "limit": 2}, timeout=5).json()
                px = spot(tag.split("-")[0].upper())
                for ev in r.get("events", []):
                    for ob in ev["order_books"]:
                        s = ob["stats"]
                        w.writerow([dt.datetime.utcnow().isoformat(), tag, ob["market_id"],
                                    ob["end_timestamp"], s["best_bid_price"], s["best_ask_price"],
                                    s["daily_quote_token_volume"], ob["open_interest"], px])
                f.flush()
            except Exception as e:
                print("error:", e)
        time.sleep(2)
