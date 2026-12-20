import requests, time, csv, datetime as dt
BASE = "https://mainnet.zklighter.elliot.ai/api/v1"
TAGS = ["btc-updown-15m", "eth-updown-15m", "btc-updown-5m", "eth-updown-5m"]
SLEEP = 12

with open("lighter_bo_log2.csv", "a", newline="") as f:
    w = csv.writer(f)
    while True:
        for tag in TAGS:
            try:
                r = requests.get(BASE + "/events", params={"active": "true", "tag": tag,
                                 "sort": "start_at", "order": "asc", "limit": 2}, timeout=5)
                j = r.json()
                if r.status_code != 200:
                    print("http", r.status_code, j.get("message"), flush=True)
                    continue
                now = dt.datetime.now(dt.timezone.utc).isoformat()
                for ev in j.get("events", []):
                    for ob in ev["order_books"]:
                        s = ob["stats"]
                        w.writerow([now, tag, ob["market_id"], ev["start_at"], ev["end_at"],
                                    s["best_bid_price"], s["best_ask_price"],
                                    s["daily_quote_token_volume"], ob["open_interest"]])
                f.flush()
            except Exception as e:
                print("error:", e, flush=True)
            time.sleep(SLEEP / len(TAGS))
