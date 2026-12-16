import json
import os
import time
import uuid
from datetime import datetime, timezone
from http.client import HTTPSConnection
from urllib.parse import urlencode

SYMBOLS = [coin + "/USD" for coin in ("BTC", "ETH", "SOL", "XRP", "ADA")]
PERIODS = {60: (1440, "1Min"), 3600: (168, "1Hour")}


def iso(ts):
    return datetime.fromtimestamp(ts, timezone.utc).isoformat()


class Alpaca:
    def __init__(self):
        self.http = HTTPSConnection("data.alpaca.markets", timeout=12)

    def get(self, route, **params):
        headers = {k.replace("_", "-"): os.environ[k] for k in
                   ("APCA_API_KEY_ID", "APCA_API_SECRET_KEY") if os.getenv(k)}
        path = "/v1beta3/crypto/us/" + route + "?" + urlencode(params)
        try:
            self.http.request("GET", path, headers=headers)
            response = self.http.getresponse()
            body = response.read()
            if response.status != 200:
                if response.status == 429:
                    time.sleep(max(1, int(response.getheader("X-RateLimit-Reset") or 0) - time.time()))
                raise RuntimeError(f"Alpaca {route} HTTP {response.status}")
            return json.loads(body)
        except Exception:
            self.http.close()
            raise

    def bars(self, symbols, period, start, end):
        params = dict(symbols=",".join(symbols), timeframe=PERIODS[period][1],
                      start=iso(start), end=iso(end - 1), limit=10000, sort="asc")
        while True:
            page = self.get("bars", **params)
            for symbol, items in (page.get("bars") or {}).items():
                for item in items:
                    ts = int(datetime.fromisoformat(item["t"]).timestamp())
                    if start <= ts < end:
                        yield dict(symbol=symbol, bucket=period, ts=ts, op=item["o"],
                                   hi=item["h"], lo=item["l"], cl=item["c"], vol=item["v"])
            if not page.get("next_page_token"):
                return
            params["page_token"] = page["next_page_token"]


def stream(send, flush=None):
    client = Alpaca()
    run_id = uuid.uuid4().hex
    last = {}
    due = dict.fromkeys(PERIODS, 0)
    failures = 0
    while True:
        tick = time.monotonic()
        try:
            quotes = client.get("latest/quotes", symbols=",".join(SYMBOLS))["quotes"]
            for symbol, q in quotes.items():
                stamp = datetime.fromisoformat(q["t"]).timestamp()
                if stamp <= last.get((symbol, 0), 0) or not 0 < q["bp"] <= q["ap"]:
                    continue
                mid = (q["bp"] + q["ap"]) / 2
                send(dict(symbol=symbol, bucket=0, ts=stamp, op=mid, hi=mid, lo=mid,
                          cl=mid, vol=None, bid=q["bp"], ask=q["ap"], run_id=run_id))
                last[symbol, 0] = stamp
            for period, (count, _) in PERIODS.items():
                now = int(time.time())
                if now < due[period]:
                    continue
                end = now // period * period
                oldest = end - (count + 49) * period
                start = max(oldest, min(last.get((s, period), oldest - period)
                                        for s in SYMBOLS) + period)
                if start < end:
                    n = 0
                    for record in client.bars(SYMBOLS, period, start, end):
                        key = record["symbol"], period
                        if record["ts"] > last.get(key, 0):
                            send(dict(record, run_id=run_id))
                            last[key] = record["ts"]
                            n += 1
                    if n:
                        print(f"{period}s: {n} bars", flush=True)
                ready = all(last.get((s, period)) == end - period for s in SYMBOLS)
                due[period] = end + period + 1 if ready else now + 5
            if flush:
                flush()
            failures = 0
        except (OSError, RuntimeError, ValueError, KeyError) as exc:
            print("Retry:", exc, flush=True)
            failures += 1
            time.sleep(min(30, 2 ** min(failures, 5)))
        time.sleep(max(0, tick + 1 - time.monotonic()))


if __name__ == "__main__":
    from confluent_kafka import Producer

    broker = Producer({"bootstrap.servers": "redpanda:9092", "enable.idempotence": True})

    def delivered(error, message):
        if error:
            print(error, flush=True)
            raise SystemExit(1)

    def publish(row):
        broker.produce("alpaca-raw", key=row["symbol"], value=json.dumps(row),
                       on_delivery=delivered)
        broker.poll(0)

    stream(publish)
