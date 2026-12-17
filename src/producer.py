import json
import os
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from http.client import HTTPSConnection, HTTPException
from urllib.parse import urlencode

SYMBOLS = [asset + "/USDT" for asset in ("BTC", "ETH", "SOL", "XRP", "ADA")]
PERIODS = {60: (1440, "1m"), 3600: (168, "1h")}
POLL = {60: 1, 3600: 5}
HOST = "data-api.binance.vision"


class Binance:
    def __init__(self):
        self.connections = threading.local()
        self.pause_until = 0.0
        self.rate_lock = threading.Lock()

    def get(self, endpoint, **params):
        with self.rate_lock:
            if self.pause_until > time.monotonic():
                raise RuntimeError("Đang chờ giới hạn Binance REST")
        http = getattr(self.connections, "http", None)
        if http is None:
            http = self.connections.http = HTTPSConnection(HOST, timeout=5)
        try:
            http.request("GET", "/api/v3/" + endpoint + "?" + urlencode(params))
            response = http.getresponse()
            body = response.read()
            if response.status in (418, 429):
                retry = response.getheader("Retry-After", "")
                wait = int(retry) if retry.isdigit() else 60
                with self.rate_lock:
                    self.pause_until = max(self.pause_until, time.monotonic() + max(wait, 1))
            if response.status != 200:
                raise RuntimeError(f"Binance {endpoint} HTTP {response.status}")
            return json.loads(body)
        except (OSError, HTTPException, RuntimeError, ValueError):
            http.close()
            raise

    @staticmethod
    def candle(symbol, period, row, confirmed, observed_ms):
        return dict(symbol=symbol, bucket=period, ts=int(row[0]) // 1000,
                    close_ms=int(row[6]), observed_ms=observed_ms, confirmed=confirmed,
                    op=float(row[1]), hi=float(row[2]), lo=float(row[3]), cl=float(row[4]),
                    vol=float(row[5]), trade_count=int(row[8]))

    def bars(self, symbol, period, start, end):
        cursor = start * 1000
        end_ms = end * 1000
        while cursor < end_ms:
            observed_ms = time.time_ns() // 1_000_000
            items = self.get("klines", symbol=symbol.replace("/", ""), interval=PERIODS[period][1],
                             startTime=cursor, endTime=end_ms - 1, limit=1000)
            if not items:
                return
            for item in items:
                if cursor <= item[0] <= item[6] < end_ms:
                    yield self.candle(symbol, period, item, True, observed_ms)
            cursor = items[-1][0] + period * 1000

    def recent(self, symbol, period):
        observed_ms = time.time_ns() // 1_000_000
        items = self.get("klines", symbol=symbol.replace("/", ""), interval=PERIODS[period][1], limit=2)
        # A later opening time confirms the previous candle has closed on Binance.
        return [self.candle(symbol, period, item, i < len(items) - 1, observed_ms)
                for i, item in enumerate(items)]


def stream(send, flush=None):
    client = Binance()
    run_id = uuid.uuid4().hex
    server_time = client.get("time")["serverTime"] // 1000
    keys = [(symbol, period) for symbol in SYMBOLS for period in PERIODS]
    last_closed = {}
    scheduled = dict.fromkeys(keys, 0.0)
    errors = (OSError, HTTPException, RuntimeError, ValueError)

    def load(key):
        symbol, period = key
        closed = last_closed.get(key)
        if closed is None:
            cutoff = server_time // period * period
            start = cutoff - (PERIODS[period][0] + 49) * period
            return list(client.bars(symbol, period, start, cutoff))
        recent = client.recent(symbol, period)
        if recent and recent[0]["ts"] > closed + period:
            return [*client.bars(symbol, period, closed + period, recent[0]["ts"]), *recent]
        return recent

    with ThreadPoolExecutor(max_workers=len(keys)) as pool:
        pending = {}
        while True:
            now = time.monotonic()
            for key in keys:
                if key not in pending and now >= scheduled[key]:
                    pending[key] = pool.submit(load, key)
                    scheduled[key] = now + POLL[key[1]]
            ready = {future: key for key, future in pending.items() if future.done()}
            for future in as_completed(ready):
                key = ready[future]
                del pending[key]
                try:
                    rows = future.result()
                except errors as exc:
                    print(f"{key}: {exc}", flush=True)
                    scheduled[key] = time.monotonic() + 5
                    continue
                if not rows:
                    scheduled[key] = time.monotonic() + 5
                if key not in last_closed and rows:
                    print(f"{key[0]} {key[1]}s: {len(rows)} nến lịch sử", flush=True)
                for row in rows:
                    stamp = row["ts"]
                    if stamp <= last_closed.get(key, 0):
                        continue
                    send(dict(row, run_id=run_id))
                    if row["confirmed"]:
                        last_closed[key] = stamp
                if rows and flush:
                    flush()
            time.sleep(0.05)


if __name__ == "__main__":
    from confluent_kafka import Producer

    broker = Producer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092"),
                       "enable.idempotence": True})

    def delivered(error, message):
        if error:
            raise RuntimeError(error)

    def publish(row):
        broker.produce("binance-raw", key=row["symbol"], value=json.dumps(row),
                       on_delivery=delivered)
        broker.poll(0)

    try:
        stream(publish, lambda: broker.poll(0))
    finally:
        broker.flush(5)
