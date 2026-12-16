import json
import os
import sqlite3
import time

PATH = os.getenv("SQLITE_PATH", "market.db")


def connect():
    db = sqlite3.connect(PATH, timeout=15)
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("""CREATE TABLE IF NOT EXISTS bars(
        symbol TEXT, bucket INTEGER, ts INTEGER, op REAL, hi REAL, lo REAL,
        cl REAL, vol REAL, sma20 REAL, sma50 REAL, confirmed INTEGER,
        PRIMARY KEY(symbol,bucket,ts))""")
    db.execute("CREATE TABLE IF NOT EXISTS quotes(symbol TEXT PRIMARY KEY, ts REAL, price REAL)")
    return db


def save(db, row):
    s, period, stamp = row["symbol"], row["bucket"], row["ts"]
    if period:
        db.execute("""INSERT OR REPLACE INTO bars VALUES
            (:symbol,:bucket,:ts,:op,:hi,:lo,:cl,:vol,:sma20,:sma50,1)""", row)
        return
    price = row["cl"]
    update = db.execute("""INSERT INTO quotes VALUES(?,?,?)
        ON CONFLICT(symbol) DO UPDATE SET ts=excluded.ts, price=excluded.price
        WHERE excluded.ts > quotes.ts""", (s, stamp, price))
    if not update.rowcount:
        return
    for interval in (60, 3600):
        opened = int(stamp) // interval * interval
        db.execute("""INSERT INTO bars VALUES(?,?,?,?,?,?,?,NULL,NULL,NULL,0)
            ON CONFLICT(symbol,bucket,ts) DO UPDATE SET
            hi=max(hi,excluded.hi), lo=min(lo,excluded.lo), cl=excluded.cl
            WHERE confirmed=0""", (s, interval, opened, price, price, price, price))


def consume():
    from confluent_kafka import Consumer
    db = connect()
    client = Consumer({"bootstrap.servers": "redpanda:9092", "group.id": "sqlite",
                       "auto.offset.reset": "earliest", "enable.auto.commit": False})
    client.subscribe(["alpaca-processed"])
    next_cleanup = 0
    while True:
        messages = client.consume(500, timeout=0.4)
        if not messages:
            continue
        with db:
            for msg in messages:
                if msg.error():
                    raise RuntimeError(msg.error())
                save(db, json.loads(msg.value()))
            if time.time() > next_cleanup:
                db.execute("DELETE FROM bars WHERE ts < ?", (time.time() - 9 * 86400,))
                next_cleanup = time.time() + 3600
        client.commit(asynchronous=False)


if __name__ == "__main__":
    consume()
