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
        trade_count INTEGER, close_ms INTEGER, observed_ms INTEGER,
        PRIMARY KEY(symbol,bucket,ts))""")
    return db


def save(db, row):
    db.execute("""
        INSERT INTO bars VALUES
            (:symbol,:bucket,:ts,:op,:hi,:lo,:cl,:vol,:sma20,:sma50,:confirmed,
             :trade_count,:close_ms,:observed_ms)
        ON CONFLICT(symbol,bucket,ts) DO UPDATE SET
            op=excluded.op, hi=excluded.hi, lo=excluded.lo, cl=excluded.cl,
            vol=excluded.vol, sma20=excluded.sma20, sma50=excluded.sma50,
            confirmed=excluded.confirmed, trade_count=excluded.trade_count,
            close_ms=excluded.close_ms, observed_ms=excluded.observed_ms
        WHERE excluded.confirmed > bars.confirmed
           OR (excluded.confirmed = bars.confirmed AND excluded.observed_ms >= bars.observed_ms)
    """, {"sma20": None, "sma50": None, **row})


def consume():
    from confluent_kafka import Consumer
    db = connect()
    client = Consumer({"bootstrap.servers": "redpanda:9092", "group.id": "binance-sqlite",
                       "auto.offset.reset": "earliest", "enable.auto.commit": False})
    client.subscribe(["binance-processed"])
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
