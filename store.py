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
    db.executescript("""
        CREATE TABLE IF NOT EXISTS price_timings(
            symbol TEXT NOT NULL, bucket INTEGER NOT NULL, observed_ms INTEGER NOT NULL,
            output_ms INTEGER NOT NULL, PRIMARY KEY(symbol,bucket,observed_ms)
        ) WITHOUT ROWID;
        CREATE INDEX IF NOT EXISTS price_timings_expiry ON price_timings(observed_ms);
        CREATE TABLE IF NOT EXISTS events(
            event_id TEXT PRIMARY KEY, lane TEXT, coin TEXT, posted INTEGER, payload TEXT);
        CREATE INDEX IF NOT EXISTS events_by_time ON events(lane, posted DESC);
        CREATE TABLE IF NOT EXISTS summary(
            minute_ms INTEGER, lane TEXT, coin TEXT, origin TEXT, category TEXT,
            n INTEGER, amount_usd REAL, score_sum REAL,
            PRIMARY KEY(minute_ms,lane,coin,origin,category));
        CREATE INDEX IF NOT EXISTS summary_by_time ON summary(lane, minute_ms);
    """)
    return db


def ingest(db, topic, row, output_ms=None):
    if topic == "binance-processed":
        save(db, row)
        observed = row.get("observed_ms")
        # A timestamp from an old replay should not look like a fresh update.
        if (
            row.get("confirmed") is False
            and output_ms is not None
            and observed is not None
            and output_ms >= observed >= time.time_ns() // 1_000_000 - 120_000
        ):
            db.execute(
                """INSERT INTO price_timings VALUES(?,?,?,?)
                   ON CONFLICT(symbol,bucket,observed_ms) DO UPDATE
                   SET output_ms=MIN(output_ms, excluded.output_ms)""",
                (row["symbol"], row["bucket"], observed, output_ms),
            )
    elif topic == "orbit-details":
        db.execute("INSERT OR IGNORE INTO events VALUES(?,?,?,?,?)",
                   (row["event_id"], row["lane"], row["coin"], row["posted"],
                    json.dumps(row, ensure_ascii=False)))
    elif topic == "orbit-summary":
        db.execute("""INSERT INTO summary VALUES
            (:minute_ms,:lane,:coin,:origin,:category,:n,:amount_usd,:score_sum)
            ON CONFLICT(minute_ms,lane,coin,origin,category) DO UPDATE SET
              n=excluded.n, amount_usd=excluded.amount_usd, score_sum=excluded.score_sum
            WHERE excluded.n >= summary.n""", row)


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
    client.subscribe(["binance-processed", "orbit-details", "orbit-summary"])
    next_cleanup = 0
    while True:
        messages = client.consume(500, timeout=0.4)
        if not messages:
            continue
        with db:
            for msg in messages:
                if msg.error():
                    raise RuntimeError(msg.error())
                if msg.value() is not None:
                    _, output_ms = msg.timestamp()
                    ingest(db, msg.topic(), json.loads(msg.value()), output_ms)
            if time.time() > next_cleanup:
                db.execute(
                    "DELETE FROM price_timings WHERE observed_ms < ?",
                    (time.time_ns() // 1_000_000 - 120_000,),
                )
                db.execute("DELETE FROM bars WHERE ts < ?", (time.time() - 9 * 86400,))
                cutoff = int((time.time() - 30 * 86400) * 1000)
                db.execute("DELETE FROM events WHERE posted < ?", (cutoff,))
                db.execute("DELETE FROM summary WHERE minute_ms < ?", (cutoff,))
                next_cleanup = time.time() + 3600
        client.commit(asynchronous=False)


if __name__ == "__main__":
    consume()
