import json
import re
import sys
import time

from news_filter import (ASSETS, TOPICS, LIQUIDATION_EVENT, LIQUIDATION_USD, URL,
                         asset_mentions, primary_news_assets, news_passages)
from sentiment import CryptoBert, whale_transfer

WHALE = re.compile(
    r"([\d,]+(?:\.\d+)?)\s+[$#]?([A-Z0-9]+)\s*\(\s*\$?([\d,.]+)\s*USD\)\s*"
    r"(transferred|moved|sent|minted|burned)\b", re.I)
TAGS = {
    "ETF": r"\betfs?\b", "PRICE": r"price|rally|crash|surge|falls?|drops?",
    "REGULATION": r"\bsec\b|regulat|lawsuit", "HACK": r"hack|exploit|breach",
    "UPGRADE": r"upgrade|hard fork|mainnet", "MACRO": r"\bfed\b|inflation|interest rates?",
}


def number(value):
    return float(value.replace(",", ""))


def parse_activity(row):
    text = URL.sub("", row["body"]).strip()
    if row["lane"] == "LIQUIDATION":
        match = LIQUIDATION_EVENT.search(text)
        amount = LIQUIDATION_USD.search(text)
        if not match or not amount:
            return
        coin = match[1].upper()
        if coin not in ASSETS:
            return
        factor = {"": 1, "K": 1000, "M": 10**6, "B": 10**9}[amount[2].upper()]
        price = re.search(r"\bat\s+\$([\d,]+(?:\.\d+)?)", text, re.I)
        return dict(coin=coin, category=match[2].title(), usd=number(amount[1])*factor,
                    price=number(price[1]) if price else None)

    match = WHALE.search(text)
    if not match:
        return
    coin = match[2].upper()
    if coin not in ASSETS and coin not in ("USDT", "USDC"):
        return
    transfer = whale_transfer(re.sub(r"\s+Details\s*$", "", text))
    category = {"minted": "Mint", "burned": "Burn"}.get(match[4].lower(), "Chưa rõ")
    return dict(coin=coin, usd=number(match[3]), quantity=number(match[1]),
                category=transfer.direction if transfer else category,
                sender=transfer.sender if transfer else "", receiver=transfer.receiver if transfer else "")


def transform(row, model):
    if row["lane"] in ("WHALE", "LIQUIDATION"):
        parsed = parse_activity(row)
        if parsed:
            yield {**row, **parsed}
        return
    body = URL.sub(" ", row["body"]).strip()
    coins = asset_mentions(body) if row["lane"] == "TEST" else primary_news_assets(body)
    passages = news_passages(body, coins) if coins else [("DEMO", body)]
    tags = [tag for tag, regex in TAGS.items() if re.search(regex, body, re.I)]
    tags.extend(tag for tag, regex in TOPICS.items() if regex.search(body))
    predictions = model.predict([text for _, text in passages])
    for (coin, _), probs in zip(passages, predictions, strict=True):
        yield dict(row, coin=coin, category=max(probs, key=probs.get),
                   tags=", ".join(tags), score=probs["Bullish"] - probs["Bearish"],
                   bullish=probs["Bullish"], neutral=probs["Neutral"], bearish=probs["Bearish"])


def main(nlp):
    from confluent_kafka import Consumer, Producer
    lanes = ("NEWS", "COMMUNITY", "TEST") if nlp else ("WHALE", "LIQUIDATION")
    model = CryptoBert() if nlp else None
    settings = {"bootstrap.servers": "redpanda:9092"}
    consumer = Consumer({**settings, "group.id": "orbit-" + lanes[0], "enable.auto.commit": False,
                         "auto.offset.reset": "earliest"})
    producer = Producer({**settings, "enable.idempotence": True})
    consumer.subscribe(["telegram-raw"])
    while True:
        batch = consumer.consume(32, timeout=0.25)
        if not batch:
            continue
        failures = []
        for msg in batch:
            if msg.error():
                raise RuntimeError(msg.error())
            row = json.loads(msg.value())
            if row["lane"] not in lanes:
                continue
            for item in transform(row, model):
                item["processed"] = time.time_ns() // 1000000
                item["event_id"] = item["uid"] + ":" + item["coin"]
                producer.produce("orbit-events", key=item["event_id"],
                                 value=json.dumps(item, ensure_ascii=False),
                                 on_delivery=lambda err, msg: failures.append(err) if err else None)
        if producer.flush(30) or failures:
            raise RuntimeError("Không ghi được orbit-events")
        consumer.commit(asynchronous=False)


if __name__ == "__main__":
    main("--nlp" in sys.argv)
