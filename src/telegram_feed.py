import asyncio
from datetime import datetime, timedelta, timezone
from getpass import getpass
import hashlib
import json
from pathlib import Path
import sqlite3
import sys
import time
import unicodedata

from news_filter import (NEWS_CHANNELS, WHALE_USERNAME, LIQUIDATION_USERNAME, URL,
                         NEWS_PREFIX, primary_news_assets, asset_mentions)

LOCAL = Path("/private")


def setup():
    api_id = int(input("API ID: ").strip())
    api_hash = getpass("API hash: ").strip()
    if api_id <= 0 or not api_hash:
        raise ValueError("Thiếu thông tin Telegram")
    return {"api_id": api_id, "api_hash": api_hash}


def sources():
    yield from ((name, "NEWS") for name in NEWS_CHANNELS)
    yield WHALE_USERNAME, "WHALE"
    yield LIQUIDATION_USERNAME, "LIQUIDATION"
    yield "binanceexchange", "COMMUNITY"
    invite = LOCAL / "test-channel.txt"
    if invite.exists() and invite.read_text("utf-8-sig").strip():
        yield invite.read_text("utf-8-sig").strip(), "TEST"


async def resolve(client):
    from telethon import functions, types, utils, errors
    chats = {}
    for source, lane in sources():
        label = "TEST" if lane == "TEST" else source
        try:
            name, private = utils.parse_username(source)
            if private:
                invite = await client(functions.messages.CheckChatInviteRequest(name))
                if not isinstance(invite, types.ChatInviteAlready):
                    raise ValueError("Join channel first")
                chat = invite.chat
            else:
                chat = await client.get_entity(int(source) if source.lstrip("-").isdigit() else source)
            if chat.left or utils.get_peer_id(chat) in chats:
                raise ValueError("Missing membership or duplicate")
            chats[utils.get_peer_id(chat)] = (chat, lane, label)
            print("OK", label)
        except (errors.RPCError, ValueError, AttributeError) as error:
            print("Kiểm tra quyền thành viên:", label, type(error).__name__)
    return chats


def make_record(message, lane, label, history):
    body = (message.raw_text or "").strip()
    if not body or getattr(message, "action", None):
        return
    uid = f"{message.chat_id}:{message.id}"
    fingerprint = uid
    if lane in ("NEWS", "COMMUNITY", "TEST"):
        text = URL.sub(" ", body).strip()
        assets = asset_mentions(text) if lane == "TEST" else primary_news_assets(text)
        if not assets and lane != "TEST":
            return
        if lane == "NEWS":
            normalized = NEWS_PREFIX.sub("", unicodedata.normalize("NFKC", text))
            fingerprint = hashlib.sha256(" ".join(normalized.casefold().split()).encode()).hexdigest()
    return dict(uid=uid, lane=lane, origin=label, body=body, history=history,
                posted=int(message.date.timestamp() * 1000), received=time.time_ns() // 1000000,
                fingerprint=fingerprint)


async def collect(client, chats):
    from confluent_kafka import Producer
    from telethon import events, errors
    broker = Producer({"bootstrap.servers": "redpanda:9092", "enable.idempotence": True,
                       "message.timeout.ms": 30000})
    db = sqlite3.connect(LOCAL / "seen.sqlite3")
    db.execute("CREATE TABLE IF NOT EXISTS seen(uid TEXT PRIMARY KEY, fingerprint TEXT UNIQUE, posted INTEGER)")
    lock = asyncio.Lock()

    def publish(record):
        failures = []
        broker.produce("telegram-raw", key=record["uid"], value=json.dumps(record, ensure_ascii=False),
                       on_delivery=lambda error, msg: failures.append(error) if error else None)
        if broker.flush(35) or failures:
            raise RuntimeError("Redpanda chưa xác nhận tin")

    async def send(message, history):
        _, lane, label = chats[message.chat_id]
        row = make_record(message, lane, label, history)
        if row is None:
            return
        async with lock:
            key = (row["uid"], row["fingerprint"])
            if db.execute("SELECT 1 FROM seen WHERE uid=? OR fingerprint=?", key).fetchone():
                return
            await asyncio.to_thread(publish, row)
            with db:
                db.execute("INSERT INTO seen VALUES(?,?,?)", (*key, row["posted"]))

    @client.on(events.NewMessage(chats=list(chats)))
    async def live(event):
        await send(event.message, False)

    # Scan the overlap again on reconnect. Persist only acknowledged message keys.
    last_sync = {}
    while client.is_connected():
        end = datetime.now(timezone.utc).replace(microsecond=0)
        start = end - timedelta(days=7)
        with db:
            db.execute("DELETE FROM seen WHERE posted < ?", (int(start.timestamp()*1000),))
        for chat, lane, label in chats.values():
            if lane in ("TEST", "COMMUNITY"):
                continue
            try:
                since = last_sync.get(label, start)
                async for msg in client.iter_messages(chat, offset_date=end):
                    if msg.date < since:
                        break
                    await send(msg, True)
                last_sync[label] = end - timedelta(minutes=2)
                print("Đã đồng bộ", label)
            except errors.RPCError as error:
                print("Đồng bộ chưa đủ", label, type(error).__name__)
        # A periodic reconciliation catches updates missed during network outages.
        done, _ = await asyncio.wait([client.disconnected], timeout=3600)
        if done:
            break


async def heartbeat(client):
    marker = Path("/health/telegram")
    try:
        while True:
            if client.is_connected():
                marker.touch()
            else:
                marker.unlink(missing_ok=True)
            await asyncio.sleep(15)
    finally:
        marker.unlink(missing_ok=True)


async def main(login):
    from telethon import TelegramClient
    config = LOCAL / "telegram.json"
    if not login and not config.exists():
        raise SystemExit("Chạy telegram-login.cmd trước.")
    credentials = setup() if login else json.loads(config.read_text("utf8"))
    client = TelegramClient(str(LOCAL / "orbit"), **credentials)
    try:
        if login:
            await client.start()
            temp = config.with_suffix(".tmp")
            temp.write_text(json.dumps(credentials), encoding="utf8")
            temp.replace(config)
        else:
            await client.connect()
            if not await client.is_user_authorized():
                raise SystemExit("Cần đăng nhập lại bằng telegram-login.cmd")
        chats = await resolve(client)
        if not chats:
            raise SystemExit("Chưa có kênh hợp lệ.")
        if not login:
            pulse = asyncio.create_task(heartbeat(client))
            try:
                await collect(client, chats)
            finally:
                pulse.cancel()
                await asyncio.gather(pulse, return_exceptions=True)
    finally:
        await client.disconnect()


if __name__ == "__main__":
    asyncio.run(main("--login" in sys.argv))
