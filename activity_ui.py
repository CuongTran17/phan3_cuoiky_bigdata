from collections import Counter
from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
import time

import streamlit as st
from news_filter import ASSETS, NEWS_CHANNELS
from store import connect

LOCAL = timezone(timedelta(hours=7))
WINDOWS = {"5m": 5, "15m": 15, "1h": 60, "6h": 360, "24h": 1440, "7d": 10080}


def clock(ms):
    return datetime.fromtimestamp(ms / 1000, LOCAL).strftime("%d/%m %H:%M:%S")


def news_overview(summary, coins):
    rows = []
    for coin in coins:
        selected = [r for r in summary if r["coin"] == coin]
        counts = Counter()
        for r in selected:
            counts[r["category"]] += r["n"]
        total = sum(counts.values())
        sources = len({r["origin"] for r in selected})
        score = sum(r["score_sum"] for r in selected) / total if total else 0
        rows.append({"Coin": coin, "Số bài": total, "Nguồn": sources,
                     **{label: counts[label] for label in ["Bullish", "Neutral", "Bearish"]},
                     "Điểm TB": f"{score:+.3f}" if total >= 5 and sources >= 2 else "Chưa đủ dữ liệu"})
    st.dataframe(rows, hide_index=True, width="stretch")
    st.caption("Điểm TB = P(Bullish) − P(Bearish), lấy trung bình từ 5 bài và 2 nguồn trở lên. Nhãn chung chỉ hiện ở danh sách tin.")
    trend = Counter()
    for r in summary:
        if r["coin"] in coins:
            trend[clock(r["minute_ms"])[:8] + ":00", r["category"]] += r["n"]
    if trend:
        st.bar_chart([{"Giờ": hour, "Nhãn": label, "Số lượt": n}
                      for (hour, label), n in trend.items()],
                     x="Giờ", y="Số lượt", color="Nhãn", height=190)


def activity_overview(summary, lane):
    counts, amounts = Counter(), Counter()
    for row in summary:
        counts[row["category"]] += row["n"]
        amounts[row["category"]] += row["amount_usd"]
    if lane == "LIQUIDATION":
        for col, side in zip(st.columns(3), ["Long", "Short", "Tổng"]):
            amount = sum(amounts.values()) if side == "Tổng" else amounts[side]
            n = sum(counts.values()) if side == "Tổng" else counts[side]
            col.metric(f"{side} · {n:,} cảnh báo", f"${amount:,.0f}")
        st.caption("Ước tính USD theo cảnh báo của @BinanceLiquidations trong khoảng đã chọn.")
    elif counts:
        st.dataframe([{"Hướng ví": name, "Sự kiện": count, "USD": round(amounts[name], 2)}
                      for name, count in counts.most_common()], hide_index=True, width="stretch")


def demo_trace(item):
    first = st.session_state.setdefault("seen_demo", {})
    seen = first.setdefault(item["event_id"], int(time.time()*1000))
    st.caption(f"{item['origin']} · {item['uid']} · {item['category']} · {item['coin']}")
    st.text(item["body"])
    times = [("Telegram", item["posted"]), ("Telethon", item["received"]),
             ("CryptoBERT", item["processed"]), ("Flink", item["flink_ms"]), ("Streamlit", seen)]
    for col, (stage, stamp) in zip(st.columns(5), times):
        col.caption(stage)
        col.write(clock(stamp)[6:] + f".{stamp % 1000:03d}")
    st.caption(f"Từ lúc nhận đến lần đầu tab đọc tin · {(seen-item['received'])/1000:.2f}s. "
               "Mở tab trước khi gửi để đo. Telegram ghi giờ đăng đến giây.")


@st.fragment(run_every=2)
def feed(lane, coin, window, source, page):
    import sqlite3
    cutoff = (int(time.time()) // 60 - WINDOWS[window] + 1) * 60000
    demo = lane in ("TEST", "COMMUNITY")
    criteria = ["lane = ?"]
    params = [lane]
    if coin != "Tất cả":
        criteria.append("coin = ?")
        params.append(coin)
    if source != "Tất cả":
        criteria.append("origin = ?")
        params.append(source)
    where = " AND ".join(criteria)
    with closing(connect()) as db:
        db.row_factory = sqlite3.Row
        if not demo:
            summary = db.execute(f"SELECT * FROM summary WHERE minute_ms >= ? AND {where} ORDER BY minute_ms",
                                 [cutoff, *params]).fetchall()
        detail_where = where.replace("origin = ?", "json_extract(payload, '$.origin') = ?")
        rows = db.execute(f"""SELECT payload FROM events WHERE posted >= ? AND {detail_where}
                           ORDER BY posted DESC, event_id DESC LIMIT 20 OFFSET ?""",
                          [cutoff, *params, (page - 1)*20]).fetchall()
    if lane == "NEWS":
        news_overview(summary, list(ASSETS) if coin == "Tất cả" else [coin])
    elif not demo:
        activity_overview(summary, lane)
    if not rows:
        st.info("Chưa có sự kiện trên trang này. Kiểm tra bộ lọc hoặc đăng nhập bằng telegram-login.cmd.")
        return
    items = [json.loads(r[0]) for r in rows]
    if demo:
        demo_trace(items[0])
    table = []
    for item in items:
        row = {"Giờ VN": clock(item["posted"]), "Coin": item["coin"], "Loại": item["category"]}
        if lane == "WHALE":
            row.update({"USD": item["usd"], "Số lượng": item["quantity"],
                        "Từ": item["sender"], "Đến": item["receiver"]})
        elif lane == "LIQUIDATION":
            row.update({"USD": item["usd"], "Giá": item["price"]})
        else:
            row.update({"Nguồn": item["origin"], "Điểm": round(item["score"], 3),
                        "Chủ đề": item["tags"], "Tin": item["body"]})
        table.append(row)
    st.dataframe(table, hide_index=True, width="stretch")
    if lane == "NEWS":
        with st.expander("Đọc nội dung và xác suất"):
            for item in items:
                st.caption(f"{item['origin']} · {item['coin']} · Bullish {item['bullish']:.1%} · "
                           f"Neutral {item['neutral']:.1%} · Bearish {item['bearish']:.1%}")
                st.text(item["body"])


def render(section):
    lane = "NEWS"
    if section == "Market Activity":
        lane = st.radio("Luồng", ["WHALE", "LIQUIDATION"], horizontal=True,
                        format_func=lambda x: "Whale Alert" if x == "WHALE" else "Liquidations")
    if section == "Live Demo":
        lane = st.radio("Nguồn demo", ["TEST", "COMMUNITY"], horizontal=True,
                        format_func=lambda x: "Kênh TEST" if x == "TEST" else "Binance English")
    coins = ["Tất cả", *ASSETS]
    if lane == "WHALE":
        coins += ["USDT", "USDC"]
    periods = ["1h", "6h", "24h", "7d"] if lane == "NEWS" else ["5m", "15m", "1h", "24h", "7d"]
    cols = st.columns([2, 3, 2, 1])
    coin = cols[0].selectbox("Coin", coins, key=lane + "-coin")
    window = cols[1].radio("Khoảng thời gian", periods, index=len(periods)-1, horizontal=True, key=lane)
    source = cols[2].selectbox("Nguồn tin", ["Tất cả", *NEWS_CHANNELS]) if lane == "NEWS" else "Tất cả"
    page = cols[3].number_input("Trang", min_value=1, step=1, key=f"{lane}-{coin}-{window}-{source}")
    feed(lane, coin, window, source, page)
