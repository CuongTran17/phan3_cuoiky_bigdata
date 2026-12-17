import json
import time
from collections import Counter
from datetime import datetime
from html import escape

import plotly.graph_objects as go
import streamlit as st

from news_filter import ASSETS, NEWS_CHANNELS
from orbit_ui import (
    COLORS,
    GRAY,
    GREEN,
    LOCAL,
    RED,
    clock,
    heading,
    money,
    plot,
    price_cards,
    price_chart,
    prices,
    query,
    stacked,
    ticker,
)

WINDOWS = {"5 phút": 5, "15 phút": 15, "1 giờ": 60, "6 giờ": 360, "24 giờ": 1440, "7 ngày": 10080}
LABEL = {
    "Bullish": "Tích cực",
    "Neutral": "Trung lập",
    "Bearish": "Tiêu cực",
    "Mint": "Phát hành",
    "Burn": "Đốt",
    "Long": "Long",
    "Short": "Short",
}
SOURCES = dict(
    zip(
        NEWS_CHANNELS,
        [
            "Cointelegraph",
            "Watcher Guru",
            "Wu Blockchain",
            "CryptoPotato",
            "U.Today",
            "CryptoSlate",
            "CoinDesk",
        ],
        strict=True,
    )
)
TAGS = {
    "PRICE": "Giá",
    "REGULATION": "Pháp lý",
    "HACK": "Sự cố",
    "UPGRADE": "Nâng cấp",
    "MACRO": "Vĩ mô",
    "BULLISH_WORDS": "Từ khóa tăng",
    "BEARISH_WORDS": "Từ khóa giảm",
    "DEFI": "DeFi",
    "STABLECOIN": "Stablecoin",
    "ALTCOIN": "Altcoin",
}
ALL = "Tất cả"


def summary_rows(lane, minutes, coin=ALL, source=ALL):
    cutoff = (int(time.time()) // 60 - minutes + 1) * 60000
    return query(
        """SELECT * FROM summary WHERE lane=? AND minute_ms>=?
                    AND (?=? OR coin=?) AND (?=? OR origin=?) ORDER BY minute_ms""",
        (lane, cutoff, coin, ALL, coin, source, ALL, source),
    )


def news_rows(criteria, params):
    return query(
        """SELECT coin, posted - posted % 60000 AS minute_ms,
                  COALESCE(json_extract(payload,'$.uid'), event_id) AS uid,
                  json_extract(payload,'$.origin') AS origin,
                  json_extract(payload,'$.category') AS category,
                  COALESCE(json_extract(payload,'$.score'), 0) AS score_sum,
                  1 AS n
           FROM events WHERE """ + criteria,
        params,
    )


def news_counts(rows):
    articles = len({r["uid"] for r in rows})
    individual = sum(r["coin"] in ASSETS for r in rows)
    shared = sum((r["coin"] or "").startswith("chung ") for r in rows)
    return articles, len(rows), individual, shared


def show_news_counts(rows):
    articles, scores, individual, shared = news_counts(rows)
    counts = [
        ("Bài tin riêng biệt", articles),
        ("Tổng lượt chấm CryptoBERT", scores),
        ("Lượt chấm riêng từng coin", individual),
        ("Lượt chấm chung nhiều coin", shared),
    ]
    other = scores - individual - shared
    if other:
        counts.append(("Lượt chấm chưa gắn coin", other))
    for col, (label, value) in zip(st.columns(len(counts)), counts, strict=True):
        col.metric(label, f"{value:,}")
    st.caption(
        "Một bài có thể tạo nhiều lượt chấm khi các đoạn nói về từng coin có thể tách riêng. "
        "Nếu các coin được nhắc cùng nhau, bài nhận một lượt chấm chung. "
        "Bộ lọc một coin chỉ lấy các lượt chấm riêng của coin đó."
    )


def totals(rows, field):
    result = Counter()
    for r in rows:
        result[r["category"]] += r[field] or 0
    return result


def distribution(rows):
    st.caption("Biểu đồ chỉ tính lượt chấm riêng từng coin.")
    counts = totals([r for r in rows if r["coin"] in ASSETS], "n")
    total = sum(counts.values())
    if not total:
        st.info("Chưa có tin được chấm riêng cho từng đồng.")
        return
    fig = go.Figure(
        go.Pie(
            labels=[LABEL[k] for k in COLORS],
            values=[counts[k] for k in COLORS],
            marker=dict(colors=list(COLORS.values()), line=dict(color="white", width=3)),
            hole=0.76,
            sort=False,
            textinfo="none",
            showlegend=False,
            hovertemplate="%{label} · %{value} lượt<extra></extra>",
        )
    )
    fig.add_annotation(
        x=0.5,
        y=0.5,
        text=f"<b>{total}</b><br><span style='font-size:11px'>lượt chấm</span>",
        showarrow=False,
        font=dict(size=22, color="#172236"),
    )
    plot(fig, 164)
    st.html(
        "".join(
            f'<div class="row pulse"><span><i class="dot" style="color:{COLORS[k]}"></i> {LABEL[k]}</span>'
            f"<b>{counts[k] / total:.1%}</b></div>"
            for k in COLORS
        )
    )


def timeline(rows, minutes, lane):
    step = (
        1440
        if minutes > 1440
        else 60
        if minutes > 360
        else 15
        if minutes > 60
        else 5
        if minutes > 15
        else 1
    )
    buckets = Counter()
    colors = dict(COLORS)
    if lane == "LIQUIDATION":
        colors = {"Long": RED, "Short": GREEN}
    elif lane == "WHALE":
        colors = dict(
            zip(
                sorted({r["category"] for r in rows}),
                [GRAY, RED, GREEN, "#346fc9", "#9166cf", "#c98322", "#31576a"],
            )
        )
    for row in rows:
        if lane == "NEWS" and row["coin"] not in ASSETS:
            continue
        local_minute = row["minute_ms"] // 60000 + 420
        buckets[local_minute // step, row["category"]] += (
            row["n"] if lane == "NEWS" else row["amount_usd"]
        )
    if not buckets:
        st.caption("Chưa có dữ liệu trong khoảng đã chọn.")
        return
    end = (int(time.time()) // 60 + 420) // step
    start = (int(time.time()) // 60 + 420 - minutes + 1) // step
    keys = range(start, end + 1)
    dates = [datetime.fromtimestamp((k * step - 420) * 60, LOCAL).replace(tzinfo=None) for k in keys]
    fig = go.Figure()
    for name, color in colors.items():
        fig.add_bar(
            x=dates, y=[buckets[k, name] for k in keys], name=LABEL.get(name, name), marker_color=color
        )
    fig.update_layout(barmode="stack")
    fig.update_xaxes(tickformat="%d/%m" if step == 1440 else "%H:%M")
    if lane != "NEWS":
        fig.update_yaxes(tickprefix="$", tickformat=".2s")
    plot(fig, 270)


def activity_summary(rows, lane):
    amounts = totals(rows, "amount_usd")
    counts = totals(rows, "n")
    if lane == "LIQUIDATION":
        for col, side in zip(st.columns(3), ["Long", "Short", "Tổng"]):
            value = sum(amounts.values()) if side == "Tổng" else amounts[side]
            count = sum(counts.values()) if side == "Tổng" else counts[side]
            col.metric(f"{side} · {count:,} cảnh báo", money(value))
        if sum(amounts.values()):
            ratio = amounts["Long"] / sum(amounts.values())
            st.html(
                stacked([amounts["Long"], amounts["Short"]], [RED, GREEN])
                + f'<div class="row pulse"><span class="down">Long {ratio:.1%}</span>'
                f'<span class="up">Short {1 - ratio:.1%}</span></div>'
            )
    else:
        for col, name in zip(st.columns(3), ["Vào ví gắn nhãn sàn", "Ra khỏi ví gắn nhãn sàn", "Tổng"]):
            col.metric(name, money(sum(amounts.values()) if name == "Tổng" else amounts[name]))
        st.caption("Tổng gồm cả phát hành, đốt và các giao dịch chưa rõ hướng.")


def breakdown(rows, lane):
    if not rows:
        st.caption("Chưa có sự kiện trong khoảng đã chọn.")
        return
    field = "category" if lane == "WHALE" else "coin"
    lines = []
    for key in dict.fromkeys(r[field] for r in rows):
        group = [r for r in rows if r[field] == key]
        count = sum(r["n"] for r in group)
        usd = sum(r["amount_usd"] for r in group)
        lines.append(
            (
                usd,
                f'<div class="line"><span>{escape(LABEL.get(key, key))} '
                f'<span class="muted">({count:,})</span></span>'
                f'<b title="{usd:,.2f} USD">{money(usd)}</b></div>',
            )
        )
    st.html("".join(line for _, line in sorted(lines, reverse=True)))


@st.fragment(run_every=2)
def overview():
    history = prices()
    price_cards(history)
    left, right = st.columns([1.85, 1])
    with left.container(border=True, key="panel-0"):
        h, picker = st.columns([2, 1])
        with h:
            heading("Diễn biến giá", "24 giờ · USDT")
        coin = picker.selectbox("Cặp giao dịch", list(history), label_visibility="collapsed")
        price_chart(history[coin], coin.split("/")[0])
    with right.container(border=True, key="panel-1"):
        heading("Tâm lý tin tức", "7 ngày")
        cutoff = (int(time.time()) // 60 - WINDOWS["7 ngày"] + 1) * 60000
        rows = news_rows("lane=? AND posted>=?", ("NEWS", cutoff))
        articles, scores, _, _ = news_counts(rows)
        st.caption(f"{articles:,} bài tin riêng biệt · {scores:,} lượt chấm CryptoBERT")
        distribution(rows)
    for col, lane, title in zip(
        st.columns(2), ["WHALE", "LIQUIDATION"], ["Giao dịch cá voi", "Thanh lý Futures"]
    ):
        with col.container(border=True, key=f"panel-{lane}"):
            heading(title, "24 giờ · USD")
            rows = summary_rows(lane, 1440)
            if lane == "WHALE":
                breakdown(rows, lane)
            elif rows:
                amounts = totals(rows, "amount_usd")
                ratio = amounts["Long"] / sum(amounts.values()) if sum(amounts.values()) else 0
                st.html(
                    f'<div class="big">{money(sum(amounts.values()))}</div>'
                    + stacked([ratio, 1 - ratio], [RED, GREEN])
                    + f'<div class="row pulse"><span class="down">Long {ratio:.1%}</span>'
                    f'<span class="up">Short {1 - ratio:.1%}</span></div>'
                )
                breakdown(rows, lane)
            else:
                st.caption("Chưa có cảnh báo.")


def sentiment_cards(rows, selected):
    tiles = []
    for coin in ASSETS if selected == ALL else [selected]:
        group = [r for r in rows if r["coin"] == coin]
        counts = totals(group, "n")
        n = sum(counts.values())
        sources = len({r["origin"] for r in group})
        score = sum(r["score_sum"] for r in group) / n if n else 0
        valid = n >= 5 and sources >= 2
        reason = "Cần 5 lượt chấm" if n < 5 else "Cần 2 nguồn"
        value = f"{score:+.3f}" if valid else "—"
        style = "up" if valid and score > 0 else "down" if valid and score < 0 else ""
        tiles.append(
            f'<div class="tile">{ticker(coin)}<div class="big {style}">{value}</div>'
            f'<div class="muted">{n} lượt chấm · {sources} nguồn</div>'
            + stacked([counts[k] for k in COLORS], COLORS.values())
            + f'<div class="muted">{reason if not valid else "Điểm trung bình"}</div></div>'
        )
    st.html('<div class="cards">' + "".join(tiles) + "</div>")
    st.caption(
        "Điểm = P(tích cực) − P(tiêu cực). Cần ít nhất 5 lượt chấm riêng từ 2 nguồn để hiện điểm trung bình."
    )


def story(item):
    name = item["origin"]
    category = item["category"]
    color = COLORS[category]
    tags = " · ".join(TAGS.get(tag, tag) for tag in (item["tags"] or "").split(", ") if tag)
    title = escape(SOURCES.get(name, name))
    if name in SOURCES:
        title = f'<a href="https://t.me/{name}/{int(item["uid"].split(":")[-1])}" target="_blank" rel="noopener">{title} ↗</a>'
    body = escape(item["body"])
    st.html(f"""<div class="story"><div class="row"><div><b>{escape(item["coin"])}</b>　{title}
    <span class="muted">　{clock(item["posted"])}</span></div>
    <span class="pill" style="color:{color}">{LABEL[category]} · {item[category.lower()]:.1%}</span></div>
    <div class="body">{body[:320]}{"…" if len(body) > 320 else ""}</div>
    <div class="muted">Điểm {item["score"]:+.3f}　{escape(tags)}</div></div>""")
    if len(body) > 320:
        with st.expander("Đọc toàn bộ"):
            st.text(item["body"])


def demo_trace(item, opened):
    delay = item["flink_ms"] - item["received"]
    seen = st.session_state.setdefault("seen_demo", {}).setdefault(
        item["event_id"], int(time.time() * 1000)
    )
    label = item["category"]
    cols = st.columns(3)
    cols[0].metric("Telethon → Flink", f"{delay:,} ms")
    cols[1].metric("CryptoBERT", LABEL[label])
    cols[2].metric("Xác suất nhãn", f"{item[label.lower()]:.2%}")
    with st.container(border=True, key="panel-3"):
        heading("Theo dõi bản tin", escape(item["uid"]))
        st.text(item["body"])
        stages = [
            ("Telegram", item["posted"]),
            ("Telethon", item["received"]),
            ("CryptoBERT", item["processed"]),
            ("Flink", item["flink_ms"]),
        ]
        if item["received"] >= opened:
            stages.append(("Streamlit", seen))
        cards = []
        for i, (name, stamp) in enumerate(stages):
            suffix = f".{stamp % 1000:03d}" if i else ""
            cards.append(f'<div class="stage">{name}<b>{clock(stamp)[6:]}{suffix}</b></div>')
        st.html('<div class="cards">' + "".join(cards) + "</div>")
        st.caption("Giờ Telegram chính xác đến giây. Độ trễ nội bộ bắt đầu khi Telethon nhận tin.")
        if len(stages) == 5:
            st.caption(
                f"Đến lần đầu Streamlit đọc tin trong phiên này · {seen - item['received']:,} ms"
            )
        else:
            st.caption(
                "Tin đã có trước khi mở chế độ xem này. Gửi tin mới để đo thời gian đến Streamlit."
            )
        for k, color in COLORS.items():
            p = item[k.lower()]
            st.html(
                f'<div class="row pulse"><span>{LABEL[k]}</span><b>{p:.2%}</b></div>'
                + stacked([p, 1 - p], [color, "#edf0f4"])
            )


@st.fragment(run_every=2)
def feed(lane, coin, period, source, opened):
    minutes = WINDOWS[period]
    demo = lane in ("TEST", "COMMUNITY")
    cutoff = (int(time.time()) // 60 - minutes + 1) * 60000
    criteria = "lane=? AND posted>=?"
    params = [lane, cutoff]
    if coin != ALL:
        criteria += " AND coin=?"
        params.append(coin)
    if source != ALL:
        criteria += " AND json_extract(payload,'$.origin')=?"
        params.append(source)
    if not demo:
        if lane == "NEWS":
            rows = news_rows(criteria, params)
            show_news_counts(rows)
            sentiment_cards(rows, coin)
        else:
            rows = summary_rows(lane, minutes, coin, source)
            activity_summary(rows, lane)
        a, b = st.columns([1.8, 1])
        with a.container(border=True, key="panel-4"):
            heading("Lượt chấm riêng theo thời gian" if lane == "NEWS" else "Giá trị theo thời gian", period)
            timeline(rows, minutes, lane)
        with b.container(border=True, key="panel-5"):
            if lane == "NEWS":
                heading("Phân bố nhãn")
                distribution(rows)
            else:
                heading("Hướng giao dịch" if lane == "WHALE" else "Theo đồng tiền")
                breakdown(rows, lane)
    n = len(rows) if lane == "NEWS" else query(
        "SELECT count(*) FROM events WHERE " + criteria, params
    )[0][0]
    if not n:
        last = query("SELECT MAX(posted) FROM events WHERE lane=?", (lane,))[0][0]
        message = (
            "Chưa có tin phù hợp với bộ lọc." if not demo else "Đang chờ tin mới phù hợp với bộ lọc."
        )
        st.info(message + (f" Tin mới nhất của luồng lúc {clock(last)}." if last else ""))
        return
    size = 6 if lane == "NEWS" else 20
    pages = (n + size - 1) // size
    title, control = st.columns([4, 1])
    with title:
        unit = "lượt chấm" if lane == "NEWS" else "bản ghi"
        heading("Danh sách tin" if lane == "NEWS" else "Sự kiện", f"{n:,} {unit} · {pages} trang")
    key = f"page-{lane}-{coin}-{source}-{period}"
    if st.session_state.get(key, 1) > pages:
        st.session_state[key] = pages
    page = control.number_input(
        "Trang", min_value=1, max_value=pages, step=1, key=key, disabled=pages == 1
    )
    selected = query(
        "SELECT payload FROM events WHERE "
        + criteria
        + " ORDER BY posted DESC,event_id DESC LIMIT ? OFFSET ?",
        [*params, size, (page - 1) * size],
    )
    items = [json.loads(r[0]) for r in selected]
    if lane == "NEWS":
        with st.container(border=True, key="panel-6"):
            for item in items:
                story(item)
        return
    if demo and items:
        demo_trace(items[0], opened)
    table = []
    for item in items:
        category = item["category"]
        record = {
            "Giờ VN": clock(item["posted"]),
            "Coin": item["coin"],
            "Loại": LABEL.get(category, category),
        }
        if demo:
            record.update({"Điểm": round(item["score"], 3), "Nội dung": item["body"]})
        else:
            record["Giá trị USD"] = f"{item['usd']:,.2f}"
            if lane == "WHALE":
                record.update(
                    {"Số lượng": item["quantity"], "Từ": item["sender"], "Đến": item["receiver"]}
                )
            else:
                record["Giá thanh lý"] = item["price"]
        table.append(record)
    st.dataframe(table, hide_index=True, width="stretch")


def render(lane):
    if lane == "OVERVIEW":
        overview()
        return
    if lane == "DEMO":
        lane = st.segmented_control(
            "Nguồn demo",
            ["TEST", "COMMUNITY"],
            default="TEST",
            required=True,
            format_func=lambda x: "Kênh TEST" if x == "TEST" else "Binance English",
        )
    periods = list(WINDOWS)
    if lane == "NEWS":
        periods = periods[2:]
    else:
        periods.remove("6 giờ")
    coins = [ALL, *ASSETS] + (["USDT", "USDC"] if lane == "WHALE" else [])
    cols = st.columns([1, 2, 1.2] if lane == "NEWS" else [1, 3])
    coin = cols[0].selectbox("Đồng tiền", coins, key=lane + "coin")
    period = cols[1].segmented_control(
        "Khoảng thời gian", periods, default="7 ngày", required=True, key=lane + "period"
    )
    source = (
        cols[2].selectbox("Nguồn tin", [ALL, *NEWS_CHANNELS], format_func=lambda s: SOURCES.get(s, s))
        if lane == "NEWS"
        else ALL
    )
    if lane == "LIQUIDATION":
        st.caption("USD ước tính từ các cảnh báo của @BinanceLiquidations đã nhận.")
    feed(lane, coin, period, source, int(time.time() * 1000))
