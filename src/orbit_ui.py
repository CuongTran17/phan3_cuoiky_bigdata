import base64
import sqlite3
import time
from contextlib import closing
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from pathlib import Path
from statistics import median

import plotly.graph_objects as go
import streamlit as st

from producer import POLL, SYMBOLS
from store import connect

LOCAL = timezone(timedelta(hours=7))
ASSETS = Path(__file__).resolve().parents[1] / "assets"
RED, GREEN, GRAY = "#cb1935", "#009674", "#99a8bc"
COLORS = {"Bullish": GREEN, "Bearish": RED, "Neutral": GRAY}
NAMES = dict(BTC="Bitcoin", ETH="Ethereum", SOL="Solana", XRP="XRP", ADA="Cardano")


@lru_cache
def encoded(name):
    return base64.b64encode((ASSETS / name).read_bytes()).decode()


def clock(ms):
    return datetime.fromtimestamp(ms / 1000, LOCAL).strftime("%d/%m %H:%M:%S")


def money(value):
    if value is None:
        return "—"
    for scale, suffix in [(1e9, "B"), (1e6, "M"), (1e3, "K")]:
        if abs(value) >= scale:
            return f"${value / scale:,.2f}{suffix}"
    return f"${value:,.2f}"


def quote(coin, value):
    return f"{value:,.4f}" if coin in ("XRP", "ADA") else f"{value:,.2f}"


def heading(title, note=""):
    st.html(
        f'<div class="row"><div class="section">{title}</div><span class="muted">{note}</span></div>'
    )


def ticker(coin, extra=""):
    logo = encoded(coin.lower() + ".svg")
    return f'<div class="ticker"><img src="data:image/svg+xml;base64,{logo}" alt="">{coin}<small>{extra}</small></div>'


def query(sql, params=()):
    with closing(connect()) as db:
        db.row_factory = sqlite3.Row
        return db.execute(sql, params).fetchall()


def price_realtime(symbol, bucket):
    now = time.time_ns() // 1_000_000
    rows = query(
        """SELECT observed_ms, output_ms FROM price_timings
           WHERE symbol=? AND bucket=? AND observed_ms BETWEEN ? AND ?
           ORDER BY observed_ms""",
        (symbol, bucket, now - 60_000, now),
    )
    if not rows:
        last = query(
            "SELECT MAX(observed_ms) FROM bars WHERE symbol=? AND bucket=?",
            (symbol, bucket),
        )[0][0]
        if last and (now - last) / 1000 > max(10, POLL[bucket] * 4):
            st.caption(f"🟠 Luồng giá chưa cập nhật · Lần gần nhất {clock(last)} (giờ VN)")
        else:
            st.caption("⚪ Đang chờ mẫu đo từ luồng giá")
        return
    latest = rows[-1]["observed_ms"]
    age = (now - latest) / 1000
    if age > max(10, POLL[bucket] * 4):
        st.caption(f"🟠 Giá cập nhật chậm · Lần cập nhật gần nhất cách đây {age:.0f} giây")
        return
    if len(rows) < 3:
        st.caption("🟢 Đang nhận dữ liệu · Đang thu thập mẫu đo")
        return
    interval = (latest - rows[0]["observed_ms"]) / (len(rows) - 1) / 1000
    delay = median(row["output_ms"] - row["observed_ms"] for row in rows)
    seconds = f"{interval:.2f}".replace(".", ",")
    st.caption(
        f"🟢 Đang nhận dữ liệu · Cập nhật trung bình {seconds} giây/lần · "
        f"Độ trễ xử lý {delay:.0f} ms"
    )
    st.caption(
        f"{len(rows)} bản cập nhật của nến đang mở trong 60 giây gần nhất. "
        "Độ trễ trung vị từ lúc bắt đầu gọi Binance REST đến dấu thời gian của bản ghi Flink "
        "trên Redpanda, trước khi hiển thị trên Streamlit."
    )


def prices():
    now = int(time.time()) // 60 * 60
    history = {symbol: [] for symbol in SYMBOLS}
    for row in query(
        "SELECT symbol,ts,cl,op,observed_ms FROM bars WHERE bucket=60 AND ts>=? ORDER BY ts",
        (now - 86400,),
    ):
        history[row["symbol"]].append(row)
    return history


def spark(values, color, coin):
    low = min(values)
    span = max(values) - low or 1
    points = " ".join(
        f"{i * 180 / max(1, len(values) - 1):.1f},{32 - (v - low) * 29 / span:.1f}"
        for i, v in enumerate(values)
    )
    svg = f"""<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 180 40" preserveAspectRatio="none" aria-hidden="true">
    <defs><linearGradient id="g{coin}" x1="0" x2="0" y1="0" y2="1">
    <stop offset="0%" stop-color="{color}" stop-opacity=".18"/>
    <stop offset="100%" stop-color="{color}" stop-opacity="0"/></linearGradient></defs>
    <polygon points="0,40 {points} 180,40" fill="url(#g{coin})"/>
    <polyline points="{points}" stroke="{color}" fill="none" stroke-width="1.7" vector-effect="non-scaling-stroke"/></svg>"""
    image = base64.b64encode(svg.encode()).decode()
    return f'<img class="spark" alt="" src="data:image/svg+xml;base64,{image}">'


def price_cards(history, compact=False):
    tiles = []
    for symbol, rows in history.items():
        coin = symbol.split("/")[0]
        if not rows:
            tiles.append(
                f'<div class="tile">{ticker(coin)}<div class="muted">Đang nhận giá</div></div>'
            )
            continue
        last = rows[-1]["cl"]
        change = (last / rows[0]["op"] - 1) * 100 if len(rows) >= 1440 else None
        rising = (change >= 0) if change is not None else last >= rows[0]["op"]
        badge = f"{change:+.2f}%" if change is not None else "—"
        label = f'<span class="pill {"up" if rising else "down"}">{badge}</span>'
        if change is None:
            label = '<span class="pill">—</span>'
        if compact:
            tiles.append(f'<div class="line">{ticker(coin)}<b>{quote(coin, last)}</b>{label}</div>')
        else:
            line = spark(
                [r["cl"] for r in rows[:: max(1, len(rows) // 62)]] + [last],
                GREEN if rising else RED,
                coin,
            )
            tiles.append(f"""<div class="tile">{ticker(coin, NAMES[coin] if coin != "XRP" else "USDT")}
            <div class="big">${quote(coin, last)}</div>{label} <span class="muted">24 giờ</span>{line}</div>""")
    st.html('<div class="' + ("watch" if compact else "cards") + '">' + "".join(tiles) + "</div>")


def plot(fig, height=240):
    fig.update_layout(
        height=height,
        margin=dict(l=6, r=10, t=10, b=8),
        paper_bgcolor="white",
        plot_bgcolor="white",
        font=dict(family="Inter, Arial", size=11, color="#65738a"),
        legend=dict(orientation="h", y=-0.18),
        hovermode="x unified",
        xaxis=dict(showgrid=False, nticks=6, automargin=True),
        yaxis=dict(gridcolor="#edf0f4", nticks=5, automargin=True),
    )
    st.plotly_chart(
        fig, theme=None, config={"displayModeBar": False, "scrollZoom": False}, width="stretch"
    )


def price_chart(rows, coin):
    if not rows:
        st.info("Đang nhận giá.")
        return
    times = [datetime.fromtimestamp(r["ts"], LOCAL).replace(tzinfo=None) for r in rows]
    fig = go.Figure(
        go.Scatter(
            x=times,
            y=[r["cl"] for r in rows],
            name=coin,
            line=dict(color=RED, width=2),
            fill="tozeroy",
            fillcolor="rgba(203,25,53,.06)",
            hovertemplate="%{y:,.4f} USDT<extra></extra>",
        )
    )
    fig.update_yaxes(rangemode="normal", tickformat=",.4f" if coin in ("ADA", "XRP") else ",.2f")
    lo, hi = min(r["cl"] for r in rows), max(r["cl"] for r in rows)
    pad = max((hi - lo) * 0.1, hi * 0.0001)
    fig.update_yaxes(range=[lo - pad, hi + pad])
    fig.update_xaxes(tickformat="%H:%M")
    plot(fig, 235)


def stacked(values, colors):
    total = sum(values)
    if not total:
        return '<div class="track"></div>'
    return (
        '<div class="track">'
        + "".join(
            f'<span style="width:{v / total * 100:.3f}%;background:{col}"></span>'
            for v, col in zip(values, colors)
        )
        + "</div>"
    )
