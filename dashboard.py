from datetime import datetime, timezone, timedelta
from pathlib import Path
import time
import os
import sqlite3
import streamlit as st
from streamlit.components.v1 import declare_component
from producer import Alpaca, PERIODS, SYMBOLS
from store import connect

st.set_page_config(page_title="Orbit · Alpaca Markets", layout="wide")
chart = declare_component("orbit", path=str(Path(__file__).parent / "chart"))
local = timezone(timedelta(hours=7))


def clock(ts):
    return datetime.fromtimestamp(ts, local).strftime("%d/%m %H:%M:%S")


def precision(symbol):
    return 6 if symbol in ("XRP/USD", "ADA/USD") else 2


st.markdown("""<style>
.block-container{padding-top:2.8rem;max-width:1550px}
header[data-testid=stHeader]{background:transparent}
[data-testid=stMetricValue]{font-size:1.65rem}
div[data-testid=stCaptionContainer]{color:#98a9c0}
</style>""", unsafe_allow_html=True)
st.markdown("### ◈　Orbit　 ·　 Crypto Markets")
mode = "Xem thử cục bộ · Python + SQLite" if os.getenv("LOCAL_PREVIEW") else "Redpanda + Flink SQL"
st.caption(f"ALPACA US　 /　 USD　 ·　 Giờ Việt Nam (UTC+7)　 ·　 REST 1 giây　 ·　 {mode}")
left, right = st.columns([3, 2])
symbol = left.radio("Thị trường", SYMBOLS, horizontal=True, label_visibility="collapsed")
interval = right.radio("Khung nến", [60, 3600], horizontal=True, label_visibility="collapsed",
                       format_func=lambda n: "1 phút · 24 giờ" if n == 60 else "1 giờ · 7 ngày")
a, b, c, _ = st.columns([1, 1, 1, 5])
fast = a.checkbox("SMA20", True)
slow = b.checkbox("SMA50", True)
volume = c.checkbox("Volume", True)


@st.fragment(run_every=1)
def markets():
    now = int(time.time())
    db = connect()
    db.row_factory = sqlite3.Row
    cutoff = now // interval * interval - PERIODS[interval][0] * interval
    data = [dict(r) for r in db.execute("""SELECT * FROM bars WHERE symbol=? AND bucket=?
        AND ts>=? ORDER BY ts""", (symbol, interval, cutoff))]
    quotes = {r["symbol"]: r for r in db.execute("SELECT * FROM quotes")}
    stats = {r["symbol"]: r for r in db.execute("""SELECT symbol,min(lo) low,max(hi) high,
        sum(vol) total, count(*) n FROM bars WHERE bucket=60 AND confirmed=1 AND ts>=?
        GROUP BY symbol""", (now // 60 * 60 - 86400,))}
    history = {}
    for sym, px in db.execute("""SELECT symbol,cl FROM bars WHERE bucket=60
            AND confirmed=1 AND ts>=? ORDER BY ts""", (now // 60 * 60 - 86400,)):
        history.setdefault(sym, []).append(px)
    db.close()
    if not data:
        st.info("Đang nhận dữ liệu Alpaca…")
        return
    quote = quotes.get(symbol)
    price = quote["price"] if quote else data[-1]["cl"]
    digits = precision(symbol)
    m = st.columns(4)
    change = None
    if symbol in history and len(history[symbol]) >= 1439:
        change = f"{(price / history[symbol][0] - 1) * 100:+.2f}% · 24h"
    m[0].metric(symbol + (" · Mid" if quote else " · Close"), f"${price:,.{digits}f}", change)
    if symbol in stats:
        s = stats[symbol]
        m[1].metric("Cao 24h", f"{s['high']:,.{digits}f}")
        m[2].metric("Thấp 24h", f"{s['low']:,.{digits}f}")
        m[3].metric("Volume 24h · " + symbol.split("/")[0], f"{s['total']:,.2f}")
    main, watch = st.columns([4, 1])
    with main:
        chosen = chart(rows=data, market=f"{symbol}-{interval}", precision=digits,
                       fast=fast, slow=slow, volume=volume, key=f"{symbol}-{interval}", default=None)
    with watch:
        st.markdown("**Báo giá · Mid**")
        for sym in SYMBOLS:
            q = quotes.get(sym)
            line = history.get(sym, [])
            delta = None
            if q and len(line) >= 1439:
                delta = f"{(q['price'] / line[0] - 1) * 100:+.2f}%"
            st.metric(sym, f"{q['price']:,.{precision(sym)}f}" if q else "—",
                      delta, chart_data=line[::24] if line else None, chart_type="line")
            if q:
                st.caption(f"{clock(q['ts'])} · {max(0, now-int(q['ts']))}s trước")
        st.caption("Mid = (bid + ask) / 2. Nến tạm dùng báo giá. SMA dùng nến chính thức.")
    closed = [r for r in data if r["confirmed"] and r["ts"]+interval <= now]
    if not closed:
        st.info("Đang tải lịch sử…")
        return
    selected = next((r for r in closed if r["ts"] == chosen), closed[-1])
    st.caption(f"{len(closed):,} nến đã đóng · Nhấp một nến để đối chiếu · {clock(selected['ts'])}")
    if st.button("Đối chiếu với Alpaca REST"):
        try:
            original = next(Alpaca().bars([symbol], interval, selected["ts"], selected["ts"]+interval))
            st.session_state.comparison = (symbol, interval, selected["ts"], original)
        except Exception:
            st.session_state.pop("comparison", None)
            st.warning("Chưa lấy được nến gốc từ Alpaca. Hãy thử lại.")
    check = st.session_state.get("comparison")
    if check and check[:3] == (symbol, interval, selected["ts"]):
        raw = check[-1]
        values = []
        for name, key in zip(["Open","High","Low","Close","Volume"], ["op","hi","lo","cl","vol"]):
            values.append({"Trường": name, "Alpaca": str(raw[key]), "Sau xử lý": str(selected[key]),
                           "Chênh lệch": f"{selected[key]-raw[key]:.9g}"})
        st.table(values)


markets()
