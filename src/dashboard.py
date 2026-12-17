import json
import os
import time
import urllib.request
from pathlib import Path

import streamlit as st
from streamlit.components.v1 import declare_component

from activity_ui import render
from orbit_ui import ASSETS, clock, encoded, heading, price_cards, price_realtime, prices, query, quote
from producer import PERIODS, SYMBOLS, Binance

st.set_page_config(
    page_title="Orbit · PTIT",
    page_icon=str(ASSETS / "ptit.jpg"),
    layout="wide",
    initial_sidebar_state="expanded",
)
chart = declare_component("orbit", path=str(Path(__file__).resolve().parents[1] / "chart"))
style = (
    (ASSETS / "orbit.css")
    .read_text("utf8")
    .replace("FONTDATA", encoded("inter.woff2"))
    .replace("VIDATA", encoded("inter-vi.woff2"))
)
st.html(f"<style>{style}</style>")
PAGES = {
    "OVERVIEW": ("Tổng quan", "space_dashboard"),
    "MARKETS": ("Giá thị trường", "candlestick_chart"),
    "NEWS": ("Tin tức", "newspaper"),
    "WHALE": ("Giao dịch cá voi", "swap_horiz"),
    "LIQUIDATION": ("Thanh lý Futures", "bar_chart"),
    "DEMO": ("Demo trực tiếp", "bolt"),
}


@st.fragment(run_every=10)
def health():
    current = int(time.time() * 1000)
    status = {}
    if os.getenv("LOCAL_PREVIEW"):
        status["Dữ liệu"] = "Bản xem thử"
    else:
        last = query("SELECT MAX(observed_ms) FROM bars WHERE bucket=60")[0][0]
        status["Binance"] = "Đang nhận" if last and current - last < 15000 else "Chưa cập nhật"
        for name, url in [
            ("Redpanda", "http://console:8080/api/topics"),
            ("Flink", "http://jobmanager:8081/jobs/overview"),
        ]:
            try:
                with urllib.request.urlopen(url, timeout=1.5) as response:
                    result = json.load(response)
                if name == "Flink":
                    running = {j["name"] for j in result["jobs"] if j["state"] == "RUNNING"}
                    count = len(running.intersection({"orbit-activity", "orbit-prices"}))
                    status[name] = f"{count}/2 tác vụ"
                else:
                    topics = {t["topicName"] for t in result["topics"]}
                    status[name] = (
                        "Sẵn sàng"
                        if {"binance-processed", "orbit-details", "orbit-summary"} <= topics
                        else "Thiếu topic"
                    )
            except (OSError, ValueError, KeyError):
                status[name] = "Chưa xác minh"
        try:
            stamp = Path("/health/telegram").stat().st_mtime
            status["Telegram"] = "Đã kết nối" if time.time() - stamp < 50 else "Mất tín hiệu"
        except OSError:
            status["Telegram"] = "Chưa bật"
    lines = []
    for name, value in status.items():
        color = "up" if value in ("Đang nhận", "Sẵn sàng", "2/2 tác vụ", "Đã kết nối") else "pending"
        lines.append(
            f'<div class="status">{name}<span class="{color}"><i class="dot"></i>{value}</span></div>'
        )
    st.html('<div class="system"><div class="eyebrow">HỆ THỐNG</div>' + "".join(lines) + "</div>")


@st.fragment(run_every=2)
def header():
    stamp = clock(time.time() * 1000)
    st.html(
        f'<div class="titlebar"><h1>{PAGES[section][0]}</h1><span class="timestamp">{stamp}　UTC+7</span></div>'
    )


def market_page():
    a, b, c = st.columns([1.2, 1.3, 2.3])
    symbol = a.selectbox("Cặp giao dịch", SYMBOLS)
    interval = b.segmented_control(
        "Khung nến",
        [60, 3600],
        default=60,
        required=True,
        format_func=lambda n: "1 phút" if n == 60 else "1 giờ",
    )
    indicators = c.multiselect(
        "Chỉ báo", ["SMA20", "SMA50", "Khối lượng"], default=["SMA20", "SMA50", "Khối lượng"]
    )

    @st.fragment(run_every=1)
    def markets():
        now = int(time.time())
        coin = symbol.split("/")[0]
        cutoff = now // interval * interval - PERIODS[interval][0] * interval
        data = [
            dict(r)
            for r in query(
                "SELECT * FROM bars WHERE symbol=? AND bucket=? AND ts>=? ORDER BY ts",
                (symbol, interval, cutoff),
            )
        ]
        if not data:
            st.info("Chưa có nến trong khung đang chọn.")
            price_realtime(symbol, interval)
            return
        history = prices()
        rows = history[symbol]
        last = rows[-1]["cl"] if rows else data[-1]["cl"]
        stats = query(
            """SELECT MIN(lo),MAX(hi),SUM(vol),COUNT(*) FROM bars
            WHERE symbol=? AND bucket=60 AND confirmed=1 AND ts>=?""",
            (symbol, now // 60 * 60 - 86400),
        )[0]
        change = f"{(last / rows[0]['op'] - 1) * 100:+.2f}%" if len(rows) >= 1440 else None
        metrics = st.columns(4)
        metrics[0].metric(symbol, quote(coin, last), change)
        if stats[3]:
            metrics[1].metric("Cao nhất 24 giờ", quote(coin, stats[1]))
            metrics[2].metric("Thấp nhất 24 giờ", quote(coin, stats[0]))
            metrics[3].metric("Khối lượng 24 giờ · " + coin, f"{stats[2]:,.2f}")
        main, watch = st.columns([2.75, 1.15])
        with watch.container(border=True, key="panel-0"):
            heading("Theo dõi", "24 giờ")
            price_cards(history, compact=True)
            st.caption("Biến động tính theo nến phút. SMA sử dụng nến đã đóng.")
        with main.container(border=True, key="panel-1"):
            heading(symbol, "Binance Spot · " + ("24 giờ" if interval == 60 else "7 ngày"))
            chosen = chart(
                rows=data,
                market=f"{symbol}-{interval}",
                precision=4 if coin in ("XRP", "ADA") else 2,
                fast="SMA20" in indicators,
                slow="SMA50" in indicators,
                volume="Khối lượng" in indicators,
                key=f"{symbol}-{interval}",
                default=None,
            )
            price_realtime(symbol, interval)
            closed = [r for r in data if r["confirmed"] and r["ts"] + interval <= now]
            if not closed:
                return
            selected = next((r for r in closed if r["ts"] == chosen), closed[-1])
            stamp = selected["ts"]
            st.caption(f"{len(closed):,} nến đã đóng · Chọn nến để đối chiếu · {clock(stamp * 1000)}")
            if st.button("Đối chiếu với Binance REST", icon=":material/fact_check:"):
                try:
                    original = next(Binance().bars(symbol, interval, stamp, stamp + interval))
                    st.session_state.comparison = (symbol, interval, stamp, original)
                except Exception:
                    st.session_state.pop("comparison", None)
                    st.warning("Chưa lấy được nến gốc. Hãy thử lại.")
            check = st.session_state.get("comparison")
            if check and check[:3] == (symbol, interval, stamp):
                values = []
                for name, key in zip(
                    ["Mở", "Cao", "Thấp", "Đóng", "Khối lượng", "Số giao dịch"],
                    ["op", "hi", "lo", "cl", "vol", "trade_count"],
                ):
                    raw = check[3][key]
                    values.append(
                        {
                            "Trường": name,
                            "Binance": str(raw),
                            "Flink": str(selected[key]),
                            "Chênh lệch": f"{selected[key] - raw:.9g}",
                        }
                    )
                st.table(values)

    markets()


def page_callback(name):
    def show():
        header()
        if name == "MARKETS":
            market_page()
        else:
            render(name)

    show.__name__ = "orbit_" + name.lower()
    return show


pages = {
    key: st.Page(
        page_callback(key),
        title=name,
        icon=f":material/{icon}:",
        url_path=key.lower(),
        default=key == "OVERVIEW",
    )
    for key, (name, icon) in PAGES.items()
}
current = st.navigation(list(pages.values()), position="hidden")
section = next(key for key, page in pages.items() if page.url_path == current.url_path)

with st.sidebar:
    st.html(f"""<div class="brand"><img alt="PTIT" src="data:image/jpeg;base64,{encoded("ptit.jpg")}">
    <div><strong>Orbit</strong><small>PTIT · Tài chính</small></div></div>""")
    for key, page in pages.items():
        if key == "NEWS":
            st.html('<div class="eyebrow">TÂM LÝ THỊ TRƯỜNG</div>')
        with st.container(key="nav-active" if key == section else "nav-" + key):
            st.page_link(page, label=PAGES[key][0], icon=f":material/{PAGES[key][1]}:", width="stretch")
    health()

current.run()
