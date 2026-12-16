# Orbit · Binance Spot REST

Dashboard dùng Binance Spot REST công khai cho BTC/USDT, ETH/USDT, SOL/USDT, XRP/USDT và ADA/USDT. Mở mặc định 24 giờ nến phút. Chọn khung giờ để xem 7 ngày gần nhất. [Binance Market Data](https://developers.binance.com/en/docs/products/spot/faqs/market_data_only)

## Chạy Docker Compose

Bật Docker Desktop ở chế độ Linux containers rồi mở `start.cmd` trong thư mục này. File kiểm tra Compose, khởi động container và mở giao diện khi sẵn sàng. Cũng có thể chạy `docker compose up -d --build` từ PowerShell.

- [Streamlit](http://127.0.0.1:8503) — Chọn cặp, khung, một nến đã đóng rồi bấm **Đối chiếu với Binance REST**.
- [Redpanda Console](http://127.0.0.1:8280) — Vào Topics → Messages để xem `binance-raw` và `binance-processed`.
- [Flink UI](http://127.0.0.1:8281) — Kiểm tra job ở trạng thái RUNNING.

Kiểm tra bằng `docker compose ps -a` và `docker compose logs --tail 50 producer sql store`. Dừng bản Binance bằng `docker compose down` trong thư mục này.

## Nến và SMA

Producer lấy OHLCV và số giao dịch trực tiếp từ Binance `klines`. Nhịp mục tiêu là 1 giây cho nến phút và 5 giây cho nến giờ. Nến được đánh dấu đã đóng khi thấy nến kế tiếp hoặc khi lấy lại một khoảng lịch sử trước mốc đóng. SMA20/50 chỉ tính trên nến đã đóng. SQLite cập nhật theo mã, khung và giờ mở, đồng thời bảo vệ nến đã đóng trước bản tạm đến muộn.

Producer nạp thêm 49 nến trước cửa sổ hiển thị để khởi tạo SMA. REST công khai có giới hạn theo IP. Dashboard hiện thời điểm lấy dữ liệu.

## Xem thử tại máy

Cài phụ thuộc bằng `py -m pip install -r requirements.txt`, chạy `py preview.py` rồi mở [Streamlit bản xem thử](http://127.0.0.1:8513). Chế độ này kiểm tra dữ liệu Binance thật và giao diện bằng SQLite, còn SMA được tính bằng Python. Docker Compose dùng Flink SQL và database riêng.

Biểu đồ dùng TradingView Lightweight Charts 5.0.9. [TradingView](https://www.tradingview.com/) · [Binance Klines](https://developers.binance.com/en/docs/catalog/core-trading-spot-trading/api/rest-api/market#kline-candlestick-data)
