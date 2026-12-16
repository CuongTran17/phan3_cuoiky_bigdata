# Orbit · Đề 2

Chạy Docker Desktop ở chế độ Linux containers và mở `start.cmd`. Lần đầu cần tải image và cài thư viện Python. Khi job Flink RUNNING và Streamlit sẵn sàng, chương trình mở ba địa chỉ.

- [Streamlit](http://127.0.0.1:8502) — Chọn BTC, ETH, SOL, XRP hoặc ADA, cùng định giá USD. Chuyển 1 phút · 24 giờ và 1 giờ · 7 ngày. Nhấp vào nến chính thức rồi bấm Đối chiếu với Alpaca REST.
- [Redpanda Console](http://127.0.0.1:8180) — Topics → Messages. Trong alpaca-raw và alpaca-processed, đối chiếu symbol, bucket, ts và cl. Bucket 0 là mid của báo giá, 60 và 3600 là nến Alpaca. ts là Unix giây UTC. Xem sma20, sma50 và pct trên bản ghi nến đầu ra.
- [Flink UI](http://127.0.0.1:8181) — Kiểm tra job RUNNING và số bản ghi vào, ra.

## Cách xử lý

Alpaca US REST trả báo giá cho cả 5 cặp mỗi lần hỏi. Producer đặt nhịp mục tiêu 1 giây, phụ thuộc thời gian phản hồi, tải lịch sử và hạn mức. Chỉ gửi báo giá mới. Store ghép giá giữa bid và ask vào nến tạm theo thời điểm báo giá. Nến tạm bắt đầu từ báo giá đầu tiên quan sát được và chỉ dùng để xem. Sau mốc đóng nến, producer hỏi bars theo khoảng chưa nhận và thử lại sau 5 giây nếu cần. Bản chính thức thay thế OHLCV tạm. Khoảng trống nguồn có thể khiến một số cặp có ít nến hơn.

Flink SQL xử lý dòng dữ liệu theo thứ tự nhận. Producer phát nến tăng dần, dùng một partition và nạp thêm 49 nến trước phạm vi hiển thị để tính SMA. Mỗi lần khởi động producer tạo run_id riêng và tải lại cửa sổ lịch sử. SQLite ghi đè theo mã, khung, thời điểm mở. Dữ liệu được giữ trong volume. Chênh lệch thời gian báo giá là tuổi dữ liệu tại nguồn cộng thời gian truyền và xử lý.

Dùng `docker compose logs -f producer sql store` để kiểm tra. Dừng bằng `docker compose down` từ thư mục dự án. Nếu cần cấu hình Alpaca, đặt APCA_API_KEY_ID và APCA_API_SECRET_KEY vào .env cục bộ. Các yêu cầu công khai đã chạy được khi thử trên máy.

## Xem thử cục bộ

Cài thư viện bằng `py -m pip install -r requirements.txt`, chạy `py preview.py` rồi mở [Streamlit cục bộ](http://127.0.0.1:8512). Chế độ này dùng Alpaca thật, Python tính SMA và SQLite lưu preview.db. Khi trình bày Redpanda và Flink dùng start.cmd.

Biểu đồ dùng TradingView Lightweight Charts 5.0.9. [TradingView](https://www.tradingview.com/) · [Alpaca REST](https://docs.alpaca.markets/us/reference/cryptobars-1)
