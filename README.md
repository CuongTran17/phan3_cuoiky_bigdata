# Orbit · Dashboard phân tích dữ liệu crypto

Orbit là dự án cuối kỳ theo dõi BTC/USDT, ETH/USDT, SOL/USDT, XRP/USDT và ADA/USDT. Binance Spot REST cung cấp giá. Telethon nhận tin tức và cảnh báo thị trường. Redpanda truyền dữ liệu, Apache Flink tính toán và Streamlit hiển thị kết quả trên giao diện PTIT.

## Công nghệ sử dụng

| Công nghệ | Vai trò trong dự án |
| --- | --- |
| Python, Binance Spot REST, Telethon | Thu thập nến giá và tin nhắn từ các kênh Telegram đã cấu hình. |
| Redpanda, Apache Flink SQL | Truyền dữ liệu, tính SMA20/SMA50 từ nến đã đóng, loại sự kiện lặp và tổng hợp hoạt động theo phút. |
| CryptoBERT | Phân loại tin tức và tin demo thành tích cực, trung lập hoặc tiêu cực. |
| SQLite, Streamlit, TradingView Lightweight Charts | Lưu kết quả truy vấn, hiển thị dashboard và biểu đồ giá. |
| Docker Compose, GitHub | Chạy các dịch vụ cùng nhau và quản lý phiên bản mã nguồn. |

## Kiến trúc

```mermaid
flowchart LR
    Binance["Binance Spot REST"] --> Producer["Python producer"]
    Telegram["Các kênh Telegram"] --> Collector["Telethon"]
    Collector --> Inbox["Redpanda · telegram-raw"]
    Inbox --> Model["CryptoBERT · Tin tức và Demo"]
    Inbox --> Parser["Parser · Cá voi và thanh lý"]
    Model --> Events["Redpanda · orbit-events"]
    Parser --> Events
    Producer --> Raw["Redpanda · binance-raw"]
    Raw --> Prices["Flink · orbit-prices"]
    Events --> Activity["Flink · orbit-activity"]
    Prices --> Bars["Redpanda · binance-processed"]
    Activity --> Details["Redpanda · orbit-details"]
    Activity --> Summary["Redpanda · orbit-summary"]
    Bars --> Store["Python store"]
    Details --> Store
    Summary --> Store
    Store --> DB[("SQLite · candle-data")]
    DB --> UI["Streamlit · Orbit PTIT"]
```

| Thành phần | Tệp chính | Vai trò |
| --- | --- | --- |
| Thu thập giá | [producer.py](src/producer.py) | Nạp nến lịch sử rồi lấy cập nhật từ Binance Spot REST. |
| Thu thập Telegram | [telegram_feed.py](src/telegram_feed.py), [news_filter.py](src/news_filter.py) | Nghe tin mới, nạp lịch sử, lọc theo nguồn, coin và nội dung, loại tin trùng. |
| Chuẩn hóa sự kiện | [activity_worker.py](src/activity_worker.py), [sentiment.py](src/sentiment.py) | Chấm sentiment bằng CryptoBERT hoặc phân tích cảnh báo theo mẫu. |
| Xử lý luồng | [job.sql](flink/job.sql), [activity.sql](flink/activity.sql) | Tính SMA, loại sự kiện lặp và tổng hợp hoạt động theo phút. |
| Lưu và hiển thị | [store.py](src/store.py), [dashboard.py](src/dashboard.py), [orbit_ui.py](src/orbit_ui.py), [activity_ui.py](src/activity_ui.py) | Cập nhật SQLite, lưu mẫu đo độ trễ và dựng sáu trang Streamlit. |
| Điều phối Docker | [compose.yaml](compose.yaml), [flink-submit.sh](flink/flink-submit.sh), [start.cmd](start.cmd) | Chạy dịch vụ, tạo topic, gửi job và khôi phục Flink từ checkpoint. |

[docker/](docker/) chứa Dockerfile của các dịch vụ. [flink/](flink/) chứa SQL, script gửi job và Kafka connector. [src/](src/) chứa mã Python và [scripts/](scripts/) chứa preview cùng bài kiểm thử. Các Dockerfile dùng thư mục gốc làm build context.

## Khởi động

Bật Docker Desktop ở chế độ Linux containers. Mở PowerShell trong thư mục repo rồi chọn cách chạy phù hợp:

- **Chỉ xem giá** · Chạy `.\start.cmd`. Binance Spot REST công khai không yêu cầu API key.
- **Bật Telegram lần đầu** · Tham gia các nguồn cần nghe, tạo API ID và API hash tại [Telegram](https://my.telegram.org/apps), rồi chạy `.\telegram-login.cmd`. Nhập link kênh TEST nếu dùng, sau đó nhập thông tin đăng nhập trong terminal. Dòng `OK TEST` xác nhận Telethon phân giải được kênh. Script đăng nhập xong sẽ gọi `start.cmd`.
- **Những lần sau** · Chạy lại `.\start.cmd`. Khi có `.local/telegram.json`, script bật profile `social` và dùng phiên Telegram đã lưu. Giữ `.local/` trên máy chạy dự án vì thư mục này chứa thông tin đăng nhập và phiên Telegram.

```mermaid
sequenceDiagram
    participant U as Người dùng
    participant S as start.cmd
    participant C as Docker Compose
    participant R as Redpanda
    participant F as Flink
    participant D as Streamlit
    U->>S: Chạy start.cmd
    S->>C: Kiểm tra Compose, build và chạy dịch vụ
    C->>R: Khởi động broker và tạo topic
    C->>F: Chạy JobManager, TaskManager và dịch vụ sql
    C->>D: Chạy store và dashboard
    S->>F: Chờ orbit-prices và orbit-activity ở trạng thái RUNNING
    S->>D: Kiểm tra endpoint health
    S-->>U: Mở Streamlit, Redpanda Console và Flink UI
```

| Giao diện | Địa chỉ | Nội dung kiểm tra |
| --- | --- | --- |
| Orbit · PTIT | [localhost:8503](http://127.0.0.1:8503/) | Tổng quan, Giá thị trường, Tin tức, Giao dịch cá voi, Thanh lý Futures, Demo trực tiếp |
| Redpanda Console | [localhost:8280](http://127.0.0.1:8280/) | Topic, bản ghi và offset |
| Flink UI | [localhost:8281](http://127.0.0.1:8281/) | Trạng thái hai job và lịch sử checkpoint |

## Luồng giá và độ trễ

1. Producer lấy OHLCV và số giao dịch từ endpoint `klines` của Binance. Nến **1 phút** có cửa sổ hiển thị **24 giờ** và nhịp lấy dữ liệu mục tiêu **1 giây**. Nến **1 giờ** có cửa sổ **7 ngày** và nhịp mục tiêu **5 giây**.
2. Producer nạp thêm 49 nến trước cửa sổ hiển thị để khởi tạo SMA. Một nến được xác nhận đã đóng khi producer thấy nến kế tiếp hoặc đọc lại lịch sử qua mốc đóng.
3. `orbit-prices` kiểm tra bản ghi và tính **SMA20/SMA50** trên nến đã đóng. Store cập nhật SQLite theo cặp, khung và giờ mở, đồng thời giữ nến đã đóng khi có bản tạm đến muộn.
4. Trên trang **Giá thị trường**, chọn một nến đã đóng rồi bấm **Đối chiếu với Binance REST**. Bảng so sánh cùng thời điểm mở nến trên sáu trường gồm mở, cao, thấp, đóng, khối lượng và số giao dịch.

Chỉ báo dưới biểu đồ dùng các bản cập nhật của nến đang mở trong **60 giây gần nhất** cho cặp và khung đã chọn. **Chu kỳ cập nhật** là khoảng cách trung bình giữa các mẫu. **Độ trễ xử lý** là trung vị từ lúc producer bắt đầu gọi Binance REST đến dấu thời gian của bản ghi trên `binance-processed`, trước bước hiển thị trên Streamlit. Mỗi nến đang mở có thể nhận nhiều bản cập nhật.

## Luồng Telegram và sentiment

| Luồng | Nguồn | Xử lý |
| --- | --- | --- |
| Tin tức | Cointelegraph, Watcher Guru, Wu Blockchain, CryptoPotato, U.Today, CryptoSlate, CoinDesk | Lọc coin chính, loại tin trùng, gắn thẻ và chấm CryptoBERT. |
| Giao dịch cá voi | `@whale_alert_io` | Trích số lượng, quy đổi USD từ thông báo và phân loại hướng theo nhãn ví, phát hành hoặc đốt. |
| Thanh lý Futures | `@BinanceLiquidations` | Trích coin, Long/Short, giá thanh lý và giá trị USD từ cảnh báo. |
| Demo trực tiếp | Kênh TEST và Binance English | Nghe từ lúc collector chạy, gắn coin và chấm CryptoBERT. |

Collector nạp lại tối đa **7 ngày** cho Tin tức, Cá voi và Thanh lý. Mô hình CryptoBERT được tải vào volume `model-cache` ở lần chạy đầu. Các topic nghiệp vụ Telegram được giữ **8 ngày** và SQLite giữ chi tiết cùng tổng hợp hoạt động **30 ngày**. `orbit-activity` loại trùng theo mã sự kiện và ghi các kết quả vào `orbit-details` và `orbit-summary`.

Trang **Tin tức** hiển thị số bài riêng biệt, tổng lượt chấm CryptoBERT, lượt chấm riêng từng coin và lượt chấm chung nhiều coin theo cùng bộ lọc. Một tin có các đoạn riêng cho nhiều coin có thể sinh nhiều lượt chấm. Biểu đồ xu hướng và phân bố nhãn dùng các lượt chấm riêng. Điểm mỗi lượt bằng xác suất tích cực trừ xác suất tiêu cực.

Để demo luồng realtime, mở **Demo trực tiếp → Kênh TEST** trước khi đăng tin. Theo dõi thời điểm Telegram đăng, Telethon nhận, CryptoBERT chấm, Flink xử lý và Streamlit đọc tin mới. Có thể đối chiếu theo UID qua `telegram-raw`, `orbit-events` và `orbit-details`.

## Checkpoint và khôi phục Flink

Hai job tạo checkpoint mỗi **30 giây**. Volume `flink-recovery` lưu dữ liệu checkpoint và đường dẫn checkpoint hoàn tất mới nhất của từng job.

```mermaid
flowchart TD
    Run["Hai job đang chạy"] --> CP["Checkpoint hoàn tất trên volume flink-recovery"]
    CP --> T["TaskManager restart"]
    T --> Same["Flink khôi phục trạng thái, giữ Job ID"]
    CP --> J["Dựng lại JobManager, TaskManager và sql"]
    J --> Read["flink-submit.sh đọc checkpoint riêng của từng job"]
    Read --> New["Tạo job mới từ checkpoint đã lưu"]
    Same --> Continue["Tiếp tục đọc Redpanda và xuất bản ghi mới"]
    New --> Continue
```

Đợi bản chạy có checkpoint hoàn tất rồi chạy bài kiểm thử trên môi trường demo. Script làm gián đoạn hai job trong lúc restart và chờ chúng phục hồi. Giữ các volume khi chạy bài thử.

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\test-flink-recovery.ps1
```

`PASS TaskManager` xác nhận cả hai job giữ Job ID và phục hồi từ checkpoint. `PASS Recreate` xác nhận cả hai job có Job ID mới và nạp checkpoint đã lưu. Trong cả hai trường hợp, script kiểm tra giá mới trên `binance-processed` và một bản ghi kiểm thử trên `orbit-details`.

## Vận hành và xem trước

```powershell
docker compose --profile social ps -a
docker compose logs --tail 50 producer sql store dashboard
docker compose --profile social logs --tail 60 telegram nlp parser
docker compose --profile social down
```

Lệnh `down` ở trên giữ volume của Redpanda, SQLite và Flink. Có thể xem trước giao diện giá bằng Python với `py -m pip install -r requirements.txt` và `py scripts/preview.py`, sau đó mở [localhost:8513](http://127.0.0.1:8513/). Bản xem trước lấy giá Binance và tính SMA bằng Python. Chỉ báo độ trễ qua Flink và các luồng Telegram cần bản Docker Compose.

Biểu đồ sử dụng TradingView Lightweight Charts 5.0.9. [TradingView Lightweight Charts](https://www.tradingview.com/lightweight-charts/) · [Binance Market Data](https://developers.binance.com/en/docs/products/spot/faqs/market_data_only)
