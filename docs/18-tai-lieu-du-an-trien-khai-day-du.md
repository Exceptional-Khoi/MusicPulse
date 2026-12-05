# MUSIC PULSE / TREND2PLAYLIST — TÀI LIỆU DỰ ÁN VÀ HỆ THỐNG ĐÃ TRIỂN KHAI

Ngày lập: **11/11/2026, giờ Việt Nam**. Repository: <https://github.com/Exceptional-Khoi/Trend2Playlist>.

Tài liệu bàn giao này mô tả source hiện tại, hệ thống GKE đã quan sát, giao diện, quy tắc tính toán, dữ liệu, API, các tác vụ nền, cấu hình và cách vận hành. Các phụ lục liệt kê file, hàm, route, biến môi trường và tài nguyên để người nhận có thể tra đến implementation.

**Mốc source:** nhánh `dev`, commit `f19968b75655039c879c6a2cadd67d1656cbecb0`. Source sạch trước khi viết tài liệu này. Chính tài liệu này được tạo sau commit đó; không hiểu SHA trên là commit đã chứa tài liệu mới.

**Lưu ý cấu trúc:** đây là snapshot trước đợt sắp xếp lại repository. Trong layout hiện tại, `crawlers/`, `pipeline/`, `local/`, `input/`, `output/`, `schemas/` và `run_all.py` được gom vào `offline/`; survey/parser được gom vào `research/source-surveys/`; PDF tham khảo nằm trong `docs/references/`. Layout hiện tại được mô tả trong [README](../README.md).

**Mốc cloud:** snapshot đọc lúc `2026-11-10T17:14:15Z`, tương đương **00:14:15 ngày 11/11/2026 Việt Nam**. Những con số dung lượng, số bản ghi, replica, batch ID và mức sử dụng bên dưới là số đo tại mốc này, không phải giá trị cố định.

**Cách đọc trạng thái:**

| Nhãn | Ý nghĩa |
|---|---|
| UI hiện hành | Người dùng truy cập trực tiếp trên dashboard tại `/` |
| Backend hiện hành | Code và luồng xử lý còn chạy, có API/view, nhưng không nhất thiết có màn hình |
| Offline / khảo sát | Công cụ chạy chủ động trên máy hoặc job riêng; không được CronJob chính tự gọi |
| Legacy | Logic cũ còn trong source hoặc dữ liệu lịch sử; không phải hợp đồng UI mới |
| Đã quan sát cloud | Có kiểm tra trực tiếp tài nguyên hoặc dịch vụ, tại mốc ghi rõ |
| Hướng dẫn / chưa diễn tập lại | Quy trình dựa trên source; không có nghĩa đã dựng lại một project mới khi soạn tài liệu |

Không có khóa API, token, kubeconfig hoặc nội dung Secret trong tài liệu. Các ví dụ có chữ `QA`, `example` hoặc `DIEN_...` là minh họa, không phải số liệu crawl thực tế.

## Mục lục

1. [Dự án làm gì và không nên hiểu nhầm gì](#1-dự-án-làm-gì-và-không-nên-hiểu-nhầm-gì)
2. [Kiến trúc tổng thể và các luồng thật](#2-kiến-trúc-tổng-thể-và-các-luồng-thật)
3. [Thuật ngữ dễ hiểu](#3-thuật-ngữ-dễ-hiểu)
4. [Các màn hình](#4-các-màn-hình)
5. [Thứ hạng / vòng đời bài hát](#5-thứ-hạng--vòng-đời-bài-hát)
6. [Bài hát trong playlist](#6-bài-hát-trong-playlist)
7. [Bản đồ âm nhạc](#7-bản-đồ-âm-nhạc)
8. [Khán giả nói gì](#8-khán-giả-nói-gì)
9. [Crawler và nguồn dữ liệu](#9-crawler-và-nguồn-dữ-liệu)
10. [Hợp đồng dữ liệu](#10-hợp-đồng-dữ-liệu)
11. [Chuẩn hóa, nhận diện bài và địa phương](#11-chuẩn-hóa-nhận-diện-bài-và-địa-phương)
12. [Kafka](#12-kafka)
13. [Spark Streaming](#13-spark-streaming)
14. [HDFS và checkpoint](#14-hdfs-và-checkpoint)
15. [Batch views](#15-batch-views)
16. [Similarity, recommendation và simulator](#16-similarity-recommendation-và-simulator)
17. [Elasticsearch](#17-elasticsearch)
18. [FastAPI và bộ nhớ](#18-fastapi-và-bộ-nhớ)
19. [Frontend](#19-frontend)
20. [Kubernetes và GCP thực tế](#20-kubernetes-và-gcp-thực-tế)
21. [Lịch crawl / batch](#21-lịch-crawl--batch)
22. [Đóng gói, cấu hình và Secret](#22-đóng-gói-cấu-hình-và-secret)
23. [Mở web và kiểm tra hằng ngày](#23-mở-web-và-kiểm-tra-hằng-ngày)
24. [Update và rollback](#24-update-và-rollback)
25. [Dựng mới, tạm dừng và khởi động lại](#25-dựng-mới-tạm-dừng-và-khởi-động-lại)
26. [Troubleshooting](#26-troubleshooting)
27. [Kiểm thử và bằng chứng](#27-kiểm-thử-và-bằng-chứng)
28. [An toàn, chi phí và giới hạn](#28-an-toàn-chi-phí-và-giới-hạn)
29. [Offline, khảo sát và tài liệu tham chiếu](#29-offline-khảo-sát-và-tài-liệu-tham-chiếu)
30. [Checklist bàn giao](#30-checklist-bàn-giao)
31. [Phụ lục API](#phụ-lục-a--toàn-bộ-route-khai-báo-trong-fastapi)
32. [Phụ lục schema, cấu hình, tài nguyên và source](#phụ-lục-b--schema-spark-thực-thi)
33. [Hướng dẫn dựng GCP từ đầu, đầy đủ](#phụ-lục-j--quy-trình-dựng-trên-tài-khoản-gcp-khác)
34. [Hướng dẫn nghỉ / bật lại, đầy đủ](#phụ-lục-k--quy-trình-tạm-dừng-và-bật-lại)

## 1. Dự án làm gì và không nên hiểu nhầm gì

Music Pulse là hệ thống Big Data thu thập metadata âm nhạc, bảng xếp hạng, playlist và bình luận từ các nguồn khác nhau; xử lý lịch sử và dữ liệu mới; cung cấp API và dashboard phân tích. Tên repository vẫn là Trend2Playlist, còn tên sản phẩm trên UI là Music Pulse.

Các công nghệ chính thực sự được dùng:

| Thành phần | Công nghệ | Vai trò |
|---|---|---|
| Thu thập | Python, Requests, youtube-comment-downloader | Lấy metadata, BXH, playlist, bình luận, Trends |
| Hàng đợi | Apache Kafka 3.9.2, KRaft | Lưu và phân phối bản ghi từ producer đến nhiều query |
| Streaming | Apache Spark 3.5.9, Structured Streaming | Ingest raw, typed views, aggregation, recommendation |
| Lưu lịch sử | Hadoop HDFS 3.4.1 | Parquet raw, batch views và checkpoint |
| Serving store | Elasticsearch 8.19.22 | Raw insight, bình luận và các view tra cứu |
| Web backend | Python 3.12, FastAPI, Uvicorn, HTTPX | API, phân tích lịch sử và phục vụ static assets |
| Báo cáo bình luận | OpenAI API, structured output, SQLite | Phân nhóm ý kiến theo bài; lưu cache/quota từng pod |
| Frontend | HTML, CSS, JavaScript, SVG, JSON hình học | Giao diện một trang, bảng, bản đồ và chi tiết |
| Điều phối | Kubernetes trên GKE Standard | Chạy dịch vụ, lịch thu thập, phục hồi pod, volume |
| Kiểm thử | pytest, Hypothesis, pytest-cov, Playwright | Unit, property, HTTP, DOM và cloud opt-in |

**Bốn tính năng trên giao diện hiện nay:** Thứ hạng bài hát; Bài hát trong playlist; Bản đồ âm nhạc; Khán giả nói gì. Trang chủ tổng hợp một phần dữ liệu của các tính năng đó.

**Những điều cần phân biệt:**

- Website hiện không phát nhạc trực tiếp, không có nút gửi play/skip/like và không có trang gợi ý cá nhân. Mở link bài hát sang nền tảng khác không chứng minh người dùng đã nghe bao lâu.
- Backend vẫn có simulator, thống kê nghe theo tỉnh, similarity và recommendation. Đây là các luồng thực thi còn tồn tại, không phải bốn tab UI mới.
- Bản đồ dùng vị trí trên BXH. Không cộng stream Spotify, view YouTube, điểm Zing và iTunes thành một đại lượng “tổng lượt nghe”.
- Playlist hiện tại là quan sát bài xuất hiện trong những playlist nào. Không yêu cầu đủ cặp hạng trước/sau 1/3/7 ngày như tính năng cũ.
- AI đọc mẫu bình luận được chọn, không đọc toàn bộ Internet và không được dùng để kết luận toàn bộ khán giả đồng ý với một nhận định.

## 2. Kiến trúc tổng thể và các luồng thật

```mermaid
flowchart TD
  SRC[Nguồn âm nhạc công khai] --> C[Crawler Python / CronJob]
  C --> K[Kafka: 6 topics]
  SIM[Simulator người nghe] --> K
  K --> RAW[Query ingest_raw]
  RAW --> H[HDFS: raw Parquet và Kafka coordinates]
  K --> IR[Query insight_raw: charts / playlists / countries]
  IR --> ER[ES music-insight-raw]
  K --> CM[Query comment_samples]
  CM --> EC[ES music-comments]
  K --> RT[rt_plays / rt_mentions / rt_charts]
  RT --> EV[ES typed realtime views]
  H --> B[Spark batch views / similarity]
  B --> HV[HDFS versioned batch views]
  B --> EB[ES catalog / batch / analytics / item_sim]
  HV --> RE[Streaming recommendation]
  K --> RE
  RE --> REI[ES music-recommendations]
  ER --> A[FastAPI]
  EC --> A
  EV --> A
  EB --> A
  REI --> A
  A --> UI[Music Pulse dashboard]
  A -->|Mẫu comment + ngữ cảnh bài| AI[OpenAI API tùy chọn]
  AI --> A
```

### 2.1. Đường đi của từng nhóm dữ liệu

| Dữ liệu | Kafka | HDFS | Elasticsearch | Màn hình / bên sử dụng |
|---|---|---|---|---|
| BXH Việt Nam | `music.charts` | Raw ingest | `music-insight-raw`, `music-rt-charts`; sau batch thêm catalog/analytics | Vòng đời, bản đồ, backend |
| Playlist | `music.playlists` | Raw ingest | `music-insight-raw`; batch catalog/similarity | Bài hát trong playlist |
| BXH quốc gia bổ sung | `music.country-charts` | Raw ingest | `music-insight-raw` | Bản đồ; không tự nhập vào công thức tỉnh legacy |
| Bình luận | `music.comments` | Raw ingest | `music-comments`, `music-rt-mentions`; batch mentions | Khán giả nói gì và tín hiệu tỉnh |
| Events nghe mô phỏng | `music.events` | Raw ingest | `music-rt-plays`, recommendation và batch | Backend; không đưa vào raw insight hiện tại |
| Google Trends | `music.trends` | Raw ingest | Batch views theo tỉnh | Backend tỉnh; không phải điểm bản đồ quốc gia hiện tại |

Luồng raw insight ghi ES trực tiếp từ Kafka **đồng thời với** một query riêng ghi HDFS. Không có thứ tự bắt buộc “HDFS đã ghi xong rồi ES mới hiện”. Hai query có checkpoint và tiến độ độc lập. `comment_samples` cũng ghi ES trực tiếp; batch đọc lại raw HDFS ở luồng khác.

### 2.2. Kiến trúc Lambda trong dự án

- Master dataset: raw append trong HDFS.
- Speed layer: các query Spark chạy liên tục.
- Batch layer: tính lại view từ lịch sử theo lịch.
- Serving layer: ES và FastAPI.

UI mới đọc raw insight và tính phân tích trong API, không đọc mọi kết quả từ materialized batch views. Vì vậy batch thành công chưa đủ chứng minh ba tab lịch sử chạy nhanh; API vẫn có thể đọc nhiều raw records.

## 3. Thuật ngữ dễ hiểu

| Thuật ngữ | Giải thích trong dự án |
|---|---|
| Cluster Kubernetes | Nhóm máy chạy và quản lý các dịch vụ; không phải một file dữ liệu |
| Node | Một máy VM trong cluster; hiện có ba máy |
| vCPU | Đơn vị CPU ảo của VM; ba máy 4 vCPU có tổng danh nghĩa 12 vCPU |
| Pod | Đơn vị Kubernetes chạy container; pod có thể bị thay mới, IP và tên có thể đổi |
| Container / image | Process môi trường đóng gói / mẫu để tạo môi trường đó |
| Deployment | Duy trì số pod ứng dụng, hỗ trợ cập nhật và tạo lại pod |
| StatefulSet | Duy trì định danh ổn định theo ordinal và gắn volume cho dịch vụ có state |
| Service | Địa chỉ ổn định để tìm pod; không tự có nghĩa là đã mở ra Internet |
| ConfigMap | Chứa cấu hình và, trong dự án này, cả source code không bí mật |
| Secret | Tài nguyên chứa giá trị nhạy cảm, được tham chiếu vào container; không phải cơ chế che khóa nếu người khác có quyền đọc Secret |
| PVC | PersistentVolumeClaim, yêu cầu cấp vùng lưu trữ bền vững |
| PV / persistent disk | Vùng lưu trữ thực được cấp cho PVC |
| `emptyDir` | Volume tạm theo vòng đời pod; thay pod có thể mất dữ liệu |
| Job / CronJob | Một lượt chạy / mẫu công việc chạy theo lịch |
| HPA | Tăng giảm số pod theo metrics; không đồng nghĩa tăng giảm số máy node |
| Spark master | Điều phối tài nguyên Spark Standalone; không phải Kubernetes control plane |
| Spark worker | Nơi chạy executor của Spark; không đồng nghĩa mỗi worker là một node VM riêng |
| Spark driver | Điều khiển một ứng dụng/query Spark, chứa kế hoạch và một phần state điều phối |
| Executor | Process thực thi các task Spark trên worker |
| Partition | Đơn vị chia dữ liệu/xử lý; partition Kafka và partition Spark là hai khái niệm riêng |
| Micro-batch | Một đợt xử lý nhỏ của Structured Streaming |
| Offset | Vị trí record trong một partition Kafka; cặp topic/partition/offset mới định danh vị trí đầy đủ |
| Checkpoint Spark | Offset, commit log và state để query tiếp tục sau gián đoạn |
| Checkpoint HDFS | Hợp nhất fsimage với edit logs của NameNode; khác checkpoint Spark |
| Snapshot / capture | Một lần thu được trạng thái BXH/playlist; ID có thể được làm tròn theo bucket |
| Kỳ nguồn | Kỳ BXH do nguồn công bố, như ngày 10/11 hoặc một tuần; không nhất thiết một ngày |
| Thời điểm crawl | Lúc hệ thống lấy dữ liệu, không nhất thiết là ngày BXH được công bố |
| Quan sát | Một lần bài được thấy trong capture được giữ lại |
| Event time | Thời điểm sự kiện xảy ra theo payload |
| Processing time | Thời điểm Spark/API xử lý dữ liệu |
| Watermark | Ngưỡng xử lý state dựa trên event time đã quan sát; không phải lời hứa đợi đúng N phút theo đồng hồ |
| Backfill / replay | Thu/nhập lịch sử quá khứ / phát lại dữ liệu có sẵn |
| Idempotent write | Ghi lại cùng identity không tạo thêm document tương ứng; không tự bảo đảm mọi aggregate exactly-once |
| Source / provider | Nền tảng dữ liệu / đơn vị cung cấp feed; Spotify qua Kworb có source `spotify`, provider `spotify_kworb` |
| Raw record | Bản ghi đầu vào; nhiều bản ghi có thể cùng nói về một bài |
| Insight result | Đơn vị kết quả sau nhóm/lọc; không luôn là số bài duy nhất toàn hệ thống |

Ví dụ: một bài được crawl lúc 08:00, 08:30 và 09:00 nhưng cả ba đều thuộc BXH ngày 10/11 thì có thể chỉ còn **một kỳ nguồn**. Nếu nguồn không công bố kỳ, UI hiện “kỳ chưa rõ”; 112 quan sát vẫn không biến thành 112 ngày.

## 4. Các màn hình

### 4.1. Bố cục dùng chung

Sidebar có Trang chủ và bốn tính năng. Phần đầu có ngày cuối, cửa sổ dữ liệu và nút Khám phá. Ngày gửi API ở dạng `YYYY-MM-DD`, ngày lịch sử của ba insight được diễn giải theo UTC. Đừng đọc nhầm ngày tháng trong input tùy locale trình duyệt; giá trị API mới là chuẩn.

Cửa sổ có các lựa chọn 1, 7, 30, 90, 365 ngày; UI mặc định 7 ngày, trong khi endpoint insight mặc định 30 ngày nếu gọi không truyền `days`. Ngày cố định chọn toàn ngày UTC đến trước 00:00 ngày tiếp theo; bỏ `as_of` ở phần lịch sử dùng thời điểm hiện tại. Phần bình luận có quy tắc theo ngày công bố riêng ở mục 8.

Bảng có tìm kiếm và phân trang 50 dòng. Tìm kiếm/phân trang phía trình duyệt trên tập kết quả đã tải, không phải server-side pagination toàn bộ ES. Số `N dòng` sau tìm kiếm có thể khác tổng `Kết quả` trước lọc bảng.

### 4.2. Trang chủ

- Bốn thẻ dẫn tới bốn màn hình.
- Bảng top 5 lấy từ kết quả lifecycle: sắp theo hạng tốt nhất rồi tên bài; loại trùng cách hiển thị theo tên/nghệ sĩ. Đây không phải top 5 theo tổng stream toàn cầu.
- Sparkline dùng lịch sử hạng, lấy một phần lịch sử gần nhất; số hạng nhỏ hơn là tốt hơn.
- Bản đồ tóm tắt dùng country results. Các country chip là mục lấy từ tập đã sắp theo quốc gia; không tự hiểu là ba nước có nhiều người nghe nhất.
- Thiếu ảnh thì có fallback; thiếu lịch sử thì không tự sinh đường biểu diễn giả.

### 4.3. Thứ hạng bài hát

Các cột hiện tại là Bài hát, Bảng xếp hạng, Hạng tốt nhất, Xu hướng, Lịch sử, Nghe nhạc. Một bài có thể xuất hiện nhiều dòng nếu thuộc các chart/country/provider khác nhau. Chi tiết lịch sử hiện số quan sát, kỳ hoặc nhãn `Crawl YYYY-MM-DD` nếu thiếu kỳ, cùng lý do phân loại. Field số kỳ xác định vẫn có trong API, nhưng không còn là một cột riêng như ảnh giao diện cũ. Nút Nghe nhạc mở link nền tảng, không phát nhạc trong ứng dụng.

### 4.4. Bài hát trong playlist

Hiện mỗi nhóm bài với số playlist khác nhau. Mở chi tiết để thấy tên playlist, link, nguồn, loại playlist, vị trí, kích thước và lần quan sát gần nhất. Playlist thiếu link thật được để không có link; không tự dựng URL Zing bằng cách đoán slug.

### 4.5. Bản đồ âm nhạc

Không có bộ chọn quốc gia trên UI. Tất cả nước có dữ liệu hợp lệ trong kỳ được hiển thị; click một nước mở thẻ chi tiết. Nước không dữ liệu vẫn tồn tại trên nền bản đồ nhưng không được gán số liệu giả.

Chi tiết có bài nổi bật, nguồn đóng góp, số ngày có dữ liệu và các bài đứng đầu của từng nguồn được quan sát. Ngày mới nhất của mỗi nguồn có thể khác nhau; không đọc như mọi chart đều cùng ngày.

### 4.6. Khán giả nói gì

Chọn bài, khoảng ngày và sort; bấm phân tích bình luận. UI hiện không có ô chọn lượng mẫu và gửi request không có `limit`, nên backend dùng mặc định 50. API trực tiếp cho phép chọn 1–500. Kết quả có keyword, số bình luận chứa keyword, chủ đề, tỷ lệ trong mẫu và trích dẫn bằng chứng. Các phần giải thích lặp được giảm trên UI; trường `note`/`summary` vẫn có thể tồn tại trong JSON API.

### 4.7. “Bản ghi trong cửa sổ” khác “Kết quả”

Đây là cách hiểu các field API và những nhãn trong ảnh giao diện trước đây. UI mới hiện không còn giữ nguyên cặp thẻ KPI này ở mọi tab: playlist hiện Bài hát/Playlist, lifecycle hiện số kết quả trong coverage, bản đồ hiện số quốc gia/nguồn.

- `input_records`: số raw records sau bước lọc cửa sổ trong `insights.analyze()`; không phải số bài duy nhất.
- `items.length`: số đơn vị kết quả. Lifecycle là bài trong từng nhóm chart; playlist là nhóm bài; countries là số nước có kết quả.
- 54.028 records và 1.753 results có thể cùng đúng: nhiều kỳ/capture/nguồn đã được nhóm lại.
- Ở backend archive, đầu vào có thể chứa nhiều record types trước khi feature xử lý. ES đã lọc theo feature/time trước khi tải.
- Riêng countries có thể dùng `source_period` cũ được crawl muộn, trong khi `input_records` vẫn tính theo crawl window. Vì vậy con số này không luôn bằng số records thực sự tham gia chấm điểm quốc gia.
- Kết quả rỗng là chưa đủ dữ liệu phù hợp, không phải một phép đo bằng 0.

## 5. Thứ hạng / vòng đời bài hát

Implementation: `serving/insights.py`: `timestamp`, `identity`, `chart_group`, `chart_snapshots`, `complete`, `analyze_track_lifecycle`. Route: `GET /api/insights/lifecycle`.

### 5.1. Nhóm và định danh

`identity` ưu tiên `platform_id`, rồi `track_key`, rồi `track_id`, chuyển thành chuỗi. Không gộp ID bằng nhau giữa hai nguồn một cách trần trụi: nhóm chart bao gồm provider/source, chart ID, country/scope, period type và source.

`timestamp` ưu tiên `ts_ms`, rồi `crawled_ms`; nếu thiếu mới dùng `crawled_at` hoặc `event_time` ISO. Timestamp số là mili giây, không phải giây. ISO không có timezone được xem là UTC; ISO có timezone được chuyển về UTC. Boolean, NaN, Infinity và giá trị ngoài phạm vi bị từ chối.

### 5.2. Capture và kỳ nguồn

Crawler có thể làm tròn `snapshot_id` theo bucket 30 phút hoặc 6 giờ. Vì vậy chỉ dùng snapshot ID sẽ gộp nhầm nhiều lần crawl. Analyzer tách capture bằng cả kỳ nguồn, snapshot ID và timestamp thật.

- Record giống hoàn toàn được khử trùng bằng fingerprint SHA-256 của JSON canonical.
- Cùng identity nhưng rank/size xung đột trong capture làm capture bị đánh dấu không đầy đủ.
- Khi có nhiều capture cùng kỳ xác định, chọn **capture nguyên vẹn mới nhất**, không hợp nhất hai bảng thiếu thành một bảng “đủ”.
- Thiếu `source_period`: giữ các capture độc lập để hiện lịch sử, không giả một kỳ ngày từ thời điểm crawl cho mục đích phân loại lifecycle.

Capture được xem là đủ khi có chart size nguyên dương, mọi dòng cùng size, identity không trùng, đủ đúng số dòng và tập rank đúng `1..size`, không có cờ lỗi snapshot. Rank 0, âm, sai kiểu hoặc vượt size không được nhận làm hạng hợp lệ.

### 5.3. Phân loại

Xét ba kỳ nguồn xác định cuối theo thứ tự kỳ, trong **cửa sổ đang chọn**, với rank `r1,r2,r3`:

| Điều kiện | Status | Diễn giải |
|---|---|---|
| Ít hơn 3 kỳ | `insufficient_data` | Chưa đủ lịch sử xác định |
| `r1 > r2 > r3` | `rising` | Tăng hạng liên tiếp, ví dụ 30 → 20 → 10 |
| `r1 < r2 < r3` | `falling` | Giảm hạng liên tiếp, ví dụ 10 → 20 → 30 |
| Không vào hai trường hợp trên và `max-min <= 3` | `stable` | Dao động trong ngưỡng |
| Còn lại | `fluctuating` | Dao động chưa có hướng liên tiếp |
| Kỳ muộn hơn mới nhất đủ chart và không còn bài | `left_chart` | Rời **BXH đang xét**, không kết luận biến mất toàn bộ nền tảng |

Thứ tự điều kiện có ý nghĩa: 5 → 4 → 3 là `rising`, dù biên độ chỉ 2. “Ba kỳ” hiện không bắt buộc ba ngày liền nhau; nếu thiếu một ngày giữa hai kỳ thì code chưa tự chèn kỳ đó. “Rời BXH” chỉ xác nhận khi bảng muộn hơn được chọn đủ hạng. Snapshot tiếp theo thiếu dữ liệu không đủ căn cứ kết luận rời.

### 5.4. Output

Mỗi item có `track_id`, `title`, `artists`, `source`, `data_provider`, `url`, `thumbnail`, `chart_id`, `country`, `best_rank`, `periods`, `observations`, `status`, `reason`, `first_observed`, `tracking_days`, `history`.

History chứa `period`, `rank`, `crawled_at`. `best_rank` là rank nhỏ nhất trong quan sát; `tracking_days` là phần ngày nguyên của khoảng giữa lần đầu/cuối. `first_observed` không phải ngày phát hành. Rút cửa sổ 30 ngày xuống 7 ngày có thể làm trạng thái thành chưa đủ lịch sử dù kho dữ liệu có lịch sử dài hơn.

## 6. Bài hát trong playlist

Implementation UI hiện hành: `playlist_ranking`, `song_key`, `song_info`, `playlist_link`. Route: `GET /api/insights/playlists`.

### 6.1. Tiêu chí hiện tại

Nhận `playlist_item` có playlist ID và định danh bài. Không còn bắt buộc editorial, chart daily hoặc đủ rank trước/sau. Bao gồm `editorial`, `genre_collection`, `unknown`, `chart_mirror` nếu record có mặt.

`song_key` của màn hình playlist và bản đồ là **NFC + strip + casefold của title và nghệ sĩ đầu tiên**. Nếu không có title/nghệ sĩ phù hợp, fallback source + identity. Không phải thuật toán so sánh toàn bộ danh sách nghệ sĩ, không có kiểm chứng ISRC và không dùng fuzzy matching ở bước này.

Membership có identity `(song_key, source, playlist_id)`. Crawl lại một playlist nhiều lần không tăng số playlist. Cùng playlist ID ở hai source được xem là hai playlist. Metadata lần thấy mới nhất được giữ; trong cửa sổ, một bài từng có trong playlist vẫn được tính dù không còn ở capture cuối của playlist. Đây là “đã quan sát trong kỳ”, không phải trạng thái membership realtime duy nhất tại thời điểm hiện tại.

### 6.2. Chi tiết trả về

| Field | Ý nghĩa |
|---|---|
| `playlist_count` | Số cặp source/playlist khác nhau của bài |
| `playlists[].id`, `name`, `source` | Danh tính playlist và nền tảng |
| `url` | Link http/https đã crawl; Spotify có fallback canonical từ ID |
| `type` | Nhãn loại hoặc `unknown` |
| `position` | Vị trí nguyên dương; không hợp lệ thì `null` |
| `size` | Size được khai báo trong capture, nếu không có dùng số identity được quan sát |
| `last_seen` | Timestamp lần membership được giữ lại |
| `unique_playlists` | Số playlist khác nhau trong toàn tập kết quả |

Xếp bài theo `playlist_count` giảm dần, rồi khóa bài. Link có thể được bổ sung từ capture khác của cùng playlist nếu bản ghi mới thiếu URL. Size/position trong membership là metadata quan sát, không được hiểu là đã kiểm chứng toàn bộ lịch sử playlist hay bảo đảm vị trí không vượt size như bộ lọc legacy.

### 6.3. Logic exposure cũ còn trong source

`analyze_playlist_exposure(records, genre)` vẫn có test, nhưng **route playlists mới không gọi nó**. Logic cũ chỉ nhận editorial, bỏ chart mirror/unknown, kiểm vị trí hợp lệ, nhóm theo ngày và genre, so cùng chart daily sau 1/3/7 ngày. Có:

```text
placement_score = tổng qua playlist hợp lệ của 1 / log2(position + 1)
rank_improvement = rank_before - rank_after
```

Ví dụ vị trí 1 cho điểm 1, vị trí 3 cho điểm 0,5. Chỉ tính rank delta nếu có dữ liệu cả hai đầu; thiếu dữ liệu không phải không tăng hạng. Công thức này là phân tích tương quan, không chứng minh playlist gây tăng hạng, và không phải điểm đang dùng để xếp bảng membership hiện tại.

## 7. Bản đồ âm nhạc

Implementation hiện hành: `country_winners`. Route: `GET /api/insights/countries`. UI luôn tải mọi nước, không gửi một lựa chọn quốc gia đơn lẻ để lọc bản đồ.

### 7.1. Dữ liệu đủ điều kiện

- Country code dạng hai ký tự Latin viết hoa; chart phải đủ hạng theo `complete`.
- Bỏ `youtube_geo_search` vì vị trí video không phải quốc gia nghe; bỏ `zing_new_release` vì không phải chart mức phổ biến tương đương.
- Kỳ được lấy từ `source_period`; thiếu thì dùng ngày UTC của crawl cho **bản đồ**. Khác với lifecycle không dùng crawl để giả kỳ nguồn.
- Cửa sổ quốc gia gồm ngày `end-days+1` đến `end`, bao gồm hai đầu.
- Record crawl sau ngày kết thúc không được dùng để nhìn trước tương lai. Record crawl muộn nhưng còn kỳ nguồn trong cửa sổ có thể tham gia nếu vượt qua truy vấn nguồn.

### 7.2. Công thức chính xác

Với bài `s`, country `c`, ngày `d`, source `p`, chart size `N`, rank `r`:

```text
rank_score = (N - r + 1) / N
vote(c,d,p,s) = điểm lớn nhất của bài trong các chart cùng source/ngày
day_score(c,d,s) = tổng vote của bài / số source có chart tại nước/ngày đó
period_score(c,s) = tổng day_score / số ngày nước đó có chart trong cửa sổ
winner(c) = bài có period_score lớn nhất
```

Bài vắng ở một source **đã có chart** trong ngày đóng góp 0 vào phần trung bình ngày. Source không có dữ liệu ngày đó không bị thêm vào mẫu số. Ngày hoàn toàn không có chart của nước đó không bị gán một ngày điểm 0. Các ngày có dữ liệu được cân bằng nhau; trong mỗi ngày các source có dữ liệu được cân bằng nhau. Đồng điểm chọn theo thứ tự khóa bài để kết quả xác định.

Ví dụ minh họa: ngày D có hai nguồn, bài A đứng 1/20 ở nguồn 1 và 10/20 ở nguồn 2. Điểm ngày là `(1 + 11/20)/2 = 0,775`. Nếu hôm sau chỉ có một nguồn và A đứng 2/20 thì điểm ngày sau `0,95`; điểm kỳ hai ngày là `0,8625`. Đây là điểm ordinal, không phải 86,25% người nghe.

### 7.3. Output và giới hạn diễn giải

Mỗi nước có `country`, thông tin bài, `score`, `sources`, `source_count`, `observed_days`, `chart_date`, `charts`. `charts` liệt kê bài rank 1 của từng source tại ngày mới nhất source đó được giữ, kèm `chart_id`, `chart_url`, `date`.

`chart_date` là ngày mới nhất của nước trong tập; không bảo đảm bài thắng đạt điểm ở ngày đó. Các chi tiết từng nguồn có thể khác ngày. Số `source_count` đếm nền tảng, không đếm URL provider. Không có chuẩn hóa population, market share, user count hay thời lượng nghe.

Các source hiện có đường crawl chính: Spotify qua Kworb, Apple Music RSS, iTunes RSS, YouTube daily qua Kworb; dữ liệu charts VN có thể thêm Zing/YouTube chart. Feed nào lỗi/rỗng hoặc thiếu hạng thì nước đó có thể chỉ còn vài nguồn, hoặc không có kết quả. Mốc kiểm chứng trước đó từng có **76 nước / 5 nguồn**, không phải cam kết mọi lần crawl đều đủ như vậy.

### 7.4. Logic so sánh cũ

`compare_country_tastes` là logic cũ còn test: chỉ Spotify/Kworb daily, cùng ngày và chart family, đủ top N của mọi nước; Jaccard từng cặp:

```text
Jaccard(A,B) = số bài chung / số bài trong hợp của hai tập top N
rank_score = (chart_size - rank + 1) / chart_size
chart_stream_share = metric_value của bài / tổng metric_value của chart đã crawl
```

Thiếu metric hoặc mẫu số 0 → share `null`; không có bài → ô `null`. Metric âm/sai kiểu/non-finite bị từ chối trong hàm này. Không đưa quy tắc validation của hàm legacy sang khẳng định `country_winners` kiểm mọi metric tương tự: bản đồ dùng rank và chỉ có một số kiểm tra metric riêng. Jaccard không phải response của bản đồ hiện tại.

## 8. Khán giả nói gì

Implementation: `serving/comment_topics.py`, route `GET /api/comments/tracks`, `POST /api/comments/report`.

### 8.1. Chọn mẫu

| Tham số | Mặc định | Giới hạn / ý nghĩa |
|---|---|---|
| `track` | Bắt buộc cho report | Chuỗi 1–1.024 ký tự |
| `days` | 7 | 1–365 ngày |
| `as_of` | Ngày UTC hiện tại | Kiểu date hợp lệ |
| `sort` | `all` | `recent`, `popular`, `all`; nhãn cách nguồn thu thập |
| `limit` | 50 | 1–500 bình luận cho report |

Lọc theo **`published_ms` của bình luận**, không phải ngày crawl. Khoảng `[start,end)` bao trọn các ngày UTC. Cùng comment ID trong mẫu bị collapse/dedup. ES lấy mẫu theo `published_ms` giảm dần rồi ID tăng dần, kể cả khi chọn `popular`: `popular` lọc tập đã crawl theo chế độ nổi bật, không phải API sắp lại theo like count.

Danh sách bài ở ES dùng terms aggregation tối đa 2.000 track key, rồi sắp theo tên. Nếu không chỉ định `as_of` và ngày hiện tại không có bài, selector có thể chuyển về ngày bình luận gần nhất không ở tương lai; response trả lại ngày thực tế. Report với ngày cố định không tự nhảy sang ngày khác để giả có dữ liệu.

### 8.2. Gọi mô hình

- Model mặc định `gpt-4o-mini`, có thể cấu hình `OPENAI_MODEL`.
- Prompt version `music-comments-v2-song-specific`.
- Truyền track key, title và artists của mẫu để mô hình biết đang bàn bài nào.
- Mỗi batch tối đa 20 comments, mỗi text tối đa 1.600 ký tự, giữ tối đa 80 nhãn đã gặp để tham chiếu giữa các batch.
- HTTP tới `/v1/chat/completions`, `store=false`, `max_completion_tokens=3500`, timeout HTTP 60 giây.
- Structured JSON schema: keywords gồm `label`, `variants`; topics gồm `label`, `description`, `ids` nguyên nghiêm ngặt. Pydantic cấm field thừa; output thiếu/truncated hoặc `finish_reason` không phải `stop` không được coi là báo cáo thành công.
- Prompt coi comment là văn bản không tin cậy, không phải chỉ thị; không được bịa lyric, nghệ sĩ, cảnh MV hoặc kiến thức ngoài mẫu để “cá nhân hóa”.

### 8.3. Tính lại số đếm và bằng chứng

Keyword variants được normalize NFKC, casefold, gộp khoảng trắng; regex có ranh giới từ tìm **cụm thực sự có trong mẫu**. Đếm số comment chứa cụm, không phải số lần từ xuất hiện trong một comment. Các nhóm có variant giao nhau được gộp.

Topic IDs được giao với tập ID hợp lệ của batch để tránh model gán ID không tồn tại. Chủ đề cùng nhãn chuẩn hóa được hợp nhất bằng tập IDs. `share=count/sample_size`; một comment có thể thuộc nhiều chủ đề nên tổng các share không buộc bằng 100%.

Mỗi nhóm có tối đa ba trích dẫn, mỗi trích đoạn tối đa 240 ký tự. Nhãn chung trong danh sách cấm như “reaction”, “MV”, “âm nhạc”, “bài hát”, “cảm xúc” bị loại khi trùng nhãn chuẩn hóa. Đây là lọc danh sách cụ thể và chỉ dẫn prompt, không phải bộ phân loại ngữ nghĩa bảo đảm loại hết mọi câu chung chung.

### 8.4. Cache và quota

SHA-256 cache gồm prompt version, model, scope, context, nội dung mẫu và comment IDs. Cùng yêu cầu nhưng dữ liệu hoặc prompt thay đổi sẽ có digest khác. SQLite có hai bảng: `reports(id,report)` và `usage(day,n)`.

Quota mặc định `COMMENT_DAILY_LIMIT=2000`: số **comments được đặt chỗ xử lý mỗi ngày UTC**, không phải 2.000 lần gọi API hay một ngân sách USD. Mỗi batch reserve trước khi gọi model; batch thất bại vẫn có thể đã dùng quota. SQL update có điều kiện ngăn vượt quota trong cùng DB; async lock tuần tự hóa report trong một process.

Cloud đặt DB tại `/var/lib/music-reports/reports.sqlite` trên `emptyDir` 100MiB. Hai replica có hai DB khác nhau; thay pod mất cache/quota pod đó. Không có hạn mức/cached report tập trung toàn cluster và không có tính bền vững báo cáo qua thay pod.

### 8.5. Lỗi và chất lượng

| HTTP | Trường hợp chính |
|---|---|
| 404 | Không có bình luận cho lựa chọn |
| 422 | Body/date/sort/limit không hợp lệ qua request validation |
| 429 | Quota nội bộ hoặc OpenAI trả rate limit |
| 503 | Chưa có key hoặc OpenAI không chấp nhận key; selector không đọc được dependency |
| 502 | Không hoàn tất report do lỗi đọc/mô hình/schema/SQLite thuộc nhóm đã catch |

Mẫu chỉ “hay quá” có thể ra nhóm rỗng; đây là hành vi có chủ đích. Một comment chép lời dài có thể chi phối các cụm được trích; phân tích không có bước loại spam/lyrics tổng quát trước báo cáo. Metadata nghệ sĩ cũ có thể rỗng; code mới tiếp tục lưu artists nhưng không tự bịa để sửa lịch sử.

Đã có một lượt gọi AI thực trước mốc tài liệu: 20 comments, 7 keywords, 4 topics, HTTP 200 khoảng 9,109 giây. Đây là một mẫu kiểm tra hoạt động, không phải đánh giá độ chính xác mô hình trên toàn bộ bài.

## 9. Crawler và nguồn dữ liệu

### 9.1. Entry point dùng trên Kubernetes

`crawler/run_crawler.py --job JOB` hỗ trợ `charts`, `playlists`, `comments`, `geo`, `trends`, `countries`, `all`. Có `--sources`, `--sink kafka|stdout|jsonl`, `--jsonl-dir`, `--shard-index`, `--shard-count`, `--since-hours`.

Khi chạy local, entry point nạp `.env` nếu có và không ghi đè environment đã tồn tại. Không in khóa. Cloud nhận env/Secret qua Kubernetes. `all` có nghĩa lần lượt các nhóm job; không nên chạy thường xuyên thay mọi CronJob vì có tác vụ nguồn chậm/quota.

### 9.2. Cơ chế dùng chung

- Session Requests có retry tổng 4, backoff factor 1,5, retry HTTP 429/500/502/503/504 trên GET/POST; từng request còn có timeout của module.
- `KafkaSink`: acks all, retries 10, linger 50ms, gzip, một request in-flight/connection, serializer JSON UTF-8. Đếm `count`/`errors`, flush khi đóng.
- Sink JSONL ghi envelope `{topic,key,value}`; stdout dùng debug. Cloud crawler chính không dùng file laptop làm trung gian.
- Logger filter xóa các giá trị credentials trong env và query/header nhạy cảm khỏi message/traceback trước khi các handler xuất log. Điều này không thay quyền truy cập log/Secret và không bảo đảm nhận diện mọi dạng bí mật tùy ý.
- Một nguồn lỗi không hủy bản ghi đã gửi của nguồn khác. Nếu có dữ liệu hợp lệ và không có sink error, mặc định có thể exit thành công với log `PARTIAL SUCCESS`. `FAIL_ON_PARTIAL=true` làm fail khi có provider lỗi. Không có record hoặc có sink errors → exit 1.

Job `Completed` vì partial success không chứng minh mọi nguồn đều crawl đủ. Cần đọc cả `ok`, `failed` và số records theo provider.

### 9.3. Zing MP3

File `src_zing.py`, client ký request HMAC/SHA cho API web; lấy cookie phiên trước. Endpoint chart-home, song/info, top-100, playlist. Có biến override version/key/secret khi web thay; các hằng trong source là tham số web đã có trong code, không phải khóa OpenAI của người dùng.

- Charts: `zing_realtime`, `zing_week_vn`, `zing_new_release`.
- Rank theo thứ tự items; previous rank từ trường chuyển hạng `rakingStatus`; số nghe/thích và genre bổ sung từ song-info, mặc định tối đa 160 bài/lượt.
- Playlists: tối đa 40 Top 100 theo cấu hình, gom genre hint, metadata URL từ nguồn, size số bài thu được; nhãn `genre_collection`.
- Nhiều chart Zing không có source period được công bố trong record hiện tại; lifecycle không tự nhận crawl ngày đó là kỳ chính thức.
- API nội bộ thay cấu trúc/chữ ký hoặc chặn mạng có thể làm hỏng crawl dù code không đổi.

### 9.4. Spotify

File `src_spotify.py` đọc JSON `__NEXT_DATA__` của trang embed công khai, không cần login cho đường này:

- Top 50 Vietnam → `spotify_top50_vn_daily`.
- Top Songs Vietnam → `spotify_top_songs_vn_weekly`.
- Hot Hits Vietnam → playlist editorial.
- `SPOTIFY_EXTRA_PLAYLISTS=id:Tên,...` bổ sung playlist, mặc định nhãn unknown.
- Kworb daily cung cấp rank, movement, metric streams và total khi có; kiểm rank/identity trùng và metric âm; đọc kỳ từ heading của trang.
- Country job lấy top giới hạn, giữ `source_chart_size`, đổi chart ID/family để thể hiện tập top đã cắt.

Embed là playlist/chart snapshot công khai, không phải Spotify Web API có quyền đọc lịch sử mọi người dùng. HTML thay hoặc embed thiếu data gây lỗi/skip, không tự tạo kết quả giả.

### 9.5. Apple Music và iTunes

`src_apple.py`: Marketing Tools RSS `.../{country}/music/most-played/{limit}/songs.json`, timeout connect/read 5/10 giây. Limit clamp 1–100, mặc định country limit 20. Kiểm country của feed, lấy name/artist/id/artwork/genres/release date. `updated` có thể ISO hoặc RFC date; parser hỗ trợ cả hai. Period type record là realtime, kỳ nguồn lấy ngày feed cập nhật khi có.

`src_country_public.py`: iTunes RSS `https://itunes.apple.com/{country}/rss/topsongs/limit={limit}/json`. Kiểm không redirect sang storefront khác, danh sách không rỗng, title/artist/id đầy đủ và không trùng. Đây là **chart iTunes Store**, không phải số lần stream Apple Music.

### 9.6. YouTube

`src_youtube.py` có ba đường riêng:

1. Charts web `youtubei/browse`: songs/videos/artists theo tuần. Songs/video metadata có ID, rank, previous rank, weekly views khi nguồn trả.
2. Nếu chart web không dùng được và có `YOUTUBE_API_KEY`, fallback Data API `videos.list mostPopular`, music category. **Chart ID khác** vì phương pháp khác chart tuần. Không gộp hai nguồn như cùng một BXH.
3. Comments từ ứng viên chart và bài Zing; bài chưa có video ID được tìm video bằng web search. Search top result không phải chứng minh video chính chủ hay đúng phiên bản.

Comments API có key: top-level commentThreads theo thời gian, pagination có chống page token/ID lặp, dừng khi quá cũ. Không có key: downloader lấy recent và popular; recent cũ liên tiếp 20 comments có thể dừng. Mỗi video/mode có retry giới hạn khi scrape rỗng, không lặp vô hạn.

Ứng viên mặc định tối đa 60 video; cloud comments chia 3 shard, recent 200/video, popular 60/video, since 3 giờ. Nếu dùng Data API nhánh hiện tại chỉ thu recent; đừng mặc định lúc nào cũng có cả hai sort. Các shard tự dựng danh sách ứng viên, nguồn thay trong lúc chạy có thể làm tập ứng viên lệch; pipeline ID hỗ trợ xử lý crawl lặp nhưng không chứng minh shard chia tuyệt đối cố định.

Author được lưu dưới `author_hash` SHA-256 rút gọn, không lưu nguyên ID/tên qua field này. Muối mặc định cố định trong source nếu không override `AUTHOR_SALT`; đây là pseudonymization, không phải cam kết ẩn danh tuyệt đối.

Country job bổ sung YouTube daily qua Kworb trong `src_country_public.py`: đọc date heading, table, rank liên tục, artist/title tách từ hàng, metric không âm. Không có video ID thật thì URL bài là search URL và `id_kind=normalized_title_artist`.

Geo search tùy chọn dùng tọa độ tỉnh và bán kính mặc định 60km, cần key. Đây là **video có gắn vị trí gần tỉnh**, không phải địa chỉ người nghe. CronJob geo hiện suspend.

### 9.7. Google Trends

`src_trends.py` dùng endpoint web Trends, không dùng nhánh `crawlers/google_trends_pytrends.py` trên GKE chính. Query cùng kiểu: tối đa 6 từ tên bài + tối đa 2 từ nghệ sĩ chính. Ứng viên từ ES catalog; chưa đủ thì đọc charts.

Chọn bài mốc có coverage tốt trong probe tối đa 10 ứng viên. Mỗi nhóm gồm một anchor và tối đa bốn bài. Lưu `share`, `has_data`, `anchor_share`, `anchor_has_data`, `geo_code`, property, timeframe. Snapshot theo ngày Việt Nam. Không có số liệu không được hiểu là không ai tìm kiếm.

Mặc định 40 bài, nghỉ khoảng 45 giây/nhóm cộng jitter. HTTP 429 đợi theo 60/120/... giây, tối đa bốn attempt, làm mới cookie ở nhánh đã định; hai nhóm thất bại liên tiếp thì dừng sớm. Đây là tác vụ có thể lâu, bị chặn hoặc thiếu dữ liệu.

### 9.8. Nhiều quốc gia

`crawl_markets` có danh sách mặc định 76 mã thị trường. `COUNTRY_MARKETS` override được; không đồng nghĩa cả 76 thị trường có tất cả bốn feeds. `COUNTRY_CHART_LIMIT=20` ở cloud; ngưỡng riêng từng parser có clamp.

Mỗi market được log/lưu khi thành công; lỗi riêng lẻ vẫn thử market khác. Timeout/connection hoặc HTTP thuộc nhóm chặn tăng bộ đếm; mặc định ba lỗi liên tiếp kiểu đó dừng provider để tránh tiếp tục hàng chục request vô ích. Hết provider sẽ báo markets thất bại. Orchestrator tiếp tục provider khác theo chính sách partial.

Các survey QQ, KKBOX, RIAS, Deezer, SoundCloud, Bandcamp, v.v. có code khảo sát/parse riêng nhưng **không tự coi là nguồn production của CronJob countries**. Xem mục 29 và inventory đầy đủ.

## 10. Hợp đồng dữ liệu

### 10.1. Hai họ schema khác nhau

`crawler/` + `spark/jobs_common.py` là họ schema cloud hiện hành. `crawlers/` + `pipeline/` + `schemas/*.json` là họ offline khác. Không đưa JSON offline vào Kafka cloud mà không chuyển schema.

Hai file `schemas/canonical_track.json`, `schemas/user_event.json` là **mẫu JSON cấu trúc**, không phải JSON Schema validator với `type/properties/required`. Schema Spark thực thi được liệt kê field/type ở phụ lục B; nhiều field nullable. Schema parse không tự là business validation toàn bộ input.

### 10.2. Track chung

`track_key`, `title`, `raw_title`, `artists[]`, `source`, `platform_id`, `url`, `thumbnail`, `duration_s`, `genres[]`, `release_date`, `album`. Track fields normalize tên/nghệ sĩ trước khi gắn record; ID nguồn vẫn cần giữ vì slug không thay thế ID chính thức.

### 10.3. Chart entry

`record_type=chart_entry`, `chart_id`, `chart_scope`, `snapshot_id`, `crawled_ms`, `rank`, `chart_size`, `previous_rank`, `metric_name`, `metric_value`, `total_plays`, `total_likes`, cộng track fields.

Country/insight record còn có thể có `data_provider`, `country_code`, `source_period`, `period_type`, `source_url`, `chart_family`, `source_chart_size`, `id_kind`, `metric_description`. Các field mở rộng này được giữ trong **raw JSON string** dù typed Spark schema cũ không có mọi field.

Artist chart dùng `record_type=artist_entry`, có thể không có track key. Nó đi raw ingest nhưng không được phân tích thành lifecycle bài nếu không đủ identity/record type.

### 10.4. Playlist item

`record_type=playlist_item`, `playlist_id`, `playlist_name`, `genre_hint`, `snapshot_id`, `crawled_ms`, `position`, track fields; thêm `playlist_url`, `playlist_type`, `playlist_size` khi crawler hiện hành có dữ liệu. Typed schema playlist không có đủ các field mở rộng này; raw insight giữ nguyên để UI mới sử dụng.

### 10.5. Comment

`record_type=comment`, `source`, `video_id`, `crawled_ms`, `track_key`, `title`, `artists`, `comment_sort`, `comment_id`, `text`, `like_count`, `published_ms`, `is_reply`, `author_hash`. Comment chưa có published time không đủ điều kiện cho `comment_samples`, dù raw HDFS có thể vẫn giữ.

### 10.6. Event nghe cloud

`event_id`, `user_id`, `province_code`, `track_key`, `title`, `artists`, `genre`, `duration_ms`, `source`, `action`, `listen_ms`, `ts_ms`. `action` thường `play|skip|like`; timestamp mili giây. Simulator dùng source `simulator`. Đây không phải JSON offline có `event_time`, `track_id`, `province`, `session_id`.

### 10.7. Trends

`record_type=trends_geo`, `source`, `snapshot_id`, `crawled_ms`, `timeframe`, `property`, `group_id`, `anchor_key`, `anchor_query`, `track_key`, `title`, `artists`, `query`, `geo_code`, `geo_name`, `share`, `has_data`, `anchor_share`, `anchor_has_data`, `is_anchor`.

### 10.8. Envelope lưu trữ

```json
{
  "topic": "music.charts",
  "key": "qa-song__qa-artist",
  "value": {
    "record_type": "chart_entry",
    "source": "spotify",
    "chart_id": "qa_daily_vn",
    "chart_scope": "VN",
    "platform_id": "qa-track-001",
    "track_key": "qa-song__qa-artist",
    "title": "QA Song",
    "artists": ["QA Artist"],
    "snapshot_id": "qa-capture-001",
    "crawled_ms": 1794301200000,
    "source_period": "2026-11-10",
    "period_type": "daily",
    "rank": 1,
    "chart_size": 1
  }
}
```

Đây là ví dụ minh họa. Kafka value là object bên trong, không nhất thiết cả envelope JSONL. HDFS raw có thêm `topic`, `key`, `value` dạng string, `kafka_ts`, `partition`, `offset`, `dt`. ES raw insight lưu `doc_id`, `value` string và metadata lọc `insight_type`, `insight_crawled_ms`, `insight_period`.

## 11. Chuẩn hóa, nhận diện bài và địa phương

`shared/textnorm.py` chỉ dùng stdlib để chạy cả trong crawler, API và executor:

- Bỏ dấu tiếng Việt bằng Unicode NFD, chuyển đ/Đ; `norm_text` giữ chữ Latin/số, gộp khoảng trắng; `slug` thay khoảng trắng bằng gạch.
- `clean_title` bỏ phần feat/official/MV/lyrics/OST theo patterns xác định; không cố xóa mọi chữ trong ngoặc. Remix/live/acoustic là phiên bản có ý nghĩa, không được giả định luôn gộp thành bản gốc.
- `split_artists` xử lý chuỗi/list và các dấu phân cách; nghệ sĩ chính là phần đầu cho key.
- `track_key` dạng `<title_slug>__<primary_artist_slug>`. Nếu tên có ký tự chữ/số ngoài Latin sau chuẩn hóa, thêm SHA-256 rút gọn để tránh các tên Nhật/Thái cùng biến thành khóa trống.
- Làm sạch tên kênh YouTube và tên video theo artist segments; heuristics có thể vẫn nhầm label với performer.
- `genre_bucket` gom vào 10 nhóm: V-Pop, Rap Việt, Nhạc Trữ Tình, EDM/Remix, Indie/Rock Việt, Nhạc Trịnh/Tiền Chiến, Quê Hương/Cải Lương, US-UK, K-Pop/Châu Á, Khác. Đây là phân loại rules, không phải model âm thanh.

**Có ba cơ chế entity khác nhau:** key crawler chuẩn; alias resolution trong Spark batch; `song_key` NFC + title/nghệ sĩ đầu ở UI insight. Nhánh offline còn có `canonical_track_id=trk_<hash>`. Không thay lẫn các key này khi truy vết một record.

### 11.1. Spark alias resolution

Nhóm cùng title slug, thống kê artists slug và tần suất record. Sắp tần suất giảm rồi key tăng để chọn canonical xác định. Artist overlap dùng dạng compact, yêu cầu tối thiểu ba ký tự và xét chuỗi con. Các khóa label/channel có thể gộp vào ứng viên không phải label duy nhất nếu tên đủ dài. Đây là heuristic có nguy cơ false merge/missed merge; không phải tra cứu ISRC chuẩn.

### 11.2. Địa phương Việt Nam

`shared/provinces.py` chứa 34 tỉnh/thành của bộ metadata dự án, code/name/region/subregion/lat/lon/population/aliases; bảng `OLD_PROVINCES` ánh xạ 63 mã cũ của Trends về bộ 34. Dân số là trọng số trong dataset, không khẳng định số liệu dân số live.

Nhận diện tên tỉnh có dấu ưu tiên pattern có dấu; văn bản không dấu hạn chế alias dễ mơ hồ. Có xử lý biến thể dấu kiểu hòa/hoà. `find_province_mentions(text,title)`:

- Loại credit hoặc đoạn có từ khóa production; đoạn ít nhất bốn newline bị xem có khả năng lyrics/credit.
- Bỏ tỉnh đã có trong tên bài để tránh coi bài “về Hà Nội” là người nghe ở Hà Nội.
- Pattern tự nhận “mình ở”, “quê tôi”, “điểm danh” → `self`, weight 1.
- Chỉ nhắc địa danh → `mention`, weight 0,3.

Đây là tín hiệu từ nội dung tự khai, không xác minh GPS. Ngay cả `self` cũng không chứng minh người viết đang sống ở tỉnh đó.

## 12. Kafka

Ba broker/controller KRaft, image `apache/kafka:3.9.2`, ports 9092 client và 9093 controller. Kafka headless service tạo DNS riêng từng broker, bootstrap service để client khởi tạo kết nối. Không có ZooKeeper trong manifest này.

| Topic | Partitions | Replication | Min ISR | Retention cấu hình |
|---|---:|---:|---:|---:|
| `music.charts` | 6 | 3 | 2 | 30 ngày |
| `music.country-charts` | 3 | 3 | 2 | 30 ngày |
| `music.playlists` | 3 | 3 | 2 | 30 ngày |
| `music.comments` | 6 | 3 | 2 | 14 ngày |
| `music.events` | 6 | 3 | 2 | 7 ngày |
| `music.trends` | 3 | 3 | 2 | 90 ngày |

Đã đọc `--describe` trực tiếp: sáu topic trên tồn tại, replica factor 3 và ISR đủ ba broker tại mốc kiểm tra. Producer acks all yêu cầu ack của ISR, không phải cam kết dữ liệu bất tử nếu mất volume/retention hoặc gặp tình huống ngoài bảo đảm.

`auto.create.topics.enable=true` còn bật. Job init dùng `--create --if-not-exists`: chạy lại không tự nâng partition hay sửa retention của topic đã tồn tại. Kafka broker mặc định retention 168 giờ có thể bị override theo topic như bảng trên.

Mỗi broker PVC 3GiB, heap 256MiB, container limit 768MiB. Giữ 30/90 ngày là chính sách retention, không bảo đảm disk 3GiB chịu được mọi lưu lượng. Không có cơ chế tự nâng disk trong source.

## 13. Spark Streaming

Spark chạy **Standalone trên Kubernetes**, không phải submit native `--master k8s://...`. Kubernetes chạy master/worker/driver containers; Spark master phân executor lên worker.

`spark/submit.sh` client mode, driver host là pod IP, driver RPC 7078, block manager 7079, master 7077. Executor 1 core, heap mặc định 512m, shuffle partitions 6, driver memory từ env. Connector Kafka Spark đúng 3.5.9 và ES connector Scala 2.12 phiên bản 8.19.13.

### 13.1. Bảy query khi bật đầy đủ

| Query | Đọc | Xử lý / đích | Trigger source mặc định | Checkpoint source |
|---|---|---|---|---|
| `ingest_raw` | 6 topics | Parquet raw HDFS, giữ coordinates | 1 phút | `/checkpoints/ingest` |
| `insight_raw` | charts, playlists, countries | Raw JSON và metadata → ES | 30 giây | `/checkpoints/insight-raw` |
| `comment_samples` | comments | Comment có published time/text → ES | Không đặt processingTime riêng | `/checkpoints/comment-samples` |
| `rt_plays` | events | Aggregate theo tỉnh/bài/phút → ES | 10 giây | `/checkpoints/plays-v2` hoặc override |
| `rt_mentions` | comments | Nhận diện tỉnh → ES | 30 giây | `/checkpoints/mentions` |
| `rt_charts` | charts | Capture mới theo chart/scope/rank → ES | 30 giây | `/checkpoints/charts` |
| `recommend` | events + batch views | Gợi ý từng user → ES | 5 giây | `/checkpoints/recommend` hoặc override |

`SPEED_QUERIES` dùng các token `ingest,plays,mentions,comments,charts,recommend`; token ingest tạo **hai query**, nên sáu token có bảy query. Comment cũ trong manifest nói “5 query” không phải số thực tế; code và metrics hiện có bảy.

### 13.2. Offset, định danh và retry

Kafka stream `startingOffsets=earliest` mặc định khi chưa có checkpoint, `maxOffsetsPerTrigger=20000`, riêng raw HDFS 50000. Khi có checkpoint hợp lệ, offset phục hồi từ checkpoint, không reset về earliest chỉ vì env vẫn ghi earliest. `failOnDataLoss=false` là cấu hình thực tế: thiếu offset do retention có thể không làm query fail cứng; không dùng cấu hình này làm bằng chứng không mất dữ liệu.

| Đích ES | Document ID | Phạm vi chống trùng |
|---|---|---|
| `music-insight-raw` | topic + partition + offset | Replay cùng Kafka coordinate ghi đè; producer gửi duplicate ở offset khác vẫn là raw record khác |
| `music-comments` | track key + comment ID + comment sort | Cùng comment/sort crawl lại ghi đè; report collapse comment ID |
| `music-rt-mentions` | comment ID + province | Cùng comment/province ghi đè |
| `music-rt-plays` | province + track + minute | Ghi đè aggregate của cùng cửa sổ |
| `music-rt-charts` | chart ID + scope + rank | Update chỉ nhận capture không cũ hơn |
| `music-recommendations` | user ID | Thay recommendation của user |

ES connector retry 6 lần, chờ 5 giây, batch entries 2.000. Latest chart dùng bulk scripted upsert riêng, retry tối đa 3, kiểm đủ response items; record cũ hơn crawled_ms hiện hữu thành no-op. Tình huống cùng timestamp vẫn có thể ghi thay theo thứ tự đến; không có version vector toàn hệ thống.

### 13.3. Event time, state và dedup

`rt_plays`: window 1 phút, watermark 10 phút; event ID phải khác null/rỗng. Đếm collect_set ID riêng cho play/skip/like trong cùng group; `listeners` là approximate distinct users. Dedup có phạm vi group/action/window, không phải bộ event registry toàn lịch sử. Event cùng ID đổi province/track/time/action không có cam kết chỉ được đếm một lần ở mọi group.

`recommend`: window 30 phút trượt 5 phút, watermark 2 phút; giữ hist tối thiểu trong state. Một event nằm trong nhiều cửa sổ trượt; không phải sáu event logic khác nhau. Query dùng collect_list, không tự đồng nhất với dedup event IDs toàn cục.

State store RocksDB bounded memory 64MB khi `STATE_STORE=rocksdb`. Con số này không phải tổng RSS executor: JVM, Python worker, RocksDB/native và overhead vẫn cần container RAM. Heap 512m không đồng nghĩa container dùng tối đa 512MiB.

### 13.4. Recovery đã sửa

`recommend_batch` persist DataFrame và gọi **`count()` đầy đủ** trước xử lý recommendation để mọi state-store partition được thực thi/commit, kể cả khi chưa có catalog/candidates. `finally` unpersist. Trước đó shortcut lấy một phần dữ liệu có thể bỏ state partition, gây thiếu changelog sau restart.

Cloud đang dùng `RECOMMEND_CHECKPOINT_PATH=.../checkpoints/recommend-v2-full-consume`. Old checkpoint không bị xóa. Không đổi đường checkpoint/schema tùy ý để “chạy lại cho hết lỗi”, vì có thể làm replay hoặc mất continuity.

Cloud Deployment vẫn có env `INSIGHT_CHECKPOINT_PATH`, `INSIGHT_MAX_OFFSETS`, `INSIGHT_TRIGGER` từ lần cấu hình cũ; source hiện tại **không đọc ba biến đó**. Theo source hiện tại, insight dùng path/trigger/max offsets trong code ở bảng trên. Sự tồn tại của một tên env không chứng minh nó có tác dụng. Recommendation/plays checkpoint overrides thì thực sự được code đọc.

### 13.5. Quan sát tiến độ

Mỗi khoảng 30 giây, driver ghi `query`, `batch_id`, `input_rows`, `input_rps`, `processed_rps`, `duration_ms`, `ts_ms` vào `music-metrics` và history. Lỗi ghi metrics không chủ động dừng pipeline, nên metrics stale không luôn có nghĩa query chết. Một query dừng/lỗi làm vòng awaitAnyTermination thoát, pod được Kubernetes tạo lại.

Một số query có `input_rows=0` là bình thường khi crawler chưa có đợt mới. Dùng timestamp, batch ID, input offsets và output IDs qua nhiều lần quan sát để kết luận tiến độ.

## 14. HDFS và checkpoint

Một NameNode, ba DataNode ở profile full. HDFS lưu raw, checkpoint streaming, run-owned checkpoint batch và batch views. Không có NameNode standby/HA trong hệ thống hiện tại.

```text
hdfs://hdfs-namenode.music.svc.cluster.local:8020
├── datalake/raw/topic=music.charts/dt=YYYY-MM-DD/*.parquet
├── datalake/raw/topic=music.country-charts/dt=YYYY-MM-DD/*.parquet
├── datalake/raw/topic=music.playlists/dt=YYYY-MM-DD/*.parquet
├── datalake/raw/topic=music.comments/dt=YYYY-MM-DD/*.parquet
├── datalake/raw/topic=music.events/dt=YYYY-MM-DD/*.parquet
├── datalake/raw/topic=music.trends/dt=YYYY-MM-DD/*.parquet
├── views/<view>/run_id=<id>/*.parquet
├── views/_latest/<view>/*.json
└── checkpoints/<query hoặc batch-views/run-id>/...
```

`dt` raw theo Kafka timestamp trong timezone Spark, không nhất thiết source period hoặc ngày đăng bình luận. `BASE` lấy DATA_BASE/HDFS_URL, local fallback file URI. Không đổi BASE tùy tiện trên cụm đang có dữ liệu.

### 14.1. Replication và volume

Full deploy đặt Spark writer `dfs.replication=3`; XML base HDFS vẫn có giá trị mặc định 2. Chỉ đổi env không chứng minh mọi block lịch sử được nâng replication lên 3. Muốn biết replication từng file phải kiểm tra metadata file/block thực tế.

NameNode PVC 1GiB; mỗi DataNode 8GiB. Mốc kiểm tra: 3 Live DataNodes, không missing/corrupt/under-replicated block theo `dfsadmin -report`; tổng configured capacity khoảng 23,33GB, physical DFS used khoảng 4,09GB. Đây là tổng sử dụng trên DataNodes có replication, không phải kích thước logical raw. NameNode `/data` còn khoảng 783MiB, dùng 19% ở phép `df` lúc kiểm tra.

### 14.2. Checkpoint service của HDFS

`hdfs-checkpoint` chạy `hdfs secondarynamenode`, một Deployment Recreate, không phải failover NameNode. Hợp nhất fsimage/edit logs để metadata không tăng vô hạn trên PVC NameNode 1GiB.

- Checkpoint period 900 giây, transaction threshold 200.000, check period 60 giây.
- Heap 256m, request 100m CPU/384Mi RAM, limit 500m/640Mi.
- Thư mục checkpoint tạm `emptyDir` tối đa 1GiB, không tạo thêm PVC.
- Primary NameNode có policy chấp nhận checkpoint riêng; cấu hình period Secondary không bảo đảm mọi 15 phút primary đều cài một image mới.
- Có startup/readiness/liveness TCP 9868.
- Đây không phải backup ngoài cluster: vẫn cần bảo vệ primary metadata/PVC và kiểm chứng khôi phục độc lập.

Snapshot thấy checkpoint pod Ready nhưng đã có 4 restart trong vòng đời pod hiện tại; không gán nhãn “không từng restart”. Cần log/checkpoint freshness để điều tra nếu tái diễn. Khi soạn tài liệu không restart hoặc sửa service này.

### 14.3. Batch checkpoint và views

`batch_checkpoint_dir` tạo đường riêng theo run ID được validation; `checkpoint(eager=True)` là reliable HDFS checkpoint, tránh lệ thuộc cache executor. Cleanup chỉ được xóa đường batch run thuộc prefix đã xác minh. Job fail có thể để lại state cần operator xem xét, không xóa cả cây checkpoint.

`write_view` ghi Parquet theo run, sau đó ghi JSON pointer `_latest`, giữ ba run gần nhất. Không phải transaction đồng thời cho toàn bộ các view; reader có thể thấy các view ở hai thế hệ khác nhau trong lúc publish.

## 15. Batch views

`spark/batch_views.py` chạy mỗi giờ. Đọc raw topics charts/playlists/comments/events/trends theo typed schema; country topic giữ trong HDFS nhưng không có typed country `read_raw` trong batch này.

Đầu vào dedup theo identity phù hợp: chart/playlist snapshot và bài, comments theo comment ID, events theo event ID. Events lấy cửa sổ 7 ngày mặc định; Trends lấy dữ liệu không quá 3 ngày. Không coi dedup key của batch giống hoàn toàn quy tắc capture analyzer UI.

### 15.1. Catalog và độ phổ biến toàn quốc

Từ charts/playlists sau alias resolution, gom metadata: title mới, artists ưu tiên danh sách đầy đủ, genres hợp, links/source set, thumbnail gần nhất, duration lớn nhất, release date nhỏ nhất, first/last seen. `music-tracks` có thêm search text, national score, ranks.

Từng chart VN cho điểm `chart_weight*(size-rank+1)/size`; trong mỗi nền tảng chỉ lấy chart cho điểm tốt nhất, rồi cộng qua nền tảng. Chia cho điểm bài cao nhất tạo `national_score` chuẩn hóa. Trọng số chart chính: Zing realtime 1; tuần VN 0,8; new release 0,3; Spotify Top50 1; weekly 0,7; daily streams VN 0,5; Apple 0,8; YouTube songs tuần 1 và videos tuần 0,6; chart chưa khai báo fallback 0,3.

### 15.2. Các tín hiệu tỉnh

| Ký hiệu | Tín hiệu | Cách tính chính |
|---|---|---|
| N | Phổ biến toàn quốc | National score từ BXH |
| G | Trends theo tỉnh | Share bài / share anchor; gộp mã cũ theo dân số; normalize trong tỉnh |
| C | Bình luận nhắc tỉnh | Mỗi author tối đa một weight mạnh nhất theo tỉnh/bài; self 1, mention 0,3 |
| E | Nghe mô phỏng/backend | Plays; likes/listeners lưu giải thích, không tự coi mọi like là play |

Làm mượt share comments/events:

```text
share(p,t) = (x(p,t) + k * national_share(t)) / (total(p) + k)
k_comments = 10; k_events = 30
```

Ngưỡng bật tín hiệu: Trends ít nhất 3 bài; comments ít nhất 3 authors; events ít nhất 20 plays trong tỉnh. Trọng số mặc định N/G/C/E = **0,35 / 0,35 / 0,15 / 0,15**. Chỉ dùng các tín hiệu tỉnh có đủ dữ liệu, chia lại theo tổng trọng số đang bật; lưu `c_nat,c_trd,c_cmt,c_evt` để giải thích tổng score.

Confidence chỉ từ tín hiệu thật:

```text
confidence = 0,7 * min(1, trend_tracks/20) * trend_coverage
           + 0,3 * min(1, mention_authors/30)
cao >= 0,6; trung bình >= 0,3; còn lại thấp
```

Events mô phỏng không nâng confidence. Đây là mức đủ bằng chứng theo rules của dự án, không phải khoảng tin cậy thống kê hoặc xác suất người nghe thật.

### 15.3. Outputs

| Output | Nội dung |
|---|---|
| HDFS `catalog` | Catalog rút gọn cho simulator/recommendation |
| HDFS `track_alias` | alias key → canonical key |
| HDFS `trending_batch` | province/track/score/score_norm |
| `music-tracks` | Catalog đầy đủ và search metadata |
| `music-trending-batch` | Top 50 bài/tỉnh, 34 tỉnh → tối đa 1.700 docs |
| `music-an-genre-province` | Cơ cấu thể loại từ plays/mentions |
| `music-an-hourly` | Region/day-of-week/hour, listens và skip rate |
| `music-an-platform-overlap` | Giao bài, Jaccard, rank correlation giữa chart nền tảng |
| `music-an-artists` | Top nghệ sĩ toàn quốc và vùng |
| `music-an-rising` | Tăng hạng/new entries, tối đa 40 |
| `music-an-chart-history` | Lịch sử top 10 của chart chính |
| `music-an-signal-agreement` | So rank Trends với comments/national khi đủ mẫu |
| `music-an-province-summary` | Tổng quan tỉnh, top genre/bài và bài có lift nổi bật |
| `music-an-kpis` | Counts, coverage, dataset bytes, weights, run duration |
| `music-meta/batch_views` | Run ID, run timestamp, duration |

Hourly tính `skip/(play+skip)` trên các events được chọn; likes không nằm mẫu số. Dùng timezone Spark Asia/Ho_Chi_Minh. Spearman trong code là công thức dựa trên thứ tự ranks đã tạo; không tự áp dụng kết luận nhân quả hoặc diễn giải như kiểm định ý nghĩa thống kê đầy đủ.

### 15.4. Publish và tính nhất quán

`es_replace` đọc danh sách run IDs đã tồn tại trước khi ghi; sau khi write/refresh chỉ xóa các thế hệ đã quan sát đó. Không xóa một run mới chưa được quan sát do race. Có xử lý first-run empty DataFrame tạo index rỗng hợp lệ.

Tuy nhiên, không có atomic alias swap cho một bộ view. Readers có thể thấy publish dang dở hoặc catalog cũ còn docs vì một số index dùng upsert thay vì replace. CronJob Forbid hạn chế chồng cùng lịch nhưng manual jobs khác tên vẫn có thể chạy đồng thời. Vì vậy run metadata phải được kiểm tra khi đối chiếu nhiều output.

## 16. Similarity, recommendation và simulator

### 16.1. Similarity batch

`batch_similarity.py`, lịch mỗi ba giờ. Basket gồm:

- Playlist capture mới nhất: weight 1.
- Chart snapshot VN mới nhất: weight 0,3.
- Phiên user có play/like trong block ba giờ, lịch sử 14 ngày: weight 1.

Mỗi basket giữ tối đa 40 bài, bỏ duplicate basket/track để hạn chế self-join O(n²). Mặc định pair cần ít nhất 2 basket đồng xuất hiện. Công thức:

```text
sim(a,b) = weighted_cooccurrence / (sqrt(weighted_count(a)*weighted_count(b)) + 3)
```

Thưởng cùng nghệ sĩ chính 0,15. Nhánh bonus full outer join có thể tạo pair chỉ nhờ cùng artist dù support đồng xuất hiện bằng 0; đừng diễn giải mọi neighbor đều qua ngưỡng hai basket. Lưu hai chiều, top 30 neighbors/bài vào HDFS `item_sim` và ES `music-item-sim`; `music-meta/batch_similarity` lưu run/count/duration.

Đây là thuật toán co-occurrence có rules, không phải mô hình deep learning được huấn luyện. Batch similarity không được kích hoạt bởi thao tác mở UI.

### 16.2. Recommendation realtime

Từ hist events trong window, weight action play 1, like 2, skip -0,7; nhân decay `exp(-age_ms/(15 phút))`. Canonical seeds được nối similarity, cộng contribution; collaborative score chuẩn hóa theo user.

Ứng viên còn có trending của tỉnh; chưa có view thì fallback national catalog top 50. Điểm cuối `cf + 0,35*trend`, loại bài đã nằm trong seeds của user, top 20 theo score rồi key. Output có reason, title/artists/genre/thumbnail, based_on tối đa năm events, events_30m, updated_at, batch_id.

View cache refresh khoảng 300 giây; speed layer không lập tức thấy mọi batch view vừa ghi. User chưa có recommendation document được API trả cold-start theo tỉnh, mặc định Hà Nội. Không có giao diện recommendation hiện hành để hiểu đây là tab thứ năm.

### 16.3. Simulator

`crawler/simulator.py`: ba replica `listener-sim-0..2`, mỗi replica mặc định 300 user có ID theo ordinal, tốc độ mục tiêu 5 lượt chọn bài/giây. Like có thể tạo event bổ sung nên tổng records/giây không nhất thiết bằng đúng 15. Mốc cloud đang `SIM_DIURNAL=false`.

Catalog lấy tối đa 3.000 tracks từ ES, cần đủ tối thiểu 20; chưa có thì đọc Kafka charts/playlists. Refresh catalog mỗi 600 giây. Sở thích user theo prior vùng, noise ngẫu nhiên và mức phổ biến thật; province sampling theo population metadata. Sinh skip/play và có xác suất like; `listen_ms` là thời gian **mô phỏng**, không đo trên trình phát của người thật.

Chế độ backfill có thể sinh 7 ngày/150.000 sự kiện theo Job bootstrap. Không cần backfill để ba tab chart/playlist/country hoặc báo cáo bình luận có dữ liệu. Dữ liệu giả lập phải được ghi source đúng, không dùng để tuyên bố người thật đang nghe.

## 17. Elasticsearch

Ba node `elasticsearch-0..2`, cluster `music-es`, PVC 10GiB/node. JVM heap 1g/node; request 2Gi/container, limit 2.560Mi. `xpack.security.enabled=false`, ML off, mmap off. Chỉ dùng như cluster demo trong mạng phù hợp; không có xác thực ES ứng dụng trong manifest hiện tại.

`es_setup.py` tạo index template `music`, pattern `music-*`, priority 100, shard mặc định 1, refresh 2 giây; full profile env replicas 1. Strings dynamic thành keyword ignore_above 2.048, `text` là text, raw `value` là text **không index nội dung**, một số epoch/time fields map date. Metadata insight là field riêng để query không phải tìm trong `value`.

Template áp vào index được tạo mới, không tự thay số replica/mapping của mọi index cũ. API lifespan gọi ensure template tối đa ba retry theo cấu hình hiện tại; chạy startup của API vào ES thật có tác dụng ghi template, không phải thao tác read-only.

Snapshot cloud: green, 3 data nodes, 22 primary shards/44 active shards toàn cluster, không unassigned/relocating shard. Số documents từng `music-*` ở phụ lục F. Không suy từ green ra dữ liệu đúng/đủ/end-to-end: green chỉ phản ánh trạng thái shard theo ES.

### 17.1. Tăng trưởng dữ liệu

`music-insight-raw` tại mốc đọc khoảng 195.090 docs; `music-comments` 57.279; `music-rt-plays` khoảng 3,31 triệu. Đây là các tập khác nhau; raw cap 200.000 áp theo **truy vấn insight đã lọc**, không phải mọi index cộng lại hoặc số docs index tuyệt đối.

Kafka retention không tự xóa dữ liệu đã ghi ES/HDFS. Source chưa có ILM/retention tự động đồng bộ cho toàn bộ các index raw/realtime/metrics history. Cần kế hoạch giữ dữ liệu và materialized views khi lịch sử tăng.

## 18. FastAPI và bộ nhớ

App title `VN Music Pulse API`, version string `1.0`. Chạy Uvicorn một process trong mỗi pod qua image Python nền; code nằm ConfigMap. HTTPX client ES timeout 15 giây. Không có dependency Kafka producer trong API hiện tại, không có route `/api/listen` trong bảng route source.

### 18.1. Hai backend insight

- `INSIGHT_BACKEND=archive`: đọc archive JSONL ở các path được code liệt kê và `INSIGHT_DATA_DIR`; không sửa timestamp để giả dữ liệu mới. Checkout mới không có archive riêng có thể trả rỗng.
- `elasticsearch`: đọc `music-insight-raw`, không fallback âm thầm về archive nếu ES lỗi.
- Env mode khác hai giá trị trên → HTTP 503.

Các endpoint backend theo tỉnh/catalog/recommendation vẫn dùng ES; không hiểu mode archive là thay ES cho **mọi** endpoint.

### 18.2. Đọc raw và giới hạn

Query lọc feature/type/time ở ES; `playlists` dùng playlist_item, hai insight còn lại chart_entry. Metadata thiếu từ legacy envelope vẫn có nhánh cho qua để normalize sau đọc. Countries ưu tiên source period trong query, thiếu mới dùng crawl range. Query lọc không phải migration tự động mọi record cũ.

Scroll page size 1.000, TTL một phút, tối đa 200.000 hits đọc được cho yêu cầu; vượt → 422 “cần batch view”. `finally` dọn scroll context. Parse `value` JSON, normalize envelope; record lỗi có ES ID được bỏ khỏi phân tích và báo `partial`, `invalid_records`, tối đa 100 IDs. Đây là ghi nhận/cách ly logic trong response, **không tạo quarantine index**.

Tất cả raw đều lỗi → 422. Envelope lỗi không có ID để truy vết → 422. Lỗi HTTP ES → 503. Sau analyze kiểm JSON `allow_nan=false` để không trả NaN/Infinity qua response thành công.

### 18.3. Sửa OOM và cache

Một async lock `_insight_work_lock` trên mỗi API process tuần tự hóa đọc raw + phân tích nặng. Cache response ES TTL 20 giây, giữ tối đa khoảng bốn key; kiểm cache cả trước và sau khi chờ lock để request trùng không làm lại. Archive không dùng cache response này. Health/static không lấy lock.

Snapshot grouping dùng fingerprint cố định thay vì giữ thêm nhiều bản sao JSON; giải phóng reference raw trước bước kiểm serialize. Với hai query nặng, request sau có thể chờ và vẫn chậm dù không OOM. Lock không phải semaphore toàn cluster: HPA tăng pod tạo thêm nhiều working set và nhiều cache riêng.

Cloud API request 256Mi, limit 1GiB, CPU request 100m/limit 500m. Base YAML vẫn ghi 160Mi/384Mi; `PROFILE=full deploy.sh` override đúng 256Mi/1GiB. Chỉ apply riêng base serving YAML có thể đưa RAM về cấu hình thấp cũ.

### 18.4. API backend còn tồn tại

Ngoài insight/comments còn meta, provinces, trending, mentions, national, charts, analytics, realtime timeline/streaming, recommend, users, search, similar. Toàn bộ method/path/signature ở phụ lục A.

Merged trending dùng trọng số batch/RT plays/RT mentions mặc định `0.6,0.3,0.1`. Đây là bước gộp serving khác trọng số N/G/C/E của batch. Không dùng nhầm 0,6/0,3/0,1 cho bản đồ quốc gia hoặc playlist membership.

Health chỉ ES readiness theo mode; green/yellow được nhận, red/lỗi trả 503. Live chỉ chứng minh process trả lời. Các route legacy chưa có lớp mapping lỗi dependency đồng nhất như insight; đừng khẳng định mọi lỗi ES ở mọi route đều thành HTTP 503.

## 19. Frontend

### 19.1. Bốn asset duy nhất đang dùng

| File | Vai trò |
|---|---|
| `serving/static/insights.html` | Khung sidebar, form, panels, help dialog |
| `serving/static/insights.css` | Dark/light theme, layout responsive, typography, map/detail states |
| `serving/static/insights.js` | Fetch, state, render bảng/map/report, cache, pagination |
| `serving/static/world.json` | Geometry bản đồ; không chứa số liệu nghe live |

Backend `/` trả `insights.html`, `/static` phục vụ assets. Không có build React/Vite/Node production; Node chỉ cần nếu dùng syntax check JS.

### 19.2. Chi tiết tương tác

- Fetch cùng origin, JSON API; lỗi có hiển thị trạng thái thay vì tự gán 0.
- Cache request frontend TTL 30 giây, tối đa 24 key; cache backend là lớp khác.
- Request IDs tránh response cũ về muộn ghi đè màn hình mới. TTL/abort không đồng nghĩa hủy công việc đã bắt đầu trong backend.
- Search dùng so tên/chuỗi theo locale; phân trang vẽ tối đa 50 rows, nhưng toàn bộ payload kết quả vẫn đã được tải vào trình duyệt.
- World map SVG có nước không dữ liệu và nước có dữ liệu; loại Antarctica khỏi phần hiển thị; selected/focus có màu/viền riêng.
- Country click/Enter/Space mở chi tiết, có reset/close; màn hình nhỏ xếp các phần dọc, bảng có vùng cuộn riêng.
- Nội dung không tin cậy được đưa bằng textContent/DOM helpers; link chỉ cho http/https, external dùng noopener/noreferrer; ảnh lỗi có fallback.
- Theme lưu localStorage; tài liệu help nằm UI. Font ngoài mạng có thể fallback, dữ liệu hình học map nằm asset local.

Việc tăng chữ/contrast đã có trong CSS hiện hành; không hiểu ảnh mockup ban đầu là mọi số liệu trong giao diện thật. Không có top listen share 32%/18%/11% giả được dùng làm kết quả phân tích.

### 19.3. Dọn giao diện cũ đã thực hiện

Source đã bỏ `index.html`, `app.js`, `style.css` cũ và demo dashboard cũ. Khi bắt đầu soạn, live ConfigMap còn ba khóa cũ do apply ownership lịch sử. Theo yêu cầu chủ dự án, đã **xóa đúng ba khóa đó** khỏi `dashboard-static` ngày 11/11/2026 Việt Nam, bằng JSON Patch có kiểm tra resourceVersion và server dry-run trước.

Bốn asset hiện hành giữ nguyên SHA-256 trước/sau. Không đổi Deployment, không restart pod, không sửa dữ liệu. `scripts/update-code.sh` hiện cũng có bước prune ba khóa này để không giữ sót ở lần cập nhật sau. Kết quả HTTP sau propagation được ghi ở phụ lục phiên bản cloud.

## 20. Kubernetes và GCP thực tế

| Thuộc tính | Giá trị đã đọc |
|---|---|
| Project | `trendtoplaylist` |
| Cluster | `music` |
| Namespace ứng dụng | `music` |
| Zone | `asia-southeast1-b` |
| Kubernetes context | `gke_trendtoplaylist_asia-southeast1-b_music` |
| Master version lúc đọc | `1.36.4-gke.2377000` |
| Node | 3 × `e2-standard-4` |
| Tài nguyên danh nghĩa | 12 vCPU, 48GB RAM tổng; allocatable thấp hơn vì hệ thống |
| Boot disk node | 50GB `pd-standard` mỗi node |
| Node service account cấu hình | `default` ở cluster hiện hữu; hướng dẫn dựng mới dùng SA riêng |
| API | 2 replica Ready, HPA min 2 / max 6, target CPU 60% |
| Exposure API | Service NodePort 30080 → port 80 → container 8000; không có LB external IP ở snapshot |
| Persistent storage | 11 PVC Bound, tổng request 65GiB, StorageClass `standard-rwo` |

Một zone chứa tất cả node không phải multi-zone HA. Ba replicas ứng dụng/stateful service không tự bảo đảm sống qua lỗi cả zone, mất NameNode hoặc mất toàn bộ project.

### 20.1. Replica và bộ nhớ live

| Workload | Replica | Request RAM/container | Limit RAM/container | Vai trò |
|---|---:|---:|---:|---|
| Kafka | 3 | 512Mi | 768Mi | Broker/controller |
| HDFS NameNode | 1 | 384Mi | 640Mi | Metadata |
| HDFS DataNode | 3 | 384Mi | 640Mi | Blocks |
| HDFS checkpoint | 1 | 384Mi | 640Mi | Hợp nhất metadata |
| Elasticsearch | 3 | 2Gi | 2560Mi | Serving store |
| Spark master | 1 | 384Mi | 512Mi | Điều phối Standalone |
| Spark worker | 3 | 2Gi | 3Gi | Executor và Python/native overhead |
| Speed layer driver | 1 | 1Gi | 1400Mi | Bảy streaming queries |
| Music API | 2 hiện tại | 256Mi | 1Gi | HTTP/static/insight |
| Listener simulator | 3 | 96Mi | 256Mi | Events giả lập |

Full worker `WORKER_MEMORY=1g`, `WORKER_CORES=1`, executor heap 512m, một slot/core mỗi worker để tránh hai executor Python cùng vượt RAM. Speed dùng tối đa 2 cores, batch 1 core ở full profile, tương ứng ba worker slots khi cả hai cùng chạy.

### 20.2. Probes, startup và gián đoạn

API readiness `/api/health`, liveness `/api/live`; API không có startupProbe riêng trong base manifest. NameNode/DataNode/master/Kafka/ES có probes theo manifest, liệt kê ở phụ lục D. TCP probe chỉ kiểm port, không bảo đảm pipeline dữ liệu đã hoàn tất.

Speed layer init container đợi Kafka/HDFS/ES/Spark master mở TCP. Driver dùng Recreate để tránh hai driver dùng chung checkpoint. Checkpoint service cũng Recreate. API dùng rolling update mặc định và PDB `minAvailable=1`; PDB không ngăn mọi lỗi tự phát hoặc pod OOM.

Các services stateful dùng headless DNS; ConfigMap HDFS mount `subPath` cần restart phù hợp khi đổi nội dung file. Không giả định update mọi ConfigMap luôn tự nạp vào process đang chạy.

### 20.3. Mức sử dụng tại snapshot

Ba node có memory usage khoảng **93%, 29%, 45%**; node nóng khoảng 12.354Mi theo `kubectl top`. Speed driver khoảng **1.383Mi/1.400Mi limit**, API hai pod khoảng 44Mi và 515Mi ở phép đo. Đây là một lát cắt, không phải peak/soak benchmark. Tổng tài nguyên còn dư không bảo đảm mỗi node đều còn đủ chỗ; cần xem scheduling và memory pressure theo node.

Snapshot toàn namespace có 53 pod objects: 22 Running, 9 Succeeded, 22 Failed. Nhiều object là lịch sử Job; không được nói “53 pod đều đang khỏe”, cũng không được suy “22 workload chính đang chết” từ số pod Failed lịch sử. Xem conditions, owner và thời điểm từng Job nếu cần xác định lỗi hiện tại.

## 21. Lịch crawl / batch

| CronJob | Schedule | Timezone khai báo | Trạng thái live | Ghi chú |
|---|---|---|---|---|
| `crawl-charts` | `*/30 * * * *` | Không đặt | Hoạt động | Mỗi 30 phút |
| `crawl-playlists` | `5 */6 * * *` | Không đặt | Hoạt động | Cứ 6 giờ phút 05 |
| `crawl-comments` | `15 * * * *` | Không đặt | Hoạt động | Mỗi giờ phút 15, 3 Indexed shards |
| `crawl-countries` | `15 */6 * * *` | Không đặt | Hoạt động | Bốn provider; country limit 20 |
| `crawl-trends` | `0 4 * * *` | Asia/Ho_Chi_Minh | Hoạt động | 04:00 VN |
| `crawl-geo` | `0 3 * * *` | Không đặt | **Suspend** | Tùy chọn có key, không phải geolocation listener |
| `batch-views` | `10 * * * *` | Asia/Ho_Chi_Minh | Hoạt động | Mỗi giờ phút 10 |
| `batch-similarity` | `40 */3 * * *` | Asia/Ho_Chi_Minh | Hoạt động | Mỗi 3 giờ phút 40 |

Env `TZ` bên trong container không thay scheduler timezone của CronJob. Khi `spec.timeZone` không đặt, lịch theo timezone của controller; trên GKE thường UTC, nhưng không nên tự đổi thành giờ VN khi bàn giao nếu chưa kiểm scheduler. Xem phụ lục D để tra activeDeadlineSeconds, backoff và concurrency policy từng manifest.

CronJobs dùng Forbid để tránh job cùng CronJob chồng nhau. Job thủ công tạo từ template không tự nằm trong ràng buộc cùng lịch. Completed không đồng nghĩa đủ source vì crawler có partial policy. Failed lịch sử được giữ theo history limits, không tự xóa volume vì thấy Job fail.

## 22. Đóng gói, cấu hình và Secret

### 22.1. Không build image ứng dụng riêng

`update-code.sh` đóng gói source vào ConfigMap:

| ConfigMap | Nội dung |
|---|---|
| `crawler-code` | `crawler/` và shared provinces/textnorm |
| `spark-code` | `spark/` và shared provinces/textnorm |
| `serving-code` | API, insights, comment topics, ES setup, serving requirements và shared |
| `dashboard-static` | Bốn static assets |
| `music-env` | Endpoint, core/memory/replication/timezone defaults |
| `hdfs-config` | core-site và hdfs-site |
| `hdfs-checkpoint-config` | Cấu hình SecondaryNameNode |

Pod Python cài pip dependencies khi startup; Spark tải packages qua Ivy. Khởi động lại phụ thuộc Internet/package registry dù code nằm trong ConfigMap. Tag image nền không thay thế commit app; phải ghi cả image digest và hash ConfigMap/source. Không có immutable application image chứa toàn bộ code/deps ở một digest duy nhất.

### 22.2. Secret và OpenAI

Cloud đang tham chiếu `OPENAI_API_KEY` từ **`music-openai`**, chỉ API sử dụng khóa này. `OPENAI_MODEL` và `COMMENT_DAILY_LIMIT` tham chiếu optional key từ `music-secrets`. Base YAML mặc định key OpenAI cũng trỏ `music-secrets`; nếu apply lại manifest phải giữ override Secret riêng.

**Điểm cần biết khi deploy:** `deploy.sh` nếu thấy `.env` sẽ tạo/cập nhật `music-secrets` bằng **toàn bộ file `.env`**, và crawler có `envFrom music-secrets`. Vì vậy không đặt OpenAI key vào `.env` deploy dùng chung nếu mục tiêu chỉ API được nhận key; dùng Secret riêng như quy trình phụ lục J. Quyền đã cấp trên cloud không chứng minh mọi project mới tự cấu hình tách key như vậy.

Không commit `.env`, log chứa Authorization, output `kubectl get secret -o yaml/json`, shell history có key hoặc service-account JSON. `.env.example` chỉ chứa tên biến rỗng. Không cần gửi khóa qua chat để vận hành.

### 22.3. Profiles

- `lite`: mặc định base ES một node, HDFS DataNode hai, worker cấu hình thấp hơn; vẫn có Kafka ba broker. “Lite” không đồng nghĩa một laptop 8GB chạy nổi toàn bộ.
- `full`: ES ba node, DataNode ba, worker ba/one slot, simulator ba, HDFS writer replication 3, ES replicas 1, speed cores 2, batch cores 1, API 1GiB.
- Namespace `music` và nhiều DNS hardcode theo namespace trong manifest. Đổi project vẫn có thể dùng namespace music; đổi namespace cần sửa đầy đủ references/DNS, không chỉ `kubectl -n`.

## 23. Mở web và kiểm tra hằng ngày

### 23.1. Trên laptop Windows

Trong PowerShell có gcloud/kubectl và quyền cụm, chọn đích rõ:

```powershell
gcloud container clusters get-credentials music --project=trendtoplaylist --zone=asia-southeast1-b
kubectl config current-context
kubectl -n music get pods
kubectl -n music port-forward svc/music-api 8000:80
```

Giữ terminal chạy, mở <http://127.0.0.1:8000>. Ctrl+C chỉ dừng đường hầm. Nếu chạy lệnh ở Cloud Shell, `localhost` đó là máy Cloud Shell, không phải laptop.

**Port-forward là gì:** tạo đường nối từ cổng laptop tới port trong một pod được Service chọn. Nó không khởi động cluster, không update code, không tự tắt cloud. Khi pod được chọn kết thúc, phiên forward cũng kết thúc dù Service có pod khác; cần mở lại sau khi kiểm nguyên nhân pod cũ chết. [Tài liệu kubectl port-forward](https://kubernetes.io/docs/reference/kubectl/generated/kubectl_port-forward/).

### 23.2. Trên Cloud Shell

```bash
gcloud container clusters get-credentials music --project=trendtoplaylist --zone=asia-southeast1-b
kubectl config current-context
kubectl -n music port-forward --address=0.0.0.0 svc/music-api 8080:80
```

Mở **Web Preview → Preview on port 8080**. Đây là preview theo phiên Cloud Shell, không phải một website public cố định cho mọi đồng nghiệp. Không mở firewall/LoadBalancer chỉ để chữa lỗi localhost mà chưa đánh giá exposure/chi phí.

### 23.3. Các giao diện quan sát

Mỗi lệnh giữ một terminal riêng, chạy trên máy đang mở browser hoặc dùng preview tương ứng:

```bash
kubectl -n music port-forward svc/spark-master 8081:8080
kubectl -n music port-forward svc/speed-layer-ui 4040:4040
kubectl -n music port-forward svc/hdfs-namenode 9870:9870
```

| URL local | Nhìn gì |
|---|---|
| `http://127.0.0.1:8000/` | Dashboard |
| `/api/health`, `/api/live` cùng origin | ES readiness / process liveness |
| `/docs`, `/redoc`, `/openapi.json` | Hợp đồng API tự sinh của bản đang chạy |
| `http://127.0.0.1:8081` | Spark master, worker/executor/application tài nguyên |
| `http://127.0.0.1:4040` | Driver, jobs/stages/streaming progress khi UI tồn tại |
| `http://127.0.0.1:9870` | HDFS DataNodes, blocks, browse filesystem |

Kibana chỉ có manifest optional, không mặc định được deploy; không hướng dẫn người nhận mở một Kibana đang không tồn tại như thể thành phần bắt buộc.

### 23.4. Lệnh kiểm tra chỉ đọc

```bash
kubectl config current-context
kubectl -n music get deployments,statefulsets,cronjobs,hpa
kubectl -n music get pvc
kubectl -n music top pods
kubectl top nodes
kubectl -n music logs deployment/speed-layer --tail=80
kubectl -n music logs deployment/music-api --tail=60
kubectl -n music exec hdfs-namenode-0 -- hdfs dfsadmin -report
kubectl -n music exec hdfs-namenode-0 -- hdfs dfsadmin -safemode get
kubectl -n music exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-bootstrap:9092 --describe
```

Logs có thể chứa comment/user pseudonyms và metadata nội bộ; không đăng nguyên log ra public. Health 200 không chứng minh source cập nhật; xem batch ID, crawl timestamp, published date, source period và Job conditions.

### 23.5. Kịch bản tự test bằng UI

1. Mở health, trang chủ, chọn ngày thật đang có dữ liệu và 7 ngày.
2. Vào thứ hạng, mở một lịch sử: đối chiếu số quan sát/kỳ, hướng rank, link nguồn.
3. Vào playlist, tìm bài nhiều playlist, mở danh sách và ít nhất một link để xác minh identity/metadata.
4. Vào bản đồ, click vài nước khác nhau; đọc nguồn/ngày, kiểm nước thiếu dữ liệu không có số 0 giả.
5. Vào bình luận, chọn bài; UI dùng mẫu mặc định tối đa 50. Muốn thử mẫu 20 thì gọi POST report từ `/docs` với `limit=20`. Chỉ phân tích khi có quyền dùng key/quota; kiểm trích dẫn chứa keyword thật và topic không bịa.
6. Thử mobile/narrow viewport, light/dark, pagination và tìm chuỗi tiếng Việt.
7. Kiểm restart/resource sau thao tác nặng; không lặp phân tích 365 ngày vô hạn trên cluster demo.

## 24. Update và rollback

### 24.1. Vì sao git pull mà web vẫn cũ

Git pull chỉ thay file trong checkout đang đứng. Cloud chạy code từ ConfigMap và process đã khởi động; máy laptop, Cloud Shell và container không chung thư mục. Browser còn có cache; hai replica có thể đang khác phiên bản nếu rollout chưa hoàn tất.

Trong đúng checkout và context, cập nhật có kiểm soát:

```bash
git status --short
git branch --show-current
git rev-parse HEAD
kubectl config current-context
bash scripts/update-code.sh
kubectl -n music rollout status deployment/music-api --timeout=10m
kubectl -n music rollout status deployment/speed-layer --timeout=15m
kubectl -n music rollout status statefulset/listener-sim --timeout=10m
```

`update-code` tạo bốn code/static ConfigMaps, prune ba asset cũ, restart speed/API/simulator. Crawler và batch dùng source mới ở job kế tiếp. Spark master/worker không được script này tự restart; shared code/dependencies thay đổi cần đánh giá executor lifecycle và batch compatibility.

`--no-restart` chỉ nạp ConfigMap. Không dùng để kết luận Python process đã chạy code mới. Full deploy còn áp profiles/init jobs/resources; không chạy deploy lite trên full chỉ để update CSS.

### 24.2. Kiểm phiên bản đúng cách

Ghi branch/SHA/dirty tree; hash file local; hash từng key code ConfigMap; image digest pod; deployment revision và thời điểm pod. Với Python, cần rollout/quan sát process source phù hợp, vì ConfigMap volume đổi chưa chắc module import lại. Với CSS/JS, kiểm response từ cả replica khi cần, sau propagation.

Không sửa production bằng file tạm không nằm Git mà không lưu patch/source identity; không copy `.env` vào serving-code. Commit mới về tài liệu không nhất thiết làm hash runtime code đổi.

### 24.3. Rollback

Giữ bản code/config và version metadata trước update. Nếu đổi code qua ConfigMap, **`kubectl rollout undo` đơn lẻ không khôi phục nội dung ConfigMap dùng cùng tên**; cần khôi phục đúng code ConfigMap tương ứng rồi restart có kiểm soát.

Checkpoint schema/state migration phải tương thích. Trả image/code về cũ không bảo đảm đọc được state đã chuyển sang định dạng mới. Trước đổi query có state cần kế hoạch riêng, dữ liệu đối chiếu và đường rollback; không xóa checkpoint cũ để che lỗi. Không có transaction rollout chung cho tất cả Kafka/Spark/API/ES.

## 25. Dựng mới, tạm dừng và khởi động lại

Phụ lục J và K chép đầy đủ hai quy trình hiện hành vào chính file này để bàn giao một file vẫn đọc được. Các lệnh đó là **hướng dẫn**, không được thực thi chỉ vì đang đọc tài liệu. Dựng mới tạo tài nguyên có phí; nghỉ phải đúng cluster test riêng và trạng thái trước nghỉ.

### 25.1. Thứ tự dựng hệ thống mới

Billing hoạt động → project đúng → API GKE/Compute/IAM → node service account đủ quyền → GKE → context → source đúng SHA → ConfigMaps/Secrets → Kafka/HDFS/ES → topics/template → Spark master/worker → streaming/crawlers/batch/API → crawl dữ liệu → kiểm progress/output → mở web.

Project mới không tự có dữ liệu lịch sử hoặc key của project cũ. Không kỳ vọng lifecycle đủ ba kỳ ngay sau deploy. Không cần tạo lại cluster mỗi khi sửa code app.

### 25.2. Thứ tự nghỉ

Lưu trạng thái replica/suspend → suspend CronJobs → đợi active Jobs → dừng API/simulator → dừng streaming → dừng Spark/checkpoint → dừng stateful data services → node pool về 0. Giữ PVC và cluster; không gọi đây là “miễn phí hoàn toàn” vì disk/control plane vẫn có thể tính phí.

### 25.3. Thứ tự bật

Node Ready → Kafka/HDFS/ES → kiểm HDFS blocks/safe mode/disk → checkpoint/Spark → streaming → API/simulator → khôi phục lịch **đúng trạng thái đã lưu**, kể cả geo vốn suspend → tiến độ dữ liệu → web.

Không bootstrap lại hoặc reset dữ liệu chỉ vì bật máy sau giờ nghỉ. Không lấy `replicas=3` áp cho mọi Deployment; NameNode/speed/master/checkpoint chỉ một, API hai theo cấu hình hiện tại.

## 26. Troubleshooting

| Hiện tượng | Kiểm tra trước | Hướng xử lý đúng phạm vi |
|---|---|---|
| Browser không mở localhost | Lệnh forward có chạy trên đúng máy không, port đang dùng | Chạy forward đúng máy, giữ terminal, dùng đúng port/Cloud Shell Preview |
| `Failed to fetch` | Network response, forward còn sống, API pod restart | Phân biệt mất đường nối/timeout/OOM, không chỉ reload vô hạn |
| `connection refused` trong pod namespace | Container có lắng nghe 8000, pod lastState/logs | Đợi API Ready, xem lỗi startup/OOM; Service port 80 target 8000 không phải lỗi tự thân |
| Exit 137 / OOMKilled | `describe pod`, `logs --previous`, limits, memory usage | Giảm working set/concurrency, đúng full API RAM; không chỉ mở port lại |
| 422 ba insight | Query/date validation, raw cap, malformed data | Đọc detail; chọn cửa sổ hẹp/materialized view/retention có scope. Không xóa mọi raw chỉ để pass |
| 503 ES | Cluster health, DNS, Ready endpoints | Khôi phục dependency; không fallback archive che dữ liệu cũ |
| Report AI 503 | Secret reference, key được backend nhận, upstream status | Cấu hình key riêng đúng; không in giá trị ra log |
| Report AI 429 | Local UTC quota hoặc upstream rate limit | Chờ/đánh giá quota; không tăng hàng loạt hoặc đổi key để lách |
| Playlist có ít/không kết quả | Job, source links, đúng ngày/window/type | Phân biệt chưa crawl được với logic strict cũ; UI hiện đã dùng membership |
| Nước không có trên bản đồ | Market support, completeness, source period, date | Không tô màu/gán số giả; xem provider partial errors |
| 0 kỳ nhưng nhiều quan sát | `source_period` có null không | Crawl lại cùng kỳ không giải quyết thiếu kỳ công bố |
| HDFS safe mode | Disk NameNode, LiveDataNodes, missing blocks, log | Sửa nguyên nhân/checkpoint; không force leave để bỏ điều kiện an toàn |
| Spark thiếu changelog/state | Driver exception, checkpoint path/schema, previous source | Khôi phục tương thích và kiểm full state consumption; không xóa cả checkpoint |
| Pod Pending | Events, node RAM/CPU, PVC zone/Bound | Giảm phạm vi hoặc sửa scheduling; không tự tăng máy có phí |
| ImagePull/Pip/Ivy fail | Registry/network/DNS/version | Không kết luận business logic fail chỉ từ lỗi môi trường |
| Job Completed nhưng source thiếu | Log `PARTIAL SUCCESS`, provider counts | Chính sách partial cho phép điều này; bật strict có chủ đích nếu cần monitor |
| Web vẫn bản cũ sau pull | CMap hashes, pod start, rollout, browser cache | Update source đúng checkout lên CMap, verify từng replica |
| Rollout undo vẫn code mới | ConfigMap cùng tên chưa rollback | Khôi phục code ConfigMap đúng version rồi rollout |

Lệnh điều tra mẫu, thay đúng pod cần xem:

```bash
kubectl -n music describe pod TEN_POD
kubectl -n music logs TEN_POD --previous --tail=100
kubectl -n music get events --sort-by=.lastTimestamp
kubectl -n music get endpoints music-api
kubectl -n music exec hdfs-namenode-0 -- df -h /data
```

Các lệnh trên không thay dữ liệu. Phân biệt `kubectl logs deployment/...` có thể chọn một pod, không chứng minh mọi replica/shard cùng trạng thái.

## 27. Kiểm thử và bằng chứng

### 27.1. Cấu trúc test

| Nhóm | Kiểm gì | Không được suy quá mức |
|---|---|---|
| `tests/test_*.py` | Insight, crawler, normalization, deployment/checkpoint/UI refresh/report | Unit pass không chứng minh GKE E2E |
| `tests/adversarial/` | Boundary, malformed schema, API faults, properties, concurrency, memory/security | Mock fault không chứng minh broker thật phục hồi |
| `tests/qa_phase1/` | DOM với browser, archive, report storage, credential logging, oracles | DOM fixture không phải dữ liệu cloud thật |
| `tests/cloud/` | Owned stack E2E, readonly, storage/recovery, public feed opt-in | BLOCKED/SKIP không phải PASS |

Các tài liệu matrix/design nằm trong `tests/`. Pytest markers định nghĩa cloud, e2e, integration, reliability, performance, destructive và các marker QA. Cloud mặc định opt-out.

### 27.2. Lượt regression đã chạy trước khi viết

Trên bộ code/cleanup hiện hành, lượt suite trước khi push có **542 collected: 493 PASS, 49 SKIP, 0 FAIL**, thời gian khoảng **43,23 giây**. JUnit cục bộ `qa_artifacts/pre-push-full.xml`. Đây là lượt offline/regression với dependency fixture phù hợp; không phải 493 cloud E2E đều pass.

Tài liệu này không tự chạy lại toàn bộ cloud reliability/load tests, không inject fault, không tạo test namespace mới. Các thay đổi lúc soạn là tài liệu và xóa ba asset cũ đã được yêu cầu; endpoint/assets được kiểm trực tiếp.

### 27.3. Bằng chứng OOM fix trước đó

Trước sửa có API pod OOMKilled exit 137 ở limit 1GiB. Sau serialize insight + giảm bản sao snapshot JSON, hai requests countries/lifecycle cùng một pod trả 200; countries khoảng 38,406 giây, lifecycle 80,313 giây gồm thời gian đợi; cgroup peak **673.710.080 bytes ≈ 642,5MiB / 1GiB**, không tăng restart trong khoảng quan sát 80 giây. Không gọi model trong phép thử này.

Local fixture allocation giảm khoảng 35.375.482 xuống 17.976.875 bytes với output tương đương; đây là Python allocation fixture, không phải RSS cloud hay benchmark throughput.

### 27.4. Bằng chứng checkpoint / HDFS trước đó

Đã quan sát recommendation và raw ingest commit IDs tăng qua restart/source fix trong các khoảng kiểm tra giới hạn; HDFS phục hồi disk metadata sau checkpoint thủ công được cho phép và có checkpoint service lâu dài. Những receipt đó thuộc thư mục `test_reports/cloud_power/` và `test_reports/cloud_fixes/` cục bộ, không được commit làm tài liệu runtime public.

Không suy kết luận no-data-loss/exactly-once mọi tình huống chỉ từ batch ID hoặc tổng counts. Cần cùng event IDs, Kafka coordinates, document IDs, checkpoint state và equivalence theo pipeline được chọn.

### 27.5. Cách chạy lại

```bash
python -m pip install -r requirements-dev.txt
python -m pytest tests -q
python -m compileall -q serving crawler spark
find scripts -name '*.sh' -exec bash -n {} \;
```

Coverage khi cần:

```bash
python -m pytest tests --cov=serving --cov=crawler --cov=shared --cov-branch --cov-report=term-missing --cov-report=html
```

Đây là lệnh đo, không phải một tỷ lệ coverage đã đo ở mốc viết tài liệu. Module Spark chạy top-level cần môi trường riêng; chỉ lấy coverage Python module được thực thi.

Runner cloud có `local`, `gke-readonly`, `gke-e2e`, `gke-reliability`, `gke-performance`, `gke-all`. Yêu cầu scope đúng project/context, run ID duy nhất, namespace/state tách biệt và quyền được xác nhận. `gke-performance` hiện **BLOCKED trước khi tạo tài nguyên** vì CP-001/CP-002 mới là thiết kế, chưa có executable bounded load/soak scenarios; không ghi performance PASS giả.

### 27.6. CI

`.github/workflows/validate.yml`: push/PR → Ubuntu, Python 3.12 → cài requirements-dev → pytest tests → compileall serving/crawler/spark → Bash syntax scripts. Không tự deploy cloud, không tự gọi model thật, không chứng minh GKE runtime config khớp Git. Không có bước build ứng dụng thành immutable image hoặc promotion tự động production.

## 28. An toàn, chi phí và giới hạn

### 28.1. Những gì đã có

Input bounds/date/country validation, strict report schema, finite JSON, some raw quarantine metadata, stable document IDs, source separation, probes, API PDB/HPA, persistent volumes, worker memory accounting, state checkpoint và test scope guards. Frontend text/link safety có regression DOM.

### 28.2. Những gì chưa thể gọi là production-ready

- Không có đăng nhập/phân quyền ứng dụng, quota người dùng tập trung, TLS ingress riêng hoặc WAF trong bộ manifest mặc định.
- Kafka plaintext, ES security off, HDFS permissions off theo cấu hình demo; không mở các cổng dữ liệu này ra Internet.
- Namespace riêng chưa cách ly đủ nếu topics/indices/HDFS vẫn chung. Không có bộ NetworkPolicy/Workload Identity least-privilege hoàn chỉnh cho toàn stack trong manifests hiện tại.
- Một NameNode và một zone; replication không thay backup/restore đã diễn tập ngoài cluster.
- Raw insight còn tính trong API, cap 200.000, cold requests có thể mất hàng chục giây; không có SLA được xác nhận.
- Cache/quota AI theo pod và emptyDir, không bền qua thay pod; output model có sai sót/ngữ nghĩa chưa benchmark toàn diện.
- Countries khác nguồn/ngày/quần thể; entity heuristics có false merge; source web có thể đổi cấu trúc hoặc hạn chế truy cập.
- Truy vấn legacy/backend có schema/error/pagination giới hạn khác tab mới; không giả mọi endpoint đều cùng bảo đảm.
- Không có bảo đảm exactly-once xuyên Kafka → các query độc lập → HDFS → ES → API; replay có phạm vi dedup cụ thể.
- Dữ liệu ES/HDFS tăng theo lịch; chưa có retention/materialization/monitoring-alerting tổng thể hoàn chỉnh.
- Có node và driver gần giới hạn RAM trong snapshot. HPA CPU không tự chữa memory pressure ở node và không bảo đảm đủ capacity để scale.
- Các tag image/dependency tải lúc startup làm tính tái lập phụ thuộc registry; cần pin/đóng gói tốt hơn cho môi trường vận hành nghiêm túc.

### 28.3. Chi phí

Nguồn chi phí gồm node VM, boot disks, PVC disks, GKE/control plane theo gói, network/egress/logging và OpenAI theo tài khoản API riêng. Không đưa giá USD/giờ cố định trong tài liệu vì billing/region/chính sách có thể đổi. Không hiểu credit GCP thanh toán luôn API OpenAI.

Đóng laptop/port-forward/browser không dừng VM. Node pool về 0 giảm compute worker nhưng volume và một số phí cluster vẫn còn. Không xóa PVC để tiết kiệm khi chỉ muốn nghỉ; việc đó có thể mất dữ liệu. Budget dạng chỉ cảnh báo không tự chặn chi tiêu; không nhầm với các cơ chế spend cap riêng có phạm vi áp dụng cụ thể. [Tài liệu budget và cảnh báo Google Cloud](https://docs.cloud.google.com/billing/docs/how-to/budgets).

### 28.4. Mức độ hoàn thành nên trình bày

Hệ thống demo đã triển khai nhiều thành phần thật, có dữ liệu crawl và các tính năng đang phục vụ; có bằng chứng khôi phục/sửa lỗi cụ thể và suite đối kháng. Những số liệu thử nghiệm giới hạn chứng minh đường đã kiểm tra, không chứng minh mọi nguồn, mọi tải, mọi sự cố đều đúng. Tài liệu phân biệt phần đã triển khai với hướng phát triển thay vì mô tả thiết kế tương lai như hiện trạng.

## 29. Offline, khảo sát và tài liệu tham chiếu

### 29.1. Nhánh offline còn giữ

`run_all.py` lần lượt gọi `crawlers/` để ghi `output/`, sinh events offline, rồi `pipeline/entity_resolution.py` và `pipeline/province_interest.py`. Orchestrator có thể cảnh báo lỗi một bước và tiếp tục; không dùng summary cuối làm chứng nhận mọi nguồn thành công.

Offline canonical dựa title/primary artist, ID `trk_` SHA rút gọn, giữ platform IDs/genres/aliases/ranks; bỏ synthetic records khi resolve theo rule hiện hành. Province interest offline có bộ 12 địa phương và công thức riêng `0,50*Trends + 0,15*comments + 0,35*events`, các normalization/clamp khác Spark 34 tỉnh. **Không phải công thức tỉnh cloud và không phải bản đồ quốc gia UI mới.**

Một số offline crawlers có hàm fallback sample/simulation. Dữ liệu có provenance/synthetic phải được phân biệt; không lấy output mẫu để tuyên bố vừa crawl live. `crawlers/spotify_recent.py` là công cụ riêng, không cho phép crawl lịch sử private tùy ý của mọi tài khoản.

`input/` và `output/` có các file mẫu đã được Git theo dõi; khác `out/` raw archive của công cụ cloud/debug thường không commit. Inventory cuối tài liệu liệt kê chính xác file được theo dõi tại mốc source.

### 29.2. Local tools

| Tool | Tác dụng | Lưu ý |
|---|---|---|
| `local/inspect_crawl.py` | Thống kê JSONL chart/playlist/comment/Trends | Không cần Spark/Kafka |
| `local/replay_jsonl.py` | Gửi lại envelope JSONL vào Kafka, có rate option | Có ghi dữ liệu, offset mới; không chạy vào topic chung khi thử |
| `local/seed_lake.py` | Seed lake local từ JSONL | Không dùng như bootstrap GKE production |
| `local/load_es_out.py` | Import JSON output Spark local vào ES | Có ghi ES, cần target test rõ |
| `scripts/import-insight-archive.py` | Import archive vào raw insight riêng | Không ghi đè VN score indices; vẫn cần scope và đối chiếu IDs |

### 29.3. Khảo sát nguồn mở rộng

Các file `crawler/survey_*.py`, scripts crawl-country-feasibility/additional/platform-survey và các parser KKBOX/RIAS hỗ trợ bounded capture HTTP/metadata, lưu bằng chứng và normalize offline. Có probes châu Á/châu Âu/Mỹ, public chart/feed/counter/comments/releases. Có source không truy cập được hoặc chỉ có metadata, không phát event stream.

Sự tồn tại của parser hay sample không có nghĩa đã kết nối vào CronJob, raw schema, source period, completeness và API. Từ “realtime” trong tên audit không chứng minh đó là luồng user events thời gian thực; một số chỉ polling chart công khai. Danh sách module/hàm đầy đủ ở phụ lục H.

### 29.4. Tài liệu nào dùng để bàn giao

- README, PROJECT_PLAN, docs 02/03/04/09/15/16/17: mô tả hiện hành với phạm vi ghi rõ.
- Docs 01/05/06/07: đặc tả gốc/schema tham chiếu/dataset lịch sử/ý tưởng, đã có cảnh báo đầu file; không dùng danh sách ý tưởng làm bằng chứng feature đang hoạt động.
- `test_reports/`, `qa_artifacts/`, handover ZIP, backups: bằng chứng cục bộ, thường ignored; không mặc định người clone repo lấy được.
- Có nhiều file lịch sử dưới `tmp/` **đã tracked từ trước**. `.gitignore` mới không tự untrack chúng. Chúng không được đóng gói vào ConfigMap runtime và không phải source deploy hiện hành. Không hướng dẫn đồng đội dùng checkout main cũ ở tmp thay cho root dev.
- Manifest optional Kibana và profile full ES là các lựa chọn, không apply đồng thời cả hai cấu hình ES base/full như hai cluster độc lập.

## 30. Checklist bàn giao

Người nhận cần nắm các mục sau trước khi tự vận hành:

- [ ] Biết đang dùng project/cluster/context/namespace nào và đâu là môi trường test riêng.
- [ ] Có quyền truy cập hợp lệ, không dùng key/service account JSON người khác gửi qua chat.
- [ ] Ghi branch/SHA và hiểu code Git khác code đang mount/process đang chạy.
- [ ] Biết bốn màn hình hiện hành và cách đọc rank/kỳ/quan sát/membership/score/mẫu comment.
- [ ] Biết nguồn nào là crawl thật, nguồn nào là mô phỏng hoặc khảo sát chưa tích hợp.
- [ ] Biết mở port-forward/Preview và phân biệt ngắt web với dừng VM.
- [ ] Kiểm Ready/PVC/ES/HDFS/progress thay vì chỉ nhìn một HTTP 200.
- [ ] Biết update-code khác full deploy, rollback ConfigMap khác rollout undo.
- [ ] Không xóa checkpoint/PVC/index/topic chung để chữa lỗi nhanh.
- [ ] Có bản sao lịch sử/cấu hình cần giữ và kế hoạch phục hồi phù hợp phạm vi demo.
- [ ] Secret OpenAI chỉ backend tham chiếu; hiểu quota/cache theo pod và chi phí API riêng.
- [ ] Khi nghỉ có snapshot trạng thái và khôi phục đúng lịch vốn suspend.
- [ ] Khi test cloud dùng run ID/state riêng, có timeout và cleanup theo ownership.
- [ ] Nêu giới hạn quan sát và các phần chưa đo, không kết luận production-ready từ suite pass.

Phần tiếp theo là phụ lục được đối chiếu tự động từ source/manifests và snapshot công khai đã lọc bí mật. Các inventory là mốc tra cứu, không thay review logic khi code thay đổi sau SHA đã ghi.


## Phụ lục A — Toàn bộ route khai báo trong FastAPI

Danh sách sau được lấy từ decorators và function signatures trong source ở SHA đã ghi. `Query(...)`/`Field(...)` thể hiện validation; không có response_model đầy đủ cho mọi route. OpenAPI của process đang chạy là điểm đối chiếu tiếp theo.

| Method / path | Hàm và dòng | Tham số source | Output / vai trò |
| --- | --- | --- | --- |
| `GET /api/health` | `health` L115 | `` | Readiness theo backend; ES green/yellow hoặc archive. Không kiểm đủ mọi pipeline. |
| `GET /api/live` | `live` L132 | `` | Process còn phản hồi, không gọi ES. |
| `GET /api/meta` | `meta` L137 | `` | Metadata batch_views/batch_similarity và KPI; cache 10 giây. |
| `GET /api/provinces` | `provinces` L168 | `minutes: int=Query(15, ge=1, le=1440)` | Metadata 34 tỉnh cùng thống kê batch/realtime; cửa sổ phút. |
| `GET /api/trending` | `trending` L193 | `province: str, limit: int=Query(20, ge=1, le=50), mode: str='merged', rt_minutes: int=Query(60, ge=1, le=1440)` | Xu hướng một tỉnh, merged/batch/realtime; mode string không phải enum validation đầy đủ. |
| `GET /api/mentions` | `mentions` L267 | `province: str, limit: int=Query(12, ge=1, le=50)` | Bình luận nhắc tỉnh từ typed realtime view. |
| `GET /api/national` | `national` L277 | `limit: int=Query(50, ge=1, le=200)` | Catalog có national_score, không phải kết quả map quốc gia. |
| `GET /api/charts` | `charts` L286 | `` | Danh sách chart hiện có trong typed realtime index. |
| `GET /api/charts/{chart_id}` | `chart` L296 | `chart_id: str, limit: int=Query(50, ge=1, le=200)` | Rows chart đã lưu theo ID; phạm vi dữ liệu xem implementation. |
| `GET /api/analytics/{name}` | `analytics` L308 | `name: str, province: Optional[str]=None, scope: Optional[str]=None, chart_id: Optional[str]=None, size: int=Query(2000, ge=1, le=5000)` | Allowlist genre-province/hourly/platform-overlap/artists/rising/chart-history/province-summary/signal-agreement. |
| `GET /api/realtime/timeline` | `timeline` L321 | `minutes: int=Query(60, ge=1, le=1440)` | Counts play/skip/like mỗi phút; không phải thời lượng nhạc thật. |
| `GET /api/realtime/streaming` | `streaming` L335 | `minutes: int=Query(30, ge=1, le=720)` | Metrics mới nhất và tối đa 2.000 history docs trong cửa sổ. |
| `GET /api/recommend/{user_id}` | `recommend` L346 | `user_id: str, province: Optional[str]=None` | Recommendation document hoặc cold-start trending theo tỉnh. |
| `GET /api/users` | `users` L362 | `province: Optional[str]=None, limit: int=Query(30, ge=1, le=200)` | Các users có recommendation; giới hạn và filter tỉnh optional. |
| `GET /api/search` | `search_tracks` L370 | `q: str, limit: int=Query(20, ge=1, le=50)` | Normalize q, wildcard search_text trong catalog; rỗng → items rỗng. |
| `GET /api/similar/{track_key}` | `similar` L382 | `track_key: str` | Neighbors từ music-item-sim hoặc neighbors rỗng. |
| `GET /` | `index` L392 | `` | Trả insights.html; không phải index.html cũ. |
| `GET /api/insights/{feature}` | `insight_api` L415 | `feature: str, days: int=Query(30, ge=1, le=365), as_of: Optional[str]=None, countries: str='', chart_date: Optional[str]=None, top_n: int=Query(50, ge=1, le=200), track: Optional[str]=None, genre: Optional[str]=None` | Chỉ lifecycle/playlists/countries. Đọc raw, phân tích, thêm data metadata. |
| `GET /api/comments/tracks` | `comment_tracks` L527 | `days: int=Query(7, ge=1, le=365), as_of: Optional[date]=None, sort: Literal['recent', 'popular', 'all']='all'` | Danh sách key/title bài có comments, trả as_of thực tế selector. |
| `POST /api/comments/report` | `comment_report` L545 | `request: CommentRequest` | Report có sample_size/keywords/topics/model/song/prompt_version/evidence; có thể gọi OpenAI và tính phí. |

Các route tự sinh FastAPI: `/docs`, `/redoc`, `/openapi.json`; mount static: `/static/...`. Không có route ghi listening event `/api/listen`, không có `/legacy`. Static filenames cũ đã được kiểm 404 trên cả hai replica sau cleanup.

**Tham số tương thích không còn quyết định kết quả UI mới:** `chart_date` và `top_n` vẫn được nhận/validate ở insight endpoint nhưng `country_winners` không dùng chúng; `genre` không được `playlist_ranking` dùng; `track` chỉ lọc lifecycle. `countries` vẫn có thể lọc output nếu gọi API trực tiếp, nhưng UI bản đồ không có selector này. Không mô tả một tham số là bộ lọc hoạt động chỉ vì còn xuất hiện trong OpenAPI.

Ví dụ request (đổi ngày theo dữ liệu thật, không tự sinh dữ liệu):

```http
GET /api/insights/lifecycle?days=7&as_of=2026-11-10
GET /api/insights/playlists?days=30&as_of=2026-11-10
GET /api/insights/countries?days=7&as_of=2026-11-10
GET /api/comments/tracks?days=7&as_of=2026-11-10&sort=all
POST /api/comments/report
Content-Type: application/json

{"track":"DIEN_TRACK_KEY_CO_THAT","as_of":"2026-11-10","days":7,"sort":"all","limit":20}
```

## Phụ lục B — Schema Spark thực thi

Được đọc bằng AST từ `spark/jobs_common.py`, không import Spark hoặc khởi động query. Tất cả StructField dưới đây dùng nullable mặc định true nếu source không ghi khác. Các metadata mở rộng giữ trong raw string được giải thích ở mục 10.

### B.1. `TRACK_FIELDS`

| Field | Spark type |
| --- | --- |
| track_key | string |
| title | string |
| raw_title | string |
| artists | array<string> |
| source | string |
| platform_id | string |
| url | string |
| thumbnail | string |
| duration_s | integer |
| genres | array<string> |
| release_date | string |
| album | string |

### B.2. `CHART_SCHEMA`

| Field | Spark type |
| --- | --- |
| record_type | string |
| chart_id | string |
| chart_scope | string |
| snapshot_id | string |
| crawled_ms | long / epoch-ms tùy field |
| rank | integer |
| chart_size | integer |
| previous_rank | integer |
| metric_name | string |
| metric_value | double |
| total_plays | long / epoch-ms tùy field |
| total_likes | long / epoch-ms tùy field |
| track_key | string |
| title | string |
| raw_title | string |
| artists | array<string> |
| source | string |
| platform_id | string |
| url | string |
| thumbnail | string |
| duration_s | integer |
| genres | array<string> |
| release_date | string |
| album | string |

### B.3. `PLAYLIST_SCHEMA`

| Field | Spark type |
| --- | --- |
| record_type | string |
| playlist_id | string |
| playlist_name | string |
| genre_hint | string |
| snapshot_id | string |
| crawled_ms | long / epoch-ms tùy field |
| position | integer |
| track_key | string |
| title | string |
| raw_title | string |
| artists | array<string> |
| source | string |
| platform_id | string |
| url | string |
| thumbnail | string |
| duration_s | integer |
| genres | array<string> |
| release_date | string |
| album | string |

### B.4. `COMMENT_SCHEMA`

| Field | Spark type |
| --- | --- |
| record_type | string |
| source | string |
| video_id | string |
| crawled_ms | long / epoch-ms tùy field |
| track_key | string |
| title | string |
| artists | array<string> |
| comment_sort | string |
| comment_id | string |
| text | string |
| like_count | long / epoch-ms tùy field |
| published_ms | long / epoch-ms tùy field |
| is_reply | boolean |
| author_hash | string |

### B.5. `TRENDS_SCHEMA`

| Field | Spark type |
| --- | --- |
| record_type | string |
| source | string |
| snapshot_id | string |
| crawled_ms | long / epoch-ms tùy field |
| timeframe | string |
| property | string |
| group_id | integer |
| anchor_key | string |
| anchor_query | string |
| track_key | string |
| title | string |
| artists | array<string> |
| query | string |
| geo_code | string |
| geo_name | string |
| share | integer |
| has_data | boolean |
| anchor_share | integer |
| anchor_has_data | boolean |
| is_anchor | boolean |

### B.6. `EVENT_SCHEMA`

| Field | Spark type |
| --- | --- |
| event_id | string |
| user_id | string |
| province_code | string |
| track_key | string |
| title | string |
| artists | array<string> |
| genre | string |
| duration_ms | long / epoch-ms tùy field |
| source | string |
| action | string |
| listen_ms | long / epoch-ms tùy field |
| ts_ms | long / epoch-ms tùy field |

Bảng raw Parquet không parse theo các schema này: `topic:string`, `key:string`, `value:string`, `kafka_ts:timestamp`, `partition:integer`, `offset:long`, `dt:string` (partition columns topic/dt). Các `read_raw` typed trả thêm kafka_ts/dt; không tự giữ mọi unknown fields thành typed columns.

## Phụ lục C — Biến môi trường và cấu hình

### C.1. ConfigMap `music-env` live

Đây là giá trị không bí mật đã đọc. Áp base YAML có thể đưa một số giá trị về defaults khác full; các env ghi trực tiếp trong pod có thể override envFrom.

| Tên | Giá trị live |
| --- | --- |
| `BATCH_CORES_MAX` | `1` |
| `DATA_BASE` | `hdfs://hdfs-namenode.music.svc.cluster.local:8020` |
| `ES_NODES` | `elasticsearch.music.svc.cluster.local` |
| `ES_PORT` | `9200` |
| `ES_REPLICAS` | `1` |
| `ES_URL` | `http://elasticsearch.music.svc.cluster.local:9200` |
| `EXECUTOR_MEMORY` | `512m` |
| `HDFS_REPLICATION` | `3` |
| `KAFKA_BOOTSTRAP` | `kafka-0.kafka-headless.music.svc.cluster.local:9092,kafka-1.kafka-headless.music.svc.cluster.local:9092,kafka-2.kafka-headless.music.svc.cluster.local:9092` |
| `PIP_DISABLE_PIP_VERSION_CHECK` | `1` |
| `PYTHONUNBUFFERED` | `1` |
| `ROCKSDB_MEMORY_MB` | `64` |
| `SPARK_MASTER` | `spark://spark-master.music.svc.cluster.local:7077` |
| `SPARK_PACKAGES` | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9,org.elasticsearch:elasticsearch-spark-30_2.12:8.19.13` |
| `SPEED_CORES_MAX` | `2` |
| `STATE_STORE` | `rocksdb` |
| `TZ` | `Asia/Ho_Chi_Minh` |
| `TZ_NAME` | `Asia/Ho_Chi_Minh` |

### C.2. Tên env được source thực sự đọc

Liệt kê static `os.getenv`, `os.environ.get`, `setting` ở các module runtime/offline (không include biến chỉ có trong tests). Default bên dưới là biểu thức source, không phải giá trị Secret hoặc bảo đảm mọi process đang dùng default đó. Tên chứa key/token/password/secret được ẩn default. Env được truy cập gián tiếp hoặc qua thư viện nằm ngoài inventory tĩnh này.

| Env | Default / biểu thức | Nơi đọc |
| --- | --- | --- |
| `APPLE_COUNTRY` | 'vn' | crawler/src_apple.py:14 |
| `APPLE_MUSIC_DEVELOPER_TOKEN` | [omitted] | crawlers/apple_music_charts.py:65 |
| `AUTHOR_SALT` | 'vn-music-pulse' | crawler/src_youtube.py:30 |
| `CHARTS_TRIGGER` | '30 seconds' | spark/speed_layer.py:175 |
| `CHECKPOINT_PATH` | (không default trong lời gọi) | spark/jobs_common.py:25 |
| `COMMENT_DAILY_LIMIT` | '2000' | serving/comment_topics.py:195 |
| `COMMENT_REPORT_DB` | str(ROOT / 'out/comment-reports.sqlite') | serving/comment_topics.py:211 |
| `COUNTRY_CHART_LIMIT` | '20' | crawler/src_apple.py:18 |
| `COUNTRY_CHART_LIMIT` | '20' | crawler/src_country_public.py:17 |
| `COUNTRY_CHART_LIMIT` | '20' | crawler/src_spotify.py:148 |
| `COUNTRY_FAILURE_LIMIT` | '3' | crawler/common.py:266 |
| `COUNTRY_MARKETS` | default_markets | crawler/common.py:248 |
| `DATA_BASE` | (không default trong lời gọi) | spark/jobs_common.py:22 |
| `ES_NODES` | '' | spark/jobs_common.py:20 |
| `ES_PORT` | '9200' | spark/jobs_common.py:21 |
| `ES_REPLICAS` | '0' | serving/es_setup.py:13 |
| `ES_SHARDS` | '1' | serving/es_setup.py:14 |
| `ES_URL` | 'http://localhost:9200' | crawler/simulator.py:33 |
| `ES_URL` | (không default trong lời gọi) | crawler/src_trends.py:86 |
| `ES_URL` | 'http://localhost:9200' | local/load_es_out.py:41 |
| `ES_URL` | 'http://localhost:9200' | serving/api.py:45 |
| `ES_URL` | 'http://localhost:9200' | serving/es_setup.py:12 |
| `EVENT_DAYS` | '7' | spark/batch_views.py:43 |
| `FAIL_ON_PARTIAL` | 'false' | crawler/run_crawler.py:105 |
| `HDFS_URL` | (không default trong lời gọi) | spark/jobs_common.py:22 |
| `HOSTNAME` | socket.gethostname() | crawler/simulator.py:194 |
| `INGEST_TRIGGER` | '1 minute' | spark/speed_layer.py:106 |
| `INSIGHT_BACKEND` | 'archive' | serving/api.py:107 |
| `INSIGHT_DATA_DIR` | (không default trong lời gọi) | serving/comment_topics.py:82 |
| `INSIGHT_DATA_DIR` | (không default trong lời gọi) | serving/insights.py:70 |
| `JOB_COMPLETION_INDEX` | '0' | crawler/run_crawler.py:71 |
| `JSONL_DIR` | './out' | crawler/common.py:170 |
| `JSONL_DIR` | './out' | crawler/run_crawler.py:69 |
| `JSONL_DIR` | './out' | crawler/simulator.py:202 |
| `KAFKA_BOOTSTRAP` | 'localhost:9092' | crawler/common.py:168 |
| `KAFKA_BOOTSTRAP` | '' | crawler/simulator.py:212 |
| `KAFKA_BOOTSTRAP` | 'localhost:9092' | spark/jobs_common.py:19 |
| `KWORB_COUNTRY` | 'vn' | crawler/src_spotify.py:102 |
| `LOCAL_ES_OUT` | '/tmp/music/es_out' | spark/jobs_common.py:26 |
| `LOG_LEVEL` | 'INFO' | crawler/common.py:62 |
| `MENTIONS_TRIGGER` | '30 seconds' | spark/speed_layer.py:160 |
| `MERGE_WEIGHTS` | '0.6,0.3,0.1' | serving/api.py:48 |
| `MIN_MENTION_AUTHORS` | '3' | spark/batch_views.py:39 |
| `MIN_PLAYS` | '20' | spark/batch_views.py:40 |
| `MIN_TREND_TRACKS` | '3' | spark/batch_views.py:38 |
| `OPENAI_API_KEY` | [omitted] | serving/comment_topics.py:218 |
| `OPENAI_MODEL` | 'gpt-4o-mini' | serving/comment_topics.py:205 |
| `PLAYS_CHECKPOINT_PATH` | (không default trong lời gọi) | spark/speed_layer.py:126 |
| `PLAYS_TRIGGER` | '10 seconds' | spark/speed_layer.py:127 |
| `PROGRESS_EVERY_SEC` | '30' | spark/speed_layer.py:300 |
| `RECOMMEND_CHECKPOINT_PATH` | (không default trong lời gọi) | spark/speed_layer.py:275 |
| `RECO_SIZE` | '20' | spark/speed_layer.py:178 |
| `RECO_SLIDE` | '5 minutes' | spark/speed_layer.py:270 |
| `RECO_TREND_WEIGHT` | '0.35' | spark/speed_layer.py:179 |
| `RECO_TRIGGER` | '5 seconds' | spark/speed_layer.py:276 |
| `RECO_WINDOW` | '30 minutes' | spark/speed_layer.py:270 |
| `ROCKSDB_MEMORY_MB` | '64' | spark/jobs_common.py:91 |
| `SHARD_COUNT` | '1' | crawler/run_crawler.py:72 |
| `SIM_ARTIST_BONUS` | '0.15' | spark/batch_similarity.py:24 |
| `SIM_DIURNAL` | 'false' | crawler/simulator.py:252 |
| `SIM_EVENTS_PER_SEC` | '5' | crawler/simulator.py:204 |
| `SIM_MAX_BASKET` | '40' | spark/batch_similarity.py:22 |
| `SIM_MIN_SUPPORT` | '2' | spark/batch_similarity.py:25 |
| `SIM_SESSION_DAYS` | '14' | spark/batch_similarity.py:23 |
| `SIM_SHRINK` | '3' | spark/batch_similarity.py:26 |
| `SIM_TOP_K` | '30' | spark/batch_similarity.py:21 |
| `SIM_USERS` | '300' | crawler/simulator.py:203 |
| `SINCE_HOURS` | '0' | crawler/run_crawler.py:73 |
| `SINK` | 'kafka' | crawler/run_crawler.py:68 |
| `SINK` | 'kafka' | crawler/simulator.py:201 |
| `SMOOTH_ALPHA` | '10' | spark/batch_views.py:36 |
| `SMOOTH_BETA` | '30' | spark/batch_views.py:37 |
| `SPARK_LOG_LEVEL` | 'WARN' | spark/jobs_common.py:97 |
| `SPEED_QUERIES` | 'ingest,plays,mentions,comments,charts,recommend' | spark/speed_layer.py:24 |
| `SPOTIFY_ACCESS_TOKEN` | [omitted] | crawlers/spotify_recent.py:13 |
| `SPOTIFY_EXTRA_PLAYLISTS` | '' | crawler/src_spotify.py:33 |
| `STARTING_OFFSETS` | 'earliest' | spark/speed_layer.py:25 |
| `STATE_STORE` | '' | spark/jobs_common.py:86 |
| `STATIC_DIR` | os.path.join(HERE, 'static') | serving/api.py:46 |
| `TOPIC_CHARTS` | 'music.charts' | crawler/common.py:20 |
| `TOPIC_CHARTS` | 'music.charts' | spark/jobs_common.py:30 |
| `TOPIC_COMMENTS` | 'music.comments' | crawler/common.py:22 |
| `TOPIC_COMMENTS` | 'music.comments' | spark/jobs_common.py:32 |
| `TOPIC_EVENTS` | 'music.events' | crawler/common.py:23 |
| `TOPIC_EVENTS` | 'music.events' | spark/jobs_common.py:33 |
| `TOPIC_PLAYLISTS` | 'music.playlists' | crawler/common.py:21 |
| `TOPIC_PLAYLISTS` | 'music.playlists' | spark/jobs_common.py:31 |
| `TOPIC_TRENDS` | 'music.trends' | crawler/common.py:24 |
| `TOPIC_TRENDS` | 'music.trends' | spark/jobs_common.py:34 |
| `TRENDING_TOP_N` | '50' | spark/batch_views.py:42 |
| `TRENDS_MAX_AGE_DAYS` | '3' | spark/batch_views.py:41 |
| `TRENDS_PROPERTY` | 'youtube' | crawler/src_trends.py:31 |
| `TRENDS_SLEEP_SEC` | '45' | crawler/src_trends.py:29 |
| `TRENDS_TIMEFRAME` | 'now 7-d' | crawler/src_trends.py:30 |
| `TRENDS_TOP_N` | '40' | crawler/src_trends.py:28 |
| `TZ_NAME` | 'Asia/Ho_Chi_Minh' | spark/jobs_common.py:85 |
| `VIEW_TTL_SEC` | '300' | spark/speed_layer.py:53 |
| `W_COMMENTS` | '0.15' | spark/batch_views.py:34 |
| `W_EVENTS` | '0.15' | spark/batch_views.py:35 |
| `W_NATIONAL` | '0.35' | spark/batch_views.py:32 |
| `W_TRENDS` | '0.35' | spark/batch_views.py:33 |
| `YOUTUBE_API_KEY` | [omitted] | crawler/src_youtube.py:190 |
| `YOUTUBE_API_KEY` | [omitted] | crawler/src_youtube.py:333 |
| `YOUTUBE_API_KEY` | [omitted] | crawler/src_youtube.py:400 |
| `YOUTUBE_API_KEY` | [omitted] | crawlers/youtube.py:62 |
| `YT_COMMENTS_PER_VIDEO` | '200' | crawler/src_youtube.py:331 |
| `YT_COMMENT_VIDEOS` | '60' | crawler/src_youtube.py:330 |
| `YT_COMMENT_ZING_EXTRA` | 'true' | crawler/src_youtube.py:347 |
| `YT_COUNTRY` | 'vn' | crawler/src_youtube.py:29 |
| `YT_GEO_RADIUS` | '60km' | crawler/src_youtube.py:407 |
| `YT_POPULAR_PER_VIDEO` | '100' | crawler/src_youtube.py:332 |
| `YT_ZING_PER_PLAYLIST` | '6' | crawler/src_youtube.py:314 |
| `YT_ZING_RT_TOP` | '30' | crawler/src_youtube.py:312 |
| `ZING_API_KEY` | [omitted] | crawler/src_zing.py:30 |
| `ZING_API_KEY` | [omitted] | crawlers/zing_chart_unofficial.py:7 |
| `ZING_SECRET_KEY` | [omitted] | crawler/src_zing.py:31 |
| `ZING_SECRET_KEY` | [omitted] | crawlers/zing_chart_unofficial.py:8 |
| `ZING_SONG_INFO_LIMIT` | '160' | crawler/src_zing.py:90 |
| `ZING_TOP100_LIMIT` | '40' | crawler/src_zing.py:23 |
| `ZING_VERSION` | (không default trong lời gọi) | crawler/src_zing.py:29 |
| `ZING_VERSION` | '1.6.34' | crawlers/zing_chart_unofficial.py:9 |

### C.3. Env khai báo trực tiếp trong workload

Lấy từ Deployment/StatefulSet/CronJob live. Không dump Secret. FieldRef là Downward API; secretKeyRef là tên/key tham chiếu. Các env đã không được code đọc vẫn được ghi nhận đúng là cấu hình tồn dư.

| Workload | Container | Env | Giá trị / reference |
| --- | --- | --- | --- |
| hdfs-checkpoint | checkpoint | HADOOP_HEAPSIZE_MAX | 256m |
| music-api | api | COMMENT_REPORT_DB | /var/lib/music-reports/reports.sqlite |
| music-api | api | OPENAI_API_KEY | {"secretKeyRef":{"key":"OPENAI_API_KEY","name":"music-openai","optional":true}} |
| music-api | api | OPENAI_MODEL | {"secretKeyRef":{"key":"OPENAI_MODEL","name":"music-secrets","optional":true}} |
| music-api | api | COMMENT_DAILY_LIMIT | {"secretKeyRef":{"key":"COMMENT_DAILY_LIMIT","name":"music-secrets","optional":true}} |
| music-api | api | INSIGHT_BACKEND | elasticsearch |
| music-api | api | STATIC_DIR | /static |
| music-api | api | MERGE_WEIGHTS | 0.6,0.3,0.1 |
| spark-master | master | POD_IP | {"fieldRef":{"apiVersion":"v1","fieldPath":"status.podIP"}} |
| spark-master | master | SPARK_DAEMON_MEMORY | 256m |
| spark-master | master | SPARK_MASTER_OPTS | -Dspark.deploy.recoveryMode=FILESYSTEM -Dspark.deploy.recoveryDirectory=/recovery |
| spark-worker | worker | POD_IP | {"fieldRef":{"apiVersion":"v1","fieldPath":"status.podIP"}} |
| spark-worker | worker | WORKER_MEMORY | 1g |
| spark-worker | worker | WORKER_CORES | 1 |
| spark-worker | worker | SPARK_DAEMON_MEMORY | 256m |
| spark-worker | worker | PYSPARK_PYTHON | python3 |
| spark-worker | worker | HOME | /tmp |
| spark-worker | worker | SPARK_WORKER_OPTS | -Dspark.worker.cleanup.enabled=true -Dspark.worker.cleanup.appDataTtl=3600 |
| speed-layer | driver | POD_IP | {"fieldRef":{"apiVersion":"v1","fieldPath":"status.podIP"}} |
| speed-layer | driver | DRIVER_MEMORY | 700m |
| speed-layer | driver | SPEED_QUERIES | ingest,plays,mentions,charts,recommend,comments |
| speed-layer | driver | RECOMMEND_CHECKPOINT_PATH | hdfs://hdfs-namenode.music.svc.cluster.local:8020/checkpoints/recommend-v2-full-consume |
| speed-layer | driver | INSIGHT_CHECKPOINT_PATH | hdfs://hdfs-namenode.music.svc.cluster.local:8020/checkpoints/insight-raw-indexed-v1 |
| speed-layer | driver | INSIGHT_MAX_OFFSETS | 100000 |
| speed-layer | driver | INSIGHT_TRIGGER | 10 seconds |
| elasticsearch | elasticsearch | node.name | {"fieldRef":{"apiVersion":"v1","fieldPath":"metadata.name"}} |
| elasticsearch | elasticsearch | cluster.name | music-es |
| elasticsearch | elasticsearch | discovery.seed_hosts | elasticsearch-headless.music.svc.cluster.local |
| elasticsearch | elasticsearch | cluster.initial_master_nodes | elasticsearch-0,elasticsearch-1,elasticsearch-2 |
| elasticsearch | elasticsearch | xpack.security.enabled | false |
| elasticsearch | elasticsearch | xpack.ml.enabled | false |
| elasticsearch | elasticsearch | node.store.allow_mmap | false |
| elasticsearch | elasticsearch | ES_JAVA_OPTS | -Xms1g -Xmx1g |
| hdfs-datanode | datanode | HADOOP_HEAPSIZE_MAX | 256m |
| hdfs-namenode | namenode | HADOOP_HEAPSIZE_MAX | 256m |
| kafka | kafka | CLUSTER_ID | ebbvPR7PTp6jZca7XytNdQ |
| kafka | kafka | KAFKA_PROCESS_ROLES | broker,controller |
| kafka | kafka | KAFKA_LISTENERS | PLAINTEXT://:9092,CONTROLLER://:9093 |
| kafka | kafka | KAFKA_LISTENER_SECURITY_PROTOCOL_MAP | CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT |
| kafka | kafka | KAFKA_CONTROLLER_LISTENER_NAMES | CONTROLLER |
| kafka | kafka | KAFKA_INTER_BROKER_LISTENER_NAME | PLAINTEXT |
| kafka | kafka | KAFKA_CONTROLLER_QUORUM_VOTERS | 0@kafka-0.kafka-headless.music.svc.cluster.local:9093,1@kafka-1.kafka-headless.music.svc.cluster.local:9093,2@kafka-2.kafka-headless.music.svc.cluster.local:9093 |
| kafka | kafka | KAFKA_LOG_DIRS | /var/lib/kafka/data/logs |
| kafka | kafka | KAFKA_NUM_PARTITIONS | 6 |
| kafka | kafka | KAFKA_DEFAULT_REPLICATION_FACTOR | 3 |
| kafka | kafka | KAFKA_MIN_INSYNC_REPLICAS | 2 |
| kafka | kafka | KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR | 3 |
| kafka | kafka | KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR | 3 |
| kafka | kafka | KAFKA_TRANSACTION_STATE_LOG_MIN_ISR | 2 |
| kafka | kafka | KAFKA_AUTO_CREATE_TOPICS_ENABLE | true |
| kafka | kafka | KAFKA_LOG_RETENTION_HOURS | 168 |
| kafka | kafka | KAFKA_HEAP_OPTS | -Xms256m -Xmx256m |
| listener-sim | simulator | SIM_USERS | 300 |
| listener-sim | simulator | SIM_EVENTS_PER_SEC | 5 |
| listener-sim | simulator | SIM_DIURNAL | false |
| batch-similarity | driver | POD_IP | {"fieldRef":{"apiVersion":"v1","fieldPath":"status.podIP"}} |
| batch-similarity | driver | DRIVER_MEMORY | 700m |
| batch-views | driver | POD_IP | {"fieldRef":{"apiVersion":"v1","fieldPath":"status.podIP"}} |
| batch-views | driver | DRIVER_MEMORY | 700m |
| crawl-comments | crawler | SHARD_COUNT | 3 |
| crawl-comments | crawler | SINCE_HOURS | 3 |
| crawl-comments | crawler | YT_COMMENT_VIDEOS | 60 |
| crawl-comments | crawler | YT_COMMENTS_PER_VIDEO | 200 |
| crawl-comments | crawler | YT_POPULAR_PER_VIDEO | 60 |
| crawl-countries | crawler | FAIL_ON_PARTIAL | false |
| crawl-countries | crawler | COUNTRY_CHART_LIMIT | 20 |
| crawl-countries | crawler | COUNTRY_FAILURE_LIMIT | 3 |
| crawl-trends | crawler | TRENDS_TOP_N | 40 |
| crawl-trends | crawler | TRENDS_SLEEP_SEC | 45 |
| crawl-trends | crawler | TRENDS_TIMEFRAME | now 7-d |
| crawl-trends | crawler | TRENDS_PROPERTY | youtube |

## Phụ lục D — Toàn bộ tài nguyên trong manifests

Có 46 YAML documents trong 18 file manifest ở mốc source, bao gồm ES base/full cùng tên và Kibana tùy chọn. Đây là inventory **định nghĩa**, không phải 46 resource đều đang cùng tồn tại. Code ConfigMaps được tạo bởi script nên không xuất hiện đầy đủ như YAML file tĩnh.

| Manifest | Kind | Name | Namespace | Đặc điểm source |
| --- | --- | --- | --- | --- |
| [k8s/00-namespace.yaml](../k8s/00-namespace.yaml) | Namespace | music | (cluster scope / không đặt) |  |
| [k8s/01-config.yaml](../k8s/01-config.yaml) | ConfigMap | music-env | music |  |
| [k8s/10-kafka.yaml](../k8s/10-kafka.yaml) | Service | kafka-headless | music | type=ClusterIP; ports=[{'name': 'broker', 'port': 9092}, {'name': 'controller', 'port': 9093}] |
| [k8s/10-kafka.yaml](../k8s/10-kafka.yaml) | Service | kafka-bootstrap | music | type=ClusterIP; ports=[{'name': 'broker', 'port': 9092}] |
| [k8s/10-kafka.yaml](../k8s/10-kafka.yaml) | PodDisruptionBudget | kafka | music | minAvailable=2 |
| [k8s/10-kafka.yaml](../k8s/10-kafka.yaml) | StatefulSet | kafka | music | replicas=3 |
| [k8s/11-kafka-topics.yaml](../k8s/11-kafka-topics.yaml) | Job | kafka-init-topics | music | backoffLimit=10; ttlSecondsAfterFinished=86400 |
| [k8s/20-hdfs.yaml](../k8s/20-hdfs.yaml) | ConfigMap | hdfs-config | music |  |
| [k8s/20-hdfs.yaml](../k8s/20-hdfs.yaml) | Service | hdfs-namenode | music | type=ClusterIP; ports=[{'name': 'rpc', 'port': 8020}, {'name': 'http', 'port': 9870}] |
| [k8s/20-hdfs.yaml](../k8s/20-hdfs.yaml) | StatefulSet | hdfs-namenode | music | replicas=1 |
| [k8s/20-hdfs.yaml](../k8s/20-hdfs.yaml) | Service | hdfs-datanode | music | type=ClusterIP; ports=[{'name': 'data', 'port': 9866}, {'name': 'http', 'port': 9864}] |
| [k8s/20-hdfs.yaml](../k8s/20-hdfs.yaml) | StatefulSet | hdfs-datanode | music | replicas=2 |
| [k8s/21-hdfs-checkpoint.yaml](../k8s/21-hdfs-checkpoint.yaml) | ConfigMap | hdfs-checkpoint-config | music |  |
| [k8s/21-hdfs-checkpoint.yaml](../k8s/21-hdfs-checkpoint.yaml) | Deployment | hdfs-checkpoint | music | replicas=1 |
| [k8s/30-elasticsearch.yaml](../k8s/30-elasticsearch.yaml) | Service | elasticsearch | music | type=ClusterIP; ports=[{'name': 'http', 'port': 9200}] |
| [k8s/30-elasticsearch.yaml](../k8s/30-elasticsearch.yaml) | Service | elasticsearch-headless | music | type=ClusterIP; ports=[{'name': 'transport', 'port': 9300}] |
| [k8s/30-elasticsearch.yaml](../k8s/30-elasticsearch.yaml) | StatefulSet | elasticsearch | music | replicas=1 |
| [k8s/31-es-setup.yaml](../k8s/31-es-setup.yaml) | Job | es-setup | music | backoffLimit=10; ttlSecondsAfterFinished=86400 |
| [k8s/40-spark-cluster.yaml](../k8s/40-spark-cluster.yaml) | Service | spark-master | music | type=ClusterIP; ports=[{'name': 'rpc', 'port': 7077}, {'name': 'ui', 'port': 8080}] |
| [k8s/40-spark-cluster.yaml](../k8s/40-spark-cluster.yaml) | PersistentVolumeClaim | spark-master-recovery | music | {'requests': {'storage': '1Gi'}} |
| [k8s/40-spark-cluster.yaml](../k8s/40-spark-cluster.yaml) | Deployment | spark-master | music | replicas=1 |
| [k8s/40-spark-cluster.yaml](../k8s/40-spark-cluster.yaml) | Deployment | spark-worker | music | replicas=2 |
| [k8s/41-speed-layer.yaml](../k8s/41-speed-layer.yaml) | Service | speed-layer-ui | music | type=ClusterIP; ports=[{'name': 'ui', 'port': 4040}] |
| [k8s/41-speed-layer.yaml](../k8s/41-speed-layer.yaml) | Deployment | speed-layer | music | replicas=1 |
| [k8s/42-batch-jobs.yaml](../k8s/42-batch-jobs.yaml) | CronJob | batch-views | music | schedule=10 * * * *; timeZone=Asia/Ho_Chi_Minh; concurrencyPolicy=Forbid |
| [k8s/42-batch-jobs.yaml](../k8s/42-batch-jobs.yaml) | CronJob | batch-similarity | music | schedule=40 */3 * * *; timeZone=Asia/Ho_Chi_Minh; concurrencyPolicy=Forbid |
| [k8s/50-crawlers.yaml](../k8s/50-crawlers.yaml) | CronJob | crawl-charts | music | schedule=*/30 * * * *; concurrencyPolicy=Forbid |
| [k8s/50-crawlers.yaml](../k8s/50-crawlers.yaml) | CronJob | crawl-playlists | music | schedule=5 */6 * * *; concurrencyPolicy=Forbid |
| [k8s/50-crawlers.yaml](../k8s/50-crawlers.yaml) | CronJob | crawl-comments | music | schedule=15 * * * *; concurrencyPolicy=Forbid |
| [k8s/50-crawlers.yaml](../k8s/50-crawlers.yaml) | CronJob | crawl-trends | music | schedule=0 4 * * *; timeZone=Asia/Ho_Chi_Minh; concurrencyPolicy=Forbid |
| [k8s/50-crawlers.yaml](../k8s/50-crawlers.yaml) | CronJob | crawl-geo | music | schedule=0 3 * * *; suspend=True; concurrencyPolicy=Forbid |
| [k8s/51-simulator.yaml](../k8s/51-simulator.yaml) | Service | listener-sim | music | type=ClusterIP; ports=[{'name': 'none', 'port': 80}] |
| [k8s/51-simulator.yaml](../k8s/51-simulator.yaml) | StatefulSet | listener-sim | music | replicas=2 |
| [k8s/52-bootstrap-jobs.yaml](../k8s/52-bootstrap-jobs.yaml) | Job | comments-backfill | music | backoffLimit=6; ttlSecondsAfterFinished=86400; completions=3; parallelism=3 |
| [k8s/52-bootstrap-jobs.yaml](../k8s/52-bootstrap-jobs.yaml) | Job | events-backfill | music | backoffLimit=3; ttlSecondsAfterFinished=86400 |
| [k8s/53-country-charts.yaml](../k8s/53-country-charts.yaml) | CronJob | crawl-countries | music | schedule=15 */6 * * *; concurrencyPolicy=Forbid |
| [k8s/60-serving.yaml](../k8s/60-serving.yaml) | Service | music-api | music | type=NodePort; ports=[{'name': 'http', 'port': 80, 'targetPort': 8000, 'nodePort': 30080}] |
| [k8s/60-serving.yaml](../k8s/60-serving.yaml) | Deployment | music-api | music | replicas=2 |
| [k8s/60-serving.yaml](../k8s/60-serving.yaml) | PodDisruptionBudget | music-api | music | minAvailable=1 |
| [k8s/60-serving.yaml](../k8s/60-serving.yaml) | HorizontalPodAutoscaler | music-api | music | min=2, max=6, metrics=[{'type': 'Resource', 'resource': {'name': 'cpu', 'target': {'type': 'Utilization', 'averageUtilization': 60}}}] |
| [k8s/optional/kibana.yaml](../k8s/optional/kibana.yaml) | Service | kibana | music | type=ClusterIP; ports=[{'name': 'http', 'port': 5601}] |
| [k8s/optional/kibana.yaml](../k8s/optional/kibana.yaml) | Deployment | kibana | music | replicas=1 |
| [k8s/profiles/full/30-elasticsearch.yaml](../k8s/profiles/full/30-elasticsearch.yaml) | Service | elasticsearch | music | type=ClusterIP; ports=[{'name': 'http', 'port': 9200}] |
| [k8s/profiles/full/30-elasticsearch.yaml](../k8s/profiles/full/30-elasticsearch.yaml) | Service | elasticsearch-headless | music | type=ClusterIP; ports=[{'name': 'transport', 'port': 9300}] |
| [k8s/profiles/full/30-elasticsearch.yaml](../k8s/profiles/full/30-elasticsearch.yaml) | PodDisruptionBudget | elasticsearch | music | minAvailable=2 |
| [k8s/profiles/full/30-elasticsearch.yaml](../k8s/profiles/full/30-elasticsearch.yaml) | StatefulSet | elasticsearch | music | replicas=3 |

### D.1. Containers, resources, probes và dependency references trong source

#### `StatefulSet/kafka` — `k8s/10-kafka.yaml`

Restart policy: `Always`; service account: `default`; automount token: `không đặt`.

- container `kafka`, image `apache/kafka:3.9.2`; resources `{"requests":{"cpu":"200m","memory":"512Mi"},"limits":{"memory":"768Mi"}}`.
  - readinessProbe: `{"tcpSocket":{"port":9092},"initialDelaySeconds":15,"periodSeconds":10}`.
  - livenessProbe: `{"tcpSocket":{"port":9092},"initialDelaySeconds":90,"periodSeconds":20,"failureThreshold":6}`.
  - Mount `data` → `/var/lib/kafka/data`.

PVC template `data`: `{"accessModes":["ReadWriteOnce"],"resources":{"requests":{"storage":"3Gi"}}}`.

#### `Job/kafka-init-topics` — `k8s/11-kafka-topics.yaml`

Restart policy: `OnFailure`; service account: `default`; automount token: `không đặt`.

- container `topics`, image `apache/kafka:3.9.2`; resources `{"requests":{"cpu":"50m","memory":"256Mi"},"limits":{"memory":"512Mi"}}`.

#### `StatefulSet/hdfs-namenode` — `k8s/20-hdfs.yaml`

Restart policy: `Always`; service account: `default`; automount token: `không đặt`.

- container `namenode`, image `apache/hadoop:3.4.1`; resources `{"requests":{"cpu":"100m","memory":"384Mi"},"limits":{"memory":"640Mi"}}`.
  - readinessProbe: `{"tcpSocket":{"port":8020},"initialDelaySeconds":15,"periodSeconds":10}`.
  - livenessProbe: `{"tcpSocket":{"port":8020},"initialDelaySeconds":60,"periodSeconds":20}`.
  - Mount `data` → `/data`.
  - Mount `conf` → `/opt/hadoop/etc/hadoop/core-site.xml`, subPath `core-site.xml`.
  - Mount `conf` → `/opt/hadoop/etc/hadoop/hdfs-site.xml`, subPath `hdfs-site.xml`.

| Volume | Reference / loại |
| --- | --- |
| conf | {"configMap":{"name":"hdfs-config"}} |

PVC template `data`: `{"accessModes":["ReadWriteOnce"],"resources":{"requests":{"storage":"1Gi"}}}`.

#### `StatefulSet/hdfs-datanode` — `k8s/20-hdfs.yaml`

Restart policy: `Always`; service account: `default`; automount token: `không đặt`.

- initContainer `wait-namenode`, image `busybox:1.36`; resources `{}`.
- container `datanode`, image `apache/hadoop:3.4.1`; resources `{"requests":{"cpu":"100m","memory":"384Mi"},"limits":{"memory":"640Mi"}}`.
  - readinessProbe: `{"tcpSocket":{"port":9866},"initialDelaySeconds":10,"periodSeconds":10}`.
  - Mount `data` → `/data`.
  - Mount `conf` → `/opt/hadoop/etc/hadoop/core-site.xml`, subPath `core-site.xml`.
  - Mount `conf` → `/opt/hadoop/etc/hadoop/hdfs-site.xml`, subPath `hdfs-site.xml`.

| Volume | Reference / loại |
| --- | --- |
| conf | {"configMap":{"name":"hdfs-config"}} |

PVC template `data`: `{"accessModes":["ReadWriteOnce"],"resources":{"requests":{"storage":"8Gi"}}}`.

#### `Deployment/hdfs-checkpoint` — `k8s/21-hdfs-checkpoint.yaml`

Restart policy: `Always`; service account: `default`; automount token: `False`.

- container `checkpoint`, image `apache/hadoop:3.4.1`; resources `{"requests":{"cpu":"100m","memory":"384Mi","ephemeral-storage":"256Mi"},"limits":{"cpu":"500m","memory":"640Mi","ephemeral-storage":"2Gi"}}`.
  - startupProbe: `{"tcpSocket":{"port":9868},"periodSeconds":5,"failureThreshold":60}`.
  - readinessProbe: `{"tcpSocket":{"port":9868},"periodSeconds":10}`.
  - livenessProbe: `{"tcpSocket":{"port":9868},"periodSeconds":20}`.
  - Mount `checkpoint` → `/checkpoint`.
  - Mount `conf` → `/opt/hadoop/etc/hadoop/core-site.xml`, subPath `core-site.xml`.
  - Mount `conf` → `/opt/hadoop/etc/hadoop/hdfs-site.xml`, subPath `hdfs-site.xml`.

| Volume | Reference / loại |
| --- | --- |
| checkpoint | {"emptyDir":{"sizeLimit":"1Gi"}} |
| conf | {"configMap":{"name":"hdfs-checkpoint-config"}} |

#### `StatefulSet/elasticsearch` — `k8s/30-elasticsearch.yaml`

Restart policy: `Always`; service account: `default`; automount token: `không đặt`.

- container `elasticsearch`, image `docker.elastic.co/elasticsearch/elasticsearch:8.19.22`; resources `{"requests":{"cpu":"300m","memory":"1Gi"},"limits":{"memory":"1400Mi"}}`.
  - readinessProbe: `{"httpGet":{"path":"/_cluster/health?local=true","port":9200},"initialDelaySeconds":20,"periodSeconds":10}`.
  - Mount `data` → `/usr/share/elasticsearch/data`.

PVC template `data`: `{"accessModes":["ReadWriteOnce"],"resources":{"requests":{"storage":"5Gi"}}}`.

#### `Job/es-setup` — `k8s/31-es-setup.yaml`

Restart policy: `OnFailure`; service account: `default`; automount token: `không đặt`.

- container `setup`, image `python:3.12-slim`; resources `{"requests":{"cpu":"50m","memory":"64Mi"},"limits":{"memory":"256Mi"}}`.
  - envFrom: `[{"configMapRef":{"name":"music-env"}}]`.
  - Mount `code` → `/app`.

| Volume | Reference / loại |
| --- | --- |
| code | {"configMap":{"name":"serving-code"}} |

#### `Deployment/spark-master` — `k8s/40-spark-cluster.yaml`

Restart policy: `Always`; service account: `default`; automount token: `không đặt`.

- container `master`, image `apache/spark:3.5.9-scala2.12-java17-python3-ubuntu`; resources `{"requests":{"cpu":"100m","memory":"384Mi"},"limits":{"memory":"512Mi"}}`.
  - readinessProbe: `{"tcpSocket":{"port":7077},"initialDelaySeconds":10,"periodSeconds":10}`.
  - Mount `recovery` → `/recovery`.

| Volume | Reference / loại |
| --- | --- |
| recovery | {"persistentVolumeClaim":{"claimName":"spark-master-recovery"}} |

#### `Deployment/spark-worker` — `k8s/40-spark-cluster.yaml`

Restart policy: `Always`; service account: `default`; automount token: `không đặt`.

- container `worker`, image `apache/spark:3.5.9-scala2.12-java17-python3-ubuntu`; resources `{"requests":{"cpu":"500m","memory":"1280Mi"},"limits":{"memory":"2Gi"}}`.

#### `Deployment/speed-layer` — `k8s/41-speed-layer.yaml`

Restart policy: `Always`; service account: `default`; automount token: `không đặt`.

- initContainer `wait-deps`, image `busybox:1.36`; resources `{}`.
- container `driver`, image `apache/spark:3.5.9-scala2.12-java17-python3-ubuntu`; resources `{"requests":{"cpu":"300m","memory":"1Gi"},"limits":{"memory":"1400Mi"}}`.
  - envFrom: `[{"configMapRef":{"name":"music-env"}}]`.
  - Mount `code` → `/opt/app`.

| Volume | Reference / loại |
| --- | --- |
| code | {"configMap":{"name":"spark-code"}} |

#### `CronJob/batch-views` — `k8s/42-batch-jobs.yaml`

Restart policy: `Never`; service account: `default`; automount token: `không đặt`.

- container `driver`, image `apache/spark:3.5.9-scala2.12-java17-python3-ubuntu`; resources `{"requests":{"cpu":"200m","memory":"1Gi"},"limits":{"memory":"1400Mi"}}`.
  - envFrom: `[{"configMapRef":{"name":"music-env"}}]`.
  - Mount `code` → `/opt/app`.

| Volume | Reference / loại |
| --- | --- |
| code | {"configMap":{"name":"spark-code"}} |

#### `CronJob/batch-similarity` — `k8s/42-batch-jobs.yaml`

Restart policy: `Never`; service account: `default`; automount token: `không đặt`.

- container `driver`, image `apache/spark:3.5.9-scala2.12-java17-python3-ubuntu`; resources `{"requests":{"cpu":"200m","memory":"1Gi"},"limits":{"memory":"1400Mi"}}`.
  - envFrom: `[{"configMapRef":{"name":"music-env"}}]`.
  - Mount `code` → `/opt/app`.

| Volume | Reference / loại |
| --- | --- |
| code | {"configMap":{"name":"spark-code"}} |

#### `CronJob/crawl-charts` — `k8s/50-crawlers.yaml`

Restart policy: `Never`; service account: `default`; automount token: `không đặt`.

- container `crawler`, image `python:3.12-slim`; resources `{"requests":{"cpu":"100m","memory":"128Mi"},"limits":{"memory":"384Mi"}}`.
  - envFrom: `[{"configMapRef":{"name":"music-env"}},{"secretRef":{"name":"music-secrets","optional":true}}]`.
  - Mount `code` → `/app`.

| Volume | Reference / loại |
| --- | --- |
| code | {"configMap":{"name":"crawler-code"}} |

#### `CronJob/crawl-playlists` — `k8s/50-crawlers.yaml`

Restart policy: `Never`; service account: `default`; automount token: `không đặt`.

- container `crawler`, image `python:3.12-slim`; resources `{"requests":{"cpu":"100m","memory":"128Mi"},"limits":{"memory":"384Mi"}}`.
  - envFrom: `[{"configMapRef":{"name":"music-env"}},{"secretRef":{"name":"music-secrets","optional":true}}]`.
  - Mount `code` → `/app`.

| Volume | Reference / loại |
| --- | --- |
| code | {"configMap":{"name":"crawler-code"}} |

#### `CronJob/crawl-comments` — `k8s/50-crawlers.yaml`

Restart policy: `Never`; service account: `default`; automount token: `không đặt`.

- container `crawler`, image `python:3.12-slim`; resources `{"requests":{"cpu":"100m","memory":"160Mi"},"limits":{"memory":"512Mi"}}`.
  - envFrom: `[{"configMapRef":{"name":"music-env"}},{"secretRef":{"name":"music-secrets","optional":true}}]`.
  - Mount `code` → `/app`.

| Volume | Reference / loại |
| --- | --- |
| code | {"configMap":{"name":"crawler-code"}} |

#### `CronJob/crawl-trends` — `k8s/50-crawlers.yaml`

Restart policy: `Never`; service account: `default`; automount token: `không đặt`.

- container `crawler`, image `python:3.12-slim`; resources `{"requests":{"cpu":"50m","memory":"128Mi"},"limits":{"memory":"384Mi"}}`.
  - envFrom: `[{"configMapRef":{"name":"music-env"}},{"secretRef":{"name":"music-secrets","optional":true}}]`.
  - Mount `code` → `/app`.

| Volume | Reference / loại |
| --- | --- |
| code | {"configMap":{"name":"crawler-code"}} |

#### `CronJob/crawl-geo` — `k8s/50-crawlers.yaml`

Restart policy: `Never`; service account: `default`; automount token: `không đặt`.

- container `crawler`, image `python:3.12-slim`; resources `{"requests":{"cpu":"50m","memory":"128Mi"},"limits":{"memory":"256Mi"}}`.
  - envFrom: `[{"configMapRef":{"name":"music-env"}},{"secretRef":{"name":"music-secrets","optional":true}}]`.
  - Mount `code` → `/app`.

| Volume | Reference / loại |
| --- | --- |
| code | {"configMap":{"name":"crawler-code"}} |

#### `StatefulSet/listener-sim` — `k8s/51-simulator.yaml`

Restart policy: `Always`; service account: `default`; automount token: `không đặt`.

- container `simulator`, image `python:3.12-slim`; resources `{"requests":{"cpu":"50m","memory":"96Mi"},"limits":{"cpu":"500m","memory":"256Mi"}}`.
  - envFrom: `[{"configMapRef":{"name":"music-env"}}]`.
  - Mount `code` → `/app`.

| Volume | Reference / loại |
| --- | --- |
| code | {"configMap":{"name":"crawler-code"}} |

#### `Job/comments-backfill` — `k8s/52-bootstrap-jobs.yaml`

Restart policy: `Never`; service account: `default`; automount token: `không đặt`.

- container `crawler`, image `python:3.12-slim`; resources `{"requests":{"cpu":"100m","memory":"160Mi"},"limits":{"memory":"512Mi"}}`.
  - envFrom: `[{"configMapRef":{"name":"music-env"}},{"secretRef":{"name":"music-secrets","optional":true}}]`.
  - Mount `code` → `/app`.

| Volume | Reference / loại |
| --- | --- |
| code | {"configMap":{"name":"crawler-code"}} |

#### `Job/events-backfill` — `k8s/52-bootstrap-jobs.yaml`

Restart policy: `OnFailure`; service account: `default`; automount token: `không đặt`.

- container `simulator`, image `python:3.12-slim`; resources `{"requests":{"cpu":"200m","memory":"128Mi"},"limits":{"memory":"384Mi"}}`.
  - envFrom: `[{"configMapRef":{"name":"music-env"}}]`.
  - Mount `code` → `/app`.

| Volume | Reference / loại |
| --- | --- |
| code | {"configMap":{"name":"crawler-code"}} |

#### `CronJob/crawl-countries` — `k8s/53-country-charts.yaml`

Restart policy: `Never`; service account: `default`; automount token: `không đặt`.

- container `crawler`, image `python:3.12-slim`; resources `{"requests":{"cpu":"100m","memory":"128Mi"},"limits":{"memory":"384Mi"}}`.
  - envFrom: `[{"configMapRef":{"name":"music-env"}}]`.
  - Mount `code` → `/app`.

| Volume | Reference / loại |
| --- | --- |
| code | {"configMap":{"name":"crawler-code"}} |

#### `Deployment/music-api` — `k8s/60-serving.yaml`

Restart policy: `Always`; service account: `default`; automount token: `không đặt`.

- container `api`, image `python:3.12-slim`; resources `{"requests":{"cpu":"100m","memory":"160Mi"},"limits":{"cpu":"500m","memory":"384Mi"}}`.
  - readinessProbe: `{"httpGet":{"path":"/api/health","port":8000},"initialDelaySeconds":15,"periodSeconds":10}`.
  - livenessProbe: `{"httpGet":{"path":"/api/live","port":8000},"initialDelaySeconds":60,"periodSeconds":20}`.
  - envFrom: `[{"configMapRef":{"name":"music-env"}}]`.
  - Mount `code` → `/app`.
  - Mount `static` → `/static`.
  - Mount `comment-reports` → `/var/lib/music-reports`.

| Volume | Reference / loại |
| --- | --- |
| code | {"configMap":{"name":"serving-code"}} |
| static | {"configMap":{"name":"dashboard-static"}} |
| comment-reports | {"emptyDir":{"sizeLimit":"100Mi"}} |

#### `Deployment/kibana` — `k8s/optional/kibana.yaml`

Restart policy: `Always`; service account: `default`; automount token: `không đặt`.

- container `kibana`, image `docker.elastic.co/kibana/kibana:8.19.22`; resources `{"requests":{"cpu":"200m","memory":"700Mi"},"limits":{"memory":"1Gi"}}`.

#### `StatefulSet/elasticsearch` — `k8s/profiles/full/30-elasticsearch.yaml`

Restart policy: `Always`; service account: `default`; automount token: `không đặt`.

- container `elasticsearch`, image `docker.elastic.co/elasticsearch/elasticsearch:8.19.22`; resources `{"requests":{"cpu":"500m","memory":"2Gi"},"limits":{"memory":"2560Mi"}}`.
  - readinessProbe: `{"httpGet":{"path":"/_cluster/health?local=true","port":9200},"initialDelaySeconds":20,"periodSeconds":10}`.
  - Mount `data` → `/usr/share/elasticsearch/data`.

PVC template `data`: `{"accessModes":["ReadWriteOnce"],"resources":{"requests":{"storage":"10Gi"}}}`.

## Phụ lục E — Live services, storage và phiên bản

### E.1. Service ports

| Service | Type | Ports |
| --- | --- | --- |
| elasticsearch | ClusterIP | [{"name":"http","port":9200,"protocol":"TCP","targetPort":9200}] |
| elasticsearch-headless | ClusterIP | [{"name":"transport","port":9300,"protocol":"TCP","targetPort":9300}] |
| hdfs-datanode | ClusterIP | [{"name":"data","port":9866,"protocol":"TCP","targetPort":9866},{"name":"http","port":9864,"protocol":"TCP","targetPort":9864}] |
| hdfs-namenode | ClusterIP | [{"name":"rpc","port":8020,"protocol":"TCP","targetPort":8020},{"name":"http","port":9870,"protocol":"TCP","targetPort":9870}] |
| kafka-bootstrap | ClusterIP | [{"name":"broker","port":9092,"protocol":"TCP","targetPort":9092}] |
| kafka-headless | ClusterIP | [{"name":"broker","port":9092,"protocol":"TCP","targetPort":9092},{"name":"controller","port":9093,"protocol":"TCP","targetPort":9093}] |
| listener-sim | ClusterIP | [{"name":"none","port":80,"protocol":"TCP","targetPort":80}] |
| music-api | NodePort | [{"name":"http","nodePort":30080,"port":80,"protocol":"TCP","targetPort":8000}] |
| spark-master | ClusterIP | [{"name":"rpc","port":7077,"protocol":"TCP","targetPort":7077},{"name":"ui","port":8080,"protocol":"TCP","targetPort":8080}] |
| speed-layer-ui | ClusterIP | [{"name":"ui","port":4040,"protocol":"TCP","targetPort":4040}] |

`NodePort` không tự chứng minh node firewall mở Internet. Các ClusterIP/headless DNS phục vụ nội bộ; không tái sử dụng ClusterIP/IP pod cũ trong code khách.

### E.2. PVC

| PVC | Phase | Capacity | StorageClass |
| --- | --- | --- | --- |
| data-elasticsearch-0 | Bound | {"storage":"10Gi"} | standard-rwo |
| data-elasticsearch-1 | Bound | {"storage":"10Gi"} | standard-rwo |
| data-elasticsearch-2 | Bound | {"storage":"10Gi"} | standard-rwo |
| data-hdfs-datanode-0 | Bound | {"storage":"8Gi"} | standard-rwo |
| data-hdfs-datanode-1 | Bound | {"storage":"8Gi"} | standard-rwo |
| data-hdfs-datanode-2 | Bound | {"storage":"8Gi"} | standard-rwo |
| data-hdfs-namenode-0 | Bound | {"storage":"1Gi"} | standard-rwo |
| data-kafka-0 | Bound | {"storage":"3Gi"} | standard-rwo |
| data-kafka-1 | Bound | {"storage":"3Gi"} | standard-rwo |
| data-kafka-2 | Bound | {"storage":"3Gi"} | standard-rwo |
| spark-master-recovery | Bound | {"storage":"1Gi"} | standard-rwo |

Tổng request 65GiB, không bao gồm boot disks 3×50GB. Đây là persistent volumes, không phải RAM. StorageClass actual lấy từ cluster, manifest phần lớn không hardcode class.

### E.3. Image digests thực tế của pod Running

| Image tag | Resolved image ID |
| --- | --- |
| docker.elastic.co/elasticsearch/elasticsearch:8.19.22 | docker.elastic.co/elasticsearch/elasticsearch@sha256:e98f9c3b09beb2fbb9eaf667d602df3f0e00bd3644138b8458dc17ba1a675595 |
| docker.io/apache/hadoop:3.4.1 | docker.io/apache/hadoop@sha256:69ffa97339aff768c4e6120c3fb27aa04c121402b1c8158408a5fb5be586a30e |
| docker.io/apache/kafka:3.9.2 | docker.io/apache/kafka@sha256:05b4616e0702ef2729327705d54ad6b50ea70b271c4b730fabd2320789fb7b02 |
| docker.io/apache/spark:3.5.9-scala2.12-java17-python3-ubuntu | docker.io/apache/spark@sha256:f3d6eaa8bab8ec2e38f3c3918a5b2f8b253c95bcb19f9e87ad0e0cdacf9df2d5 |
| docker.io/library/python:3.12-slim | docker.io/library/python@sha256:5e2bdb1b0d542d5039cffb8181c65930093949194a65c365dfb1b0fe13a4fa5b |

Đây là digest image nền. Source Python/static được mount từ ConfigMap nên app version còn cần bảng hash bên dưới.

### E.4. Deployment revisions và HPA

| Deployment | Revision | Replicas tại mốc đọc | Strategy |
| --- | --- | --- | --- |
| hdfs-checkpoint | 1 | 1 | {"type":"Recreate"} |
| music-api | 9 | 2 | {"rollingUpdate":{"maxSurge":"25%","maxUnavailable":"25%"},"type":"RollingUpdate"} |
| spark-master | 2 | 1 | {"type":"Recreate"} |
| spark-worker | 5 | 3 | {"rollingUpdate":{"maxSurge":1,"maxUnavailable":0},"type":"RollingUpdate"} |
| speed-layer | 12 | 1 | {"type":"Recreate"} |

HPA `music-api` spec: `{"behavior":{"scaleDown":{"policies":[{"periodSeconds":15,"type":"Percent","value":100}],"selectPolicy":"Max","stabilizationWindowSeconds":120},"scaleUp":{"policies":[{"periodSeconds":15,"type":"Pods","value":4},{"periodSeconds":15,"type":"Percent","value":100}],"selectPolicy":"Max","stabilizationWindowSeconds":0}},"maxReplicas":6,"metrics":[{"resource":{"name":"cpu","target":{"averageUtilization":60,"type":"Utilization"}},"type":"Resource"}],"minReplicas":2,"scaleTargetRef":{"apiVersion":"apps/v1","kind":"Deployment","name":"music-api"}}`.

### E.5. Hash code/static ConfigMaps đối chiếu checkout

Hash SHA-256 nội dung UTF-8, quy về text LF khi đọc file local. Không so `.env` hay Secret. Trước cleanup mọi key runtime có file tương ứng đều khớp source; ba static extras đã xóa riêng.

| ConfigMap | Key | SHA-256 | Local source |
| --- | --- | --- | --- |
| crawler-code | common.py | 23cd51be5941fc521b70507ebb7d35ca97f79babc0efb8bc4e35912740299ec8 | MATCH |
| crawler-code | provinces.py | 40d4d8356b08b5b4c30a6a3249ab79ba5d2f959a276db4a90ea2c3635f53df74 | MATCH |
| crawler-code | requirements.txt | 119864a65b890e4a24b342c72e25915f5f703b64e902467645fa23af3a90dd08 | MATCH |
| crawler-code | run_crawler.py | e6a373482cd6a13d4de5805fa39bf0911241d14444e765b43f8424afd0ed0ffd | MATCH |
| crawler-code | simulator.py | bd436fe7f3ffbb7f11bd66b1a85c6d13b5359b24f233f3d53614489dca2a6ce0 | MATCH |
| crawler-code | src_apple.py | 44c298ec86adde461a0e8d2eb002d050091f49a12022d54f9492f7be5d3f16e9 | MATCH |
| crawler-code | src_country_public.py | b904d13161fda6d467fd6a8c2cae451f1ec794d68848ce63b770f44216df499a | MATCH |
| crawler-code | src_spotify.py | c900fd12713a5239d8671cc61e0fdb1185d797c2baea5ab61dc56fb52f864e4c | MATCH |
| crawler-code | src_trends.py | 79e04029f5dc588defef8ca359cd10a77fa9853d34b9cfd35c4a2605067b9bea | MATCH |
| crawler-code | src_youtube.py | 80fd4ad1218f28e4765b00e97e36f14ab2852b63958e9d6aee0c703e49769f85 | MATCH |
| crawler-code | src_zing.py | 9572d410002bf25454cc52f82c17214b432ef6d2b105c367fd5d9ba9df87e556 | MATCH |
| crawler-code | survey_asian.py | f1228e441f9f5bb154529c5a84f2f54266431a84dfd70ad41dc8b7b90b10026a | MATCH |
| crawler-code | survey_audit_asian.py | 0557c5df32be3a6c1ba14b7070fdb32ae925f21511f6e98b4b74af47832cfb55 | MATCH |
| crawler-code | survey_audit_other_notes.json | 6d61c547d4566dea60fabe27efa0814cdeea919c232bfe26bd4796dcbdae37f5 | MATCH |
| crawler-code | survey_audit_western.py | bbe92829f7ee5e51898732bb6c20ab955aec4f1a76fc34bc62af67abe87069c2 | MATCH |
| crawler-code | survey_audit_western_notes.json | 052ee9663254049a1722a44b4654d42b4bfb905383bbe73096125265d45c7073 | MATCH |
| crawler-code | survey_extra.py | aad200cab14c5eafa9f596444f40cd47874d5289cbbcd36c8b62d97e3acd26cb | MATCH |
| crawler-code | survey_other.py | 4c9ad52123dbe8dec868f8007d0cc6446dc7a4964fe8f1d7c7be57dc827f8f71 | MATCH |
| crawler-code | survey_primary.py | 2b27fb24bddd998a35a3ff1b1c9ac432dc47233e4faafb9f64c8b8c5aafa77ef | MATCH |
| crawler-code | survey_realtime_kkbox.py | a48b0deef6a34c893afe782c56610fa898b8f9d7d3329721a6a8c4edbf8bf8dc | MATCH |
| crawler-code | survey_realtime_qq.py | 2fdf4db6d042f76ccc442405950639570f00376349196c4f8cc055d2b5d48020 | MATCH |
| crawler-code | survey_recheck_sources.py | 8e72fbb94c30bcd8aebcfc1362cf0256cd4e2027aa04a53cbdbc2f71b7bf683c | MATCH |
| crawler-code | survey_western.py | 733a7326b9e81731227e98da702347c7a9b816001feb269536cd2eceb27aa06d | MATCH |
| crawler-code | textnorm.py | 8d30fff7277c10eb945c3d24bf918fab89d13644daf593dd1ff7054a63b7316d | MATCH |
| dashboard-static | insights.css | 36f708d1ba38f2a3ccdb0be65af8a752c506a208155ca3afe5d12fb9e4285613 | MATCH |
| dashboard-static | insights.html | f7d63f1f53859862eb85aca6d7a97b5fc904b2f793b2dbe3a66deb266a56cdc8 | MATCH |
| dashboard-static | insights.js | 80f61c8b327679d6b374e5cfd725a418401c0bd2c7ccc346facc4ed9092b659a | MATCH |
| dashboard-static | world.json | 346a907d0af5e3a29d4a18a3686cf16ee1cf74f177c255c18d30981cf01393f8 | MATCH |
| serving-code | api.py | 545665db32f0b277b028dd20d814634e557f43957e55acd8d41d69ad2bc242dd | MATCH |
| serving-code | comment_topics.py | 0eaf5a82a1083d432543dd3e10bb43378bc886ec10b90ae145047a3164aa7c66 | MATCH |
| serving-code | es_setup.py | 3083fd0c0792db4712a7f5e2004b03620ab7451095b49226e6b6c111b3c1294b | MATCH |
| serving-code | insights.py | 1594bcdb23b4be0b883d9a2f67243fe0d676f3c8c72474fb6a6322bf89cc954c | MATCH |
| serving-code | provinces.py | 40d4d8356b08b5b4c30a6a3249ab79ba5d2f959a276db4a90ea2c3635f53df74 | MATCH |
| serving-code | requirements.txt | 6f439e9b19e8ff19766f205bf80741890186965b0ce10adebcc0838fde9e005b | MATCH |
| serving-code | textnorm.py | 8d30fff7277c10eb945c3d24bf918fab89d13644daf593dd1ff7054a63b7316d | MATCH |
| spark-code | batch_similarity.py | 2ef74b49b14ccbc47780009d928f99af1e538ed863ce8c02173ccfc2df8b926e | MATCH |
| spark-code | batch_views.py | 1dc64ae01c77fabd76a495b833ca61b75e3f70bbfcbf8c16687100232840d9d9 | MATCH |
| spark-code | jobs_common.py | cfa831994c175bd0eec78ef6260193c811fbce5a0c98c29340858f4f40489bd9 | MATCH |
| spark-code | provinces.py | 40d4d8356b08b5b4c30a6a3249ab79ba5d2f959a276db4a90ea2c3635f53df74 | MATCH |
| spark-code | speed_layer.py | be33151f68593baa3091a6462b9f0850aa8ca6cae631a8e62eed07ab2df29964 | MATCH |
| spark-code | submit.sh | b8bcf4cdee7aa6f8360bb711e1abb01caab5db7a55eb14580e232858d8558895 | MATCH |
| spark-code | textnorm.py | 8d30fff7277c10eb945c3d24bf918fab89d13644daf593dd1ff7054a63b7316d | MATCH |

Không gán một Git SHA duy nhất cho image Python nền. Code hashes khớp checkout đã ghi; những chỉnh sửa tài liệu/script sau deploy không tự thay binary/runtime của pod.

### E.6. Cleanup ba asset cũ đã xác minh

Patch thực thi lúc `2026-11-10T17:17:36.890403+00:00`, đúng context/namespace. Các khóa còn lại: `insights.css, insights.html, insights.js, world.json`. ResourceVersion sau patch: `1794331057016783001`. Không rollout restart.

| Pod đã kiểm | HTTP path | Status sau propagation |
| --- | --- | --- |
| music-api-7c7d98f454-5ppvw | / | 200 |
| music-api-7c7d98f454-5ppvw | /api/health | 200 |
| music-api-7c7d98f454-5ppvw | /static/insights.html | 200 |
| music-api-7c7d98f454-5ppvw | /static/insights.js | 200 |
| music-api-7c7d98f454-5ppvw | /static/insights.css | 200 |
| music-api-7c7d98f454-5ppvw | /static/world.json | 200 |
| music-api-7c7d98f454-5ppvw | /static/index.html | 404 |
| music-api-7c7d98f454-5ppvw | /static/app.js | 404 |
| music-api-7c7d98f454-5ppvw | /static/style.css | 404 |
| music-api-7c7d98f454-npn62 | / | 200 |
| music-api-7c7d98f454-npn62 | /api/health | 200 |
| music-api-7c7d98f454-npn62 | /static/insights.html | 200 |
| music-api-7c7d98f454-npn62 | /static/insights.js | 200 |
| music-api-7c7d98f454-npn62 | /static/insights.css | 200 |
| music-api-7c7d98f454-npn62 | /static/world.json | 200 |
| music-api-7c7d98f454-npn62 | /static/index.html | 404 |
| music-api-7c7d98f454-npn62 | /static/app.js | 404 |
| music-api-7c7d98f454-npn62 | /static/style.css | 404 |

Như vậy asset cũ đã bị loại cả khỏi ConfigMap và filesystem/static serving của hai replica, không chỉ xóa trên laptop.

## Phụ lục F — Các index, số liệu và metrics thực tế

### F.1. Index inventory tại snapshot

| Index | docs.count | store.size ES hiển thị | Health | Status |
| --- | --- | --- | --- | --- |
| music-an-artists | 120 | 41.8kb | green | open |
| music-an-chart-history | 4704 | 870.5kb | green | open |
| music-an-genre-province | 340 | 120.8kb | green | open |
| music-an-hourly | 162 | 45.1kb | green | open |
| music-an-kpis | 1 | 23.5kb | green | open |
| music-an-platform-overlap | 6 | 19.5kb | green | open |
| music-an-province-summary | 34 | 57.4kb | green | open |
| music-an-rising | 40 | 72.2kb | green | open |
| music-an-signal-agreement | 34 | 21.1kb | green | open |
| music-comments | 57279 | 38.4mb | green | open |
| music-insight-raw | 195090 | 111.4mb | green | open |
| music-item-sim | 3932 | 17.8mb | green | open |
| music-meta | 2 | 20.2kb | green | open |
| music-metrics | 7 | 151.8kb | green | open |
| music-metrics-history | 20874 | 4.2mb | green | open |
| music-recommendations | 903 | 14.5mb | green | open |
| music-rt-charts | 852 | 885.5kb | green | open |
| music-rt-mentions | 256 | 436.9kb | green | open |
| music-rt-plays | 3310445 | 1.2gb | green | open |
| music-tracks | 3946 | 5.5mb | green | open |
| music-trending-batch | 1700 | 1.2mb | green | open |

`docs.count` là số ES báo tại snapshot và không thay thế đếm logical events sau dedup. `store.size` là field của `_cat/indices`, không phải peak memory, kích thước HDFS hay dữ liệu file backup. Các con số tăng/đổi khi hệ thống tiếp tục chạy.

### F.2. Progress đã đọc từ `music-metrics`

| Query | Batch ID | Input rows | Input rows/s | Processed rows/s | Trigger duration ms | Metric timestamp epoch-ms |
| --- | --- | --- | --- | --- | --- | --- |
| insight_raw | 76 | 0 | 0.0 | 0.0 | 7 | 1794330854416 |
| rt_mentions | 243 | 0 | 0.0 | 0.0 | 6 | 1794330854509 |
| recommend | 12307 | 280 | 16.73 | 16.21 | 17269 | 1794330854561 |
| ingest_raw | 3358 | 1006 | 16.77 | 264.53 | 3803 | 1794330854616 |
| rt_plays | 1896 | 165 | 16.5 | 51.34 | 3214 | 1794330854673 |
| rt_charts | 181 | 0 | 0.0 | 0.0 | 6 | 1794330854740 |
| comment_samples | 11 | 0 | 0.0 | 0.0 | 5 | 1794330854789 |

Đây là tốc độ Spark báo cho micro-batch/query riêng. Không cộng bảy input RPS vì nhiều query đọc trùng cùng event. Không dùng chúng làm E2E latency, Kafka consumer lag, peak throughput hay SLA.

### F.3. Batch metadata

| ID | Metadata đã đọc |
| --- | --- |
| batch_similarity | {"run_id":"20261110214033","run_ts":1794321633087,"baskets":24762,"pairs":114118,"tracks":3930,"duration_sec":784.2} |
| batch_views | {"run_id":"20261110231020-775c22251344","run_ts":1794327020895,"duration_sec":914.6} |

### F.4. Những metric không được đo bởi việc soạn tài liệu

| Metric | Trạng thái |
| --- | --- |
| Kafka end-to-end consumer lag theo mọi partition | NOT MEASURED trong lượt soạn tài liệu |
| E2E latency P50/P95/P99 | NOT MEASURED trong lượt soạn tài liệu |
| API load P50/P95/P99 hiện tại | NOT MEASURED trong lượt soạn tài liệu |
| Recovery time sau fault mới | NOT MEASURED trong lượt soạn tài liệu |
| Peak throughput và soak memory growth | NOT MEASURED trong lượt soạn tài liệu |
| Chi phí tăng thêm attribution Billing | NOT MEASURED trong lượt soạn tài liệu |
| Accuracy/precision/recall của nhãn AI trên tập chuẩn | NOT MEASURED trong lượt soạn tài liệu |

## Phụ lục G — Checkpoints và đường dữ liệu cần bảo vệ

Đã đọc tên các thư mục tồn tại dưới `/checkpoints` trên HDFS; tồn tại không đồng nghĩa query hiện tại đang dùng mọi thư mục. Không tự xóa phần cũ chỉ vì tên có `v2`.

| Thư mục | Vai trò / lưu ý |
| --- | --- |
| batch-views | Reliable checkpoint riêng mỗi batch run; cleanup theo ownership |
| charts | Typed chart streaming |
| comment-samples | Comments ES streaming |
| ingest | Raw HDFS ingest |
| insight-raw | Path source hiện hành hardcode cho raw insight |
| insight-raw-indexed-v1 | Path tồn dư từng được dùng/cấu hình; env override tên tương tự không được source hiện tại đọc |
| mentions | Province mention streaming |
| plays | State plays cũ; không tự xóa |
| plays-v2 | State collect_set theo cửa sổ hiện hành |
| recommend | Recommendation state cũ/default source |
| recommend-v2-full-consume | Path override live recommendation hiện hành |

Không copy checkpoint một query sang query khác hoặc hai driver đồng thời dùng cùng path. Giữ raw Kafka/HDFS/ES không tự thay được state checkpoint khi window/state schema đã khác.

## Phụ lục H — Danh mục source, lớp, hàm và file

### H.1. Runtime, offline và tools Python

Các tên dưới đây lấy trực tiếp từ AST, kèm dòng để tìm trong source. Có cả hàm nội bộ và method, kể cả khi chưa được gọi từ UI. Đây là inventory tên/chức năng module, không tuyên bố mọi nhánh code đều đã được thực thi trên cloud.

#### [crawler/common.py](../crawler/common.py) — 269 dòng

Tiện ích chung cho crawler & simulator: HTTP session, sink Kafka, thời gian, logging.

Tên khai báo: `_CredentialFilter:L32`; `_CredentialFilter.filter:L35`; `_CredentialFilter.filter.redact:L36`; `setup_logging:L55`; `http_session:L69`; `now_ms:L79`; `iso:L83`; `snapshot_id:L87`; `KafkaSink:L94`; `KafkaSink.__init__:L95`; `KafkaSink._on_error:L110`; `KafkaSink.send:L114`; `KafkaSink.close:L118`; `StdoutSink:L123`; `StdoutSink.__init__:L124`; `StdoutSink.send:L130`; `StdoutSink.close:L137`; `JsonlSink:L141`; `JsonlSink.__init__:L144`; `JsonlSink.send:L151`; `JsonlSink.close:L161`; `make_sink:L166`; `_textnorm:L175`; `track_fields:L184`; `chart_entry:L207`; `playlist_item:L227`; `crawl_markets:L243`.

#### [crawler/run_crawler.py](../crawler/run_crawler.py) — 113 dòng

Điểm vào của crawler (chạy trong pod CronJob của k8s).

Tên khai báo: `_load_local_env:L17`; `main:L65`.

#### [crawler/simulator.py](../crawler/simulator.py) — 279 dòng

Bộ giả lập người nghe -> Kafka topic music.events.

Tên khai báo: `Catalog:L41`; `Catalog.__init__:L42`; `Catalog._index:L49`; `Catalog.load_from_es:L56`; `Catalog.load_from_records:L85`; `Catalog.load_from_kafka:L107`; `Catalog.refresh:L120`; `User:L139`; `User.__init__:L140`; `User.top_taste:L151`; `pick_track:L155`; `make_events:L177`; `ordinal:L193`; `main:L199`; `load_catalog_from_jsonl:L268`; `load_catalog_from_jsonl.values:L269`.

#### [crawler/src_apple.py](../crawler/src_apple.py) — 49 dòng

Apple Music - BXH 'Most Played' Việt Nam qua Apple Marketing Tools RSS (JSON công khai).

Tên khai báo: `crawl_charts:L13`; `market_chart:L17`; `crawl_countries:L47`.

#### [crawler/src_country_public.py](../crawler/src_country_public.py) — 92 dòng

Public country charts: iTunes purchases and YouTube charts published by Kworb.

Tên khai báo: `chart_limit:L16`; `market_itunes:L20`; `market_youtube:L54`; `crawl_itunes:L87`; `crawl_youtube:L91`.

#### [crawler/src_spotify.py](../crawler/src_spotify.py) — 157 dòng

Spotify.

Tên khai báo: `_extra_playlists:L31`; `fetch_embed_playlist:L40`; `_track:L50`; `crawl_charts:L60`; `crawl_playlists:L74`; `_int:L97`; `crawl_kworb_daily:L102`; `crawl_countries:L145`; `crawl_countries.bounded_chart:L147`.

#### [crawler/src_trends.py](../crawler/src_trends.py) — 193 dòng

Google Trends - mức độ quan tâm TÌM KIẾM theo tỉnh (tín hiệu vùng miền chính).

Tên khai báo: `TrendsClient:L34`; `TrendsClient.__init__:L35`; `TrendsClient._cookie:L40`; `TrendsClient._json:L44`; `TrendsClient.compare_by_region:L58`; `_words:L69`; `trends_query:L74`; `_candidates_from_es:L85`; `_candidates_from_charts:L97`; `candidates:L122`; `crawl_trends:L142`.

#### [crawler/src_youtube.py](../crawler/src_youtube.py) — 427 dòng

YouTube / YouTube Music.

Tên khai báo: `author_hash:L33`; `_browse:L39`; `_thumb:L61`; `_release:L66`; `_internal_chart_videos:L71`; `_duration_seconds:L105`; `_api_title_artists:L114`; `_api_popular_music:L142`; `chart_videos:L185`; `crawl_charts:L200`; `_api_comments:L232`; `_scrape_comments:L263`; `search_video:L282`; `_zing_candidates:L305`; `crawl_comments:L329`; `crawl_geo:L397`.

#### [crawler/src_zing.py](../crawler/src_zing.py) — 145 dòng

Zing MP3 (zingmp3.vn) - nền tảng nghe nhạc lớn nhất VN.

Tên khai báo: `ZingClient:L26`; `ZingClient.__init__:L27`; `ZingClient._sig:L34`; `ZingClient.get:L39`; `ZingClient.chart_home:L53`; `ZingClient.song_info:L56`; `ZingClient.top100:L59`; `ZingClient.playlist:L62`; `_track:L66`; `crawl_charts:L78`; `crawl_playlists:L117`.

#### [crawler/survey_asian.py](../crawler/survey_asian.py) — 569 dòng

Bounded, unauthenticated metadata survey for Asian music services.

Tên khai báo: `_Node:L15`; `_Node.__init__:L16`; `_Node.text:L22`; `_Node.walk:L28`; `_DOM:L35`; `_DOM.__init__:L38`; `_DOM.handle_starttag:L44`; `_DOM.handle_startendtag:L50`; `_DOM.handle_endtag:L55`; `_DOM.handle_data:L63`; `_fetch:L67`; `_objects:L76`; `_nuxt_state:L93`; `_nuxt_state.resolve:L98`; `_embedded:L129`; `_clean:L169`; `_artists:L173`; `_scalar_fields:L191`; `_generic_tracks:L200`; `_nhaccuatui:L239`; `_nhaccuatui.run:L242`; `_nhaccuatui.run.track:L249`; `_jiosaavn:L294`; `_jiosaavn.run:L297`; `_netease:L323`; `_netease.run:L326`; `_kuwo:L350`; `_kuwo.run:L353`; `_joox:L361`; `_joox.run:L364`; `_by_class:L408`; `_anchor_text:L412`; `_melon:L416`; `_melon.run:L419`; `_bugs:L454`; `_bugs.run:L457`; `_nhacvn:L494`; `_nhacvn.run:L497`; `_chiasenhac:L555`; `_chiasenhac.run:L558`; `collect:L566`.

#### [crawler/survey_audit_asian.py](../crawler/survey_audit_asian.py) — 294 dòng

Bounded public metadata alternatives for the realtime source audit.

Tên khai báo: `_attempt:L32`; `_number:L44`; `_nct:L52`; `_nct.run:L53`; `_iso_duration:L82`; `_nhacvn:L90`; `_nhacvn.run:L91`; `_jio_song:L118`; `_jio:L137`; `_jio.details:L138`; `_jio.trending:L150`; `_netease:L171`; `_netease.run:L173`; `_kugou:L208`; `_kugou.run:L209`; `_unavailable:L255`; `_unavailable.kuwo:L256`; `_unavailable.joox:L264`; `_unavailable.chia:L272`; `collect:L287`.

#### [crawler/survey_audit_western.py](../crawler/survey_audit_western.py) — 259 dòng

Public western source audit: sales feed, counters, comments and releases.

Tên khai báo: `_iso_epoch:L27`; `_BandcampInitial:L33`; `_BandcampInitial.__init__:L34`; `_BandcampInitial.handle_starttag:L38`; `parse_bandcamp_feed:L44`; `parse_bandcamp_html:L90`; `_SoundcloudComments:L98`; `_SoundcloudComments.__init__:L100`; `_SoundcloudComments.handle_starttag:L108`; `_SoundcloudComments.handle_data:L124`; `_SoundcloudComments.handle_endtag:L128`; `parse_soundcloud_html:L146`; `parse_audiomack_html:L172`; `parse_qobuz_rss:L202`; `collect:L220`; `collect.bandcamp_initial:L221`; `collect.soundcloud:L228`; `collect.audiomack:L236`; `collect.qobuz:L241`.

#### [crawler/survey_extra.py](../crawler/survey_extra.py) — 281 dòng

Small public chart probes for additional East Asian music services.

Tên khai báo: `_Node:L11`; `_Node.__init__:L12`; `_Node.nodes:L17`; `_Node.text:L23`; `_Tree:L28`; `_Tree.__init__:L29`; `_Tree.handle_starttag:L34`; `_Tree.handle_startendtag:L41`; `_Tree.handle_endtag:L44`; `_Tree.handle_data:L50`; `_tree:L54`; `_duration:L60`; `_class:L65`; `_kugou:L69`; `_kugou.crawl:L72`; `_qqmusic:L121`; `_qqmusic.crawl:L124`; `_kkbox:L202`; `_kkbox.page:L206`; `_kkbox.public_chart:L254`; `collect:L273`.

#### [crawler/survey_other.py](../crawler/survey_other.py) — 438 dòng

Bounded public metadata probes for additional full-song music services.

Tên khai báo: `MusicPage:L24`; `MusicPage.__init__:L25`; `MusicPage.handle_starttag:L37`; `MusicPage.handle_data:L55`; `MusicPage.handle_endtag:L66`; `QobuzTracks:L77`; `QobuzTracks.__init__:L80`; `QobuzTracks.handle_starttag:L87`; `QobuzTracks.handle_data:L114`; `QobuzTracks.handle_endtag:L118`; `TidalEmbedRows:L135`; `TidalEmbedRows.__init__:L138`; `TidalEmbedRows.handle_starttag:L146`; `TidalEmbedRows.handle_data:L161`; `TidalEmbedRows.handle_endtag:L165`; `_fetch:L183`; `_walk:L192`; `_schema_records:L202`; `_page_metadata:L236`; `_tidal_embed:L284`; `_tidal_embed.tracks:L287`; `_amazon:L327`; `_amazon.catalog:L331`; `_jamendo_catalog:L358`; `_jamendo_catalog.catalog:L368`; `_archive:L381`; `_archive.search:L392`; `collect:L424`.

#### [crawler/survey_primary.py](../crawler/survey_primary.py) — 110 dòng

Trial the project's existing Zing, Spotify, Apple and YouTube collectors.

Tên khai báo: `collect:L11`.

#### [crawler/survey_realtime_kkbox.py](../crawler/survey_realtime_kkbox.py) — 108 dòng

Bounded metadata collection from KKBOX's official hourly chart page.

Tên khai báo: `_decode_page_strings:L12`; `_inline_json:L26`; `parse_hourly_page:L37`; `collect_kkbox_hourly:L99`; `collect_kkbox_hourly.collect_page:L100`.

#### [crawler/survey_realtime_qq.py](../crawler/survey_realtime_qq.py) — 83 dòng

Public QQ Music MV chart probe; polling cadence is not an event stream.

Tên khai báo: `_initial_data:L12`; `collect_qq_mv:L27`; `collect_qq_mv.crawl:L29`; `collect:L82`.

#### [crawler/survey_recheck_sources.py](../crawler/survey_recheck_sources.py) — 97 dòng

Follow-up probes for public feeds that may change during the day.

Tên khai báo: `_get:L9`; `_netease:L16`; `_netease.run:L17`; `_jiosaavn:L39`; `_jiosaavn.run:L41`; `_archive:L61`; `_archive.run:L63`; `_qobuz:L73`; `_qobuz.run:L75`; `collect:L92`.

#### [crawler/survey_western.py](../crawler/survey_western.py) — 369 dòng

Bounded public metadata probes for full-song music platforms.

Tên khai báo: `_Page:L14`; `_Page.__init__:L15`; `_Page.handle_starttag:L25`; `_Page.handle_endtag:L44`; `_Page.handle_data:L57`; `_clean:L66`; `_get:L70`; `_json:L79`; `_page:L86`; `_walk:L92`; `_embedded_json:L102`; `_without_audio:L145`; `_deezer:L157`; `_deezer.charts:L160`; `_deezer.search:L175`; `_soundcloud:L186`; `_soundcloud.embed:L190`; `_soundcloud.track:L198`; `_soundcloud.playlist:L235`; `_bandcamp:L244`; `_bandcamp.album:L247`; `_audiomack:L290`; `_audiomack.trending:L293`; `collect:L364`.

#### [crawlers/apple_music_charts.py](../crawlers/apple_music_charts.py) — 105 dòng

Tên khai báo: `fetch_rss_charts:L9`; `get_fallback_sample:L31`; `main:L57`.

#### [crawlers/common.py](../crawlers/common.py) — 43 dòng

Tên khai báo: `utc_now:L10`; `stable_hash:L13`; `write_jsonl:L18`; `base_record:L28`.

#### [crawlers/google_trends_pytrends.py](../crawlers/google_trends_pytrends.py) — 89 dòng

Tên khai báo: `_patched_retry_init:L7`; `get_top_keywords_from_output:L16`; `get_simulated_province_trends:L33`; `main:L55`.

#### [crawlers/spotify_chart_csv.py](../crawlers/spotify_chart_csv.py) — 96 dòng

Tên khai báo: `fetch_live_spotify_embed:L9`; `fetch_from_csv:L36`; `fetch_from_csv.pick:L37`; `main:L72`.

#### [crawlers/spotify_recent.py](../crawlers/spotify_recent.py) — 33 dòng

Tên khai báo: `main:L8`.

#### [crawlers/system_event_producer.py](../crawlers/system_event_producer.py) — 93 dòng

Tên khai báo: `get_real_track_ids:L6`; `main:L20`.

#### [crawlers/youtube.py](../crawlers/youtube.py) — 110 dòng

Tên khai báo: `get_json:L8`; `get_fallback_youtube_data:L13`; `main:L53`.

#### [crawlers/zing_chart_unofficial.py](../crawlers/zing_chart_unofficial.py) — 98 dòng

Tên khai báo: `fetch_live_zing_charts:L11`; `get_fallback_zing_chart:L43`; `main:L56`.

#### [local/inspect_crawl.py](../local/inspect_crawl.py) — 113 dòng

Tóm tắt các JSONL do crawler tạo mà không cần Kafka/Spark.

Tên khai báo: `read_values:L22`; `chart_stats:L35`; `playlist_stats:L48`; `comment_stats:L60`; `trend_stats:L83`; `main:L95`.

#### [local/load_es_out.py](../local/load_es_out.py) — 77 dòng

(Chỉ để TEST CỤC BỘ) Nạp output JSON của Spark chạy local (ES_NODES rỗng -> LOCAL_ES_OUT)

Tên khai báo: `docs_of:L24`; `main:L38`.

#### [local/replay_jsonl.py](../local/replay_jsonl.py) — 40 dòng

(Chỉ để TEST CỤC BỘ) Phát lại file JSONL đã crawl (crawler --sink jsonl) vào Kafka, giữ nguyên topic + key.

Tên khai báo: `main:L14`.

#### [local/seed_lake.py](../local/seed_lake.py) — 30 dòng

(Chỉ dùng khi TEST CỤC BỘ, không dùng trên k8s) Nạp file JSONL do crawler --sink jsonl tạo ra

Tên khai báo: (module dữ liệu hoặc code chạy top-level, không có function/class cấp module).

#### [pipeline/entity_resolution.py](../pipeline/entity_resolution.py) — 198 dòng

Tên khai báo: `remove_accents:L10`; `clean_text:L16`; `clean_text.bracket:L20`; `extract_primary_artist:L29`; `parse_title_and_artist:L37`; `make_entity_key:L71`; `resolve_entities:L77`; `resolve_entities.selection:L113`.

#### [pipeline/province_interest.py](../pipeline/province_interest.py) — 171 dòng

Tên khai báo: `remove_accents:L24`; `detect_province_in_text:L30`; `calculate_province_interest:L40`.

#### [run_all.py](../run_all.py) — 95 dòng

Orchestrator script for Music Big Data v2 pipeline:

Tên khai báo: `run_step:L16`; `print_summary:L24`; `main:L78`.

#### [scripts/analyze-realtime-audit.py](../scripts/analyze-realtime-audit.py) — 164 dòng

Compare saved public music snapshots; never sends network requests.

Tên khai báo: `responses:L21`; `saved:L29`; `MemoryContext:L36`; `MemoryContext.__init__:L38`; `MemoryContext.get:L43`; `MemoryContext.record:L50`; `MemoryContext.attempt:L53`; `counter_observation:L57`; `main:L79`.

#### [scripts/country_additional_normalizer.py](../scripts/country_additional_normalizer.py) — 143 dòng

Normalize captured country-source evidence; performs no network requests.

Tên khai báo: `document:L10`; `validate:L18`; `normalize:L33`; `normalize.save:L40`.

#### [scripts/country_kkbox_parser.py](../scripts/country_kkbox_parser.py) — 70 dòng

Parse saved KKBOX charts; no network requests or model training.

Tên khai báo: `embedded:L14`; `clean:L20`; `parse_kkbox:L32`.

#### [scripts/country_rias_parser.py](../scripts/country_rias_parser.py) — 307 dòng

Parse captured RIAS country charts with the Python standard library.

Tên khai báo: `_cell:L28`; `_text:L32`; `_Fragment:L36`; `_Fragment.__init__:L39`; `_Fragment.handle_starttag:L45`; `_Fragment.handle_endtag:L52`; `_Fragment.handle_data:L56`; `_Tables:L60`; `_Tables.__init__:L63`; `_Tables.handle_starttag:L76`; `_Tables.handle_endtag:L106`; `_Tables.handle_data:L128`; `_configs:L135`; `_year:L147`; `_period:L154`; `_direction:L192`; `_record:L207`; `parse_rias:L243`.

#### [scripts/crawl-country-additional.py](../scripts/crawl-country-additional.py) — 156 dòng

Capture additional public country chart sources, preserving HTTP evidence.

Tên khai báo: `timestamp:L20`; `capture:L24`; `targets:L52`; `followup_targets:L69`; `trends:L87`; `main:L116`.

#### [scripts/crawl-country-feasibility.py](../scripts/crawl-country-feasibility.py) — 250 dòng

Probe public country charts and preserve raw responses and comparison evidence.

Tên khai báo: `now:L24`; `plain:L28`; `number:L32`; `request:L37`; `apple:L51`; `kworb:L66`; `youtube:L88`; `probe:L104`; `compare:L176`; `main:L203`.

#### [scripts/crawl-platform-survey.py](../scripts/crawl-platform-survey.py) — 310 dòng

Collect a bounded sample of public music metadata and keep request evidence.

Tên khai báo: `timestamp:L26`; `slug:L30`; `Store:L34`; `Store.__init__:L35`; `Store.allowed:L78`; `Store.add_record:L81`; `Store.save:L92`; `Context:L130`; `Context.__init__:L131`; `Context.response:L142`; `Context.get:L186`; `Context.post_json:L190`; `Context.record:L194`; `Context.attempt:L198`; `SessionProxy:L218`; `SessionProxy.__init__:L220`; `SessionProxy.get:L225`; `SessionProxy.post:L228`; `main:L232`; `main.collect:L290`.

#### [scripts/import-insight-archive.py](../scripts/import-insight-archive.py) — 35 dòng

Import preserved raw archives into the dedicated insight index; never VN score indices.

Tên khai báo: `main:L12`.

#### [scripts/run-cloud-tests.py](../scripts/run-cloud-tests.py) — 105 dòng

Opt-in bounded runner. Never creates clusters, disks, node pools or IAM roles.

Tên khai báo: `version:L19`; `version.git:L20`; `Results:L31`; `Results.__init__:L32`; `Results.pytest_configure:L33`; `Results.pytest_runtest_logreport:L34`; `Results.flush:L41`; `main:L47`.

#### [serving/api.py](../serving/api.py) — 556 dòng

SERVING LAYER - REST API + dashboard web.

Tên khai báo: `lifespan:L54`; `search:L72`; `get_doc:L80`; `sources:L88`; `cached:L92`; `now_ms:L102`; `insight_backend:L106`; `health:L115`; `live:L132`; `meta:L137`; `meta.load:L138`; `realtime_by_province:L146`; `provinces:L168`; `provinces.load:L169`; `trending:L193`; `trending.load:L197`; `mentions:L267`; `national:L277`; `national.load:L278`; `charts:L286`; `chart:L296`; `analytics:L308`; `analytics.load:L314`; `timeline:L321`; `timeline.load:L322`; `streaming:L335`; `recommend:L346`; `users:L362`; `search_tracks:L370`; `similar:L382`; `index:L392`; `insight_read_query:L396`; `insight_read_query.missing:L400`; `insight_api:L415`; `execute_insight:L443`; `CommentRequest:L518`; `comment_tracks:L527`; `comment_report:L545`.

#### [serving/comment_topics.py](../serving/comment_topics.py) — 278 dòng

Evidence-based summaries of a bounded sample of public music comments.

Tên khai báo: `Keyword:L38`; `Topic:L44`; `Groups:L51`; `setting:L57`; `bounds:L71`; `archive_rows:L76`; `utc_day:L103`; `latest_day:L107`; `select_comments:L127`; `norm:L163`; `classify:L167`; `summarize:L188`; `reserve_batch:L193`; `build_report:L204`; `build_report.evidence:L249`.

#### [serving/es_setup.py](../serving/es_setup.py) — 56 dòng

Tạo index template cho mọi index music-* trên Elasticsearch (chạy 1 lần, idempotent).

Tên khai báo: `ensure:L42`.

#### [serving/insights.py](../serving/insights.py) — 433 dòng

Chart, playlist and country analyses.

Tên khai báo: `canonical:L18`; `timestamp:L22`; `identity:L42`; `chart_group:L47`; `normalize:L52`; `load_local:L61`; `window:L90`; `chart_snapshots:L96`; `complete:L143`; `analyze_track_lifecycle:L154`; `analyze_playlist_exposure:L196`; `compare_country_tastes:L241`; `compare_country_tastes.family:L242`; `song_key:L300`; `song_info:L309`; `playlist_link:L313`; `playlist_ranking:L325`; `country_winners:L360`; `analyze:L420`.

#### [shared/__init__.py](../shared/__init__.py) — 0 dòng

Tên khai báo: (module dữ liệu hoặc code chạy top-level, không có function/class cấp module).

#### [shared/provinces.py](../shared/provinces.py) — 157 dòng

34 tỉnh/thành Việt Nam sau sáp nhập (NQ 202/2025/QH15, hiệu lực 01/07/2025).

Tên khai báo: `province_name:L155`.

#### [shared/textnorm.py](../shared/textnorm.py) — 320 dòng

Chuẩn hoá văn bản dùng chung cho crawler, Spark job và API.

Tên khai báo: `strip_accents:L20`; `norm_text:L29`; `slug:L36`; `has_diacritics:L40`; `clean_title:L57`; `split_artists:L66`; `clean_channel_name:L84`; `_compact:L92`; `_is_artist:L96`; `clean_video_title:L107`; `track_key:L137`; `track_key.identity_slug:L141`; `parse_count:L152`; `genre_bucket:L175`; `genre_bucket.has:L182`; `genre_hint_from_playlist:L209`; `_fix_tone:L221`; `_light:L228`; `_build_patterns:L234`; `_iter_matches:L251`; `match_provinces:L265`; `is_credit_or_lyrics:L297`; `find_province_mentions:L302`.

#### [spark/batch_similarity.py](../spark/batch_similarity.py) — 113 dòng

BATCH LAYER - độ tương đồng giữa các bài hát (item-item co-occurrence), CronJob mỗi 3 giờ.

Tên khai báo: `canon:L37`.

#### [spark/batch_views.py](../spark/batch_views.py) — 481 dòng

BATCH LAYER - tính lại toàn bộ view từ master dataset trên HDFS (CronJob mỗi giờ).

Tên khai báo: `_overlap:L101`; `_resolve:L108`; `canon:L138`; `smoothed_share:L225`; `spearman_by_province:L395`.

#### [spark/jobs_common.py](../spark/jobs_common.py) — 370 dòng

Cấu hình & tiện ích dùng chung cho các Spark job (speed layer + batch layer).

Tên khai báo: `get_spark:L83`; `batch_checkpoint_dir:L101`; `cleanup_batch_checkpoint:L111`; `province_udf:L122`; `mention_udf:L131`; `mention_weight_col:L138`; `genre_udf:L143`; `norm_udf:L148`; `slug_list_udf:L153`; `provinces_df:L158`; `old_provinces_df:L166`; `read_raw:L174`; `_fs:L189`; `write_view:L195`; `read_view:L204`; `path_size_bytes:L215`; `es_write:L224`; `write_latest_partition:L239`; `write_latest_partition.flush:L248`; `es_write_latest:L287`; `_es_request:L295`; `es_replace:L305`; `es_put:L351`; `now_ms:L369`.

#### [spark/speed_layer.py](../spark/speed_layer.py) — 302 dòng

SPEED LAYER - Spark Structured Streaming đọc Kafka, chạy liên tục.

Tên khai báo: `kafka_stream:L28`; `parsed:L38`; `events_stream:L43`; `cached_view:L53`; `canonical:L67`; `recommend_batch:L182`; `_recommend:L193`; `report_progress:L281`.

### H.2. Test code inventory

| File | Số dòng | Tên test/helper khai báo cấp module |
| --- | --- | --- |
| [tests/adversarial/__init__.py](../tests/adversarial/__init__.py) | 1 | — |
| [tests/adversarial/conftest.py](../tests/adversarial/conftest.py) | 97 | pytest_configure; source_root; model; deny_external_network; api_env; saved_input |
| [tests/adversarial/spark_checkpoint_probe.py](../tests/adversarial/spark_checkpoint_probe.py) | 22 | — |
| [tests/adversarial/spark_state_probe.py](../tests/adversarial/spark_state_probe.py) | 34 | — |
| [tests/adversarial/support.py](../tests/adversarial/support.py) | 110 | case; chart; full_chart; playlist; event; load_file; isolated_function; canonical_json; Response; Session; kworb_html |
| [tests/adversarial/test_adv_analytics.py](../tests/adversarial/test_adv_analytics.py) | 212 | test_lifecycle_states; test_absence_requires_complete_chart; test_duplicate_complete_snapshot; test_returning_track; test_latest_snapshot_per_period; test_lifecycle_source_scope; test_invalid_lifecycle_rank; test_timezones_and_unknown_period; test_epoch_zero; test_playlist_formula; test_playlist_classification; test_playlist_invalid_position; test_playlist_dedup_and_genre; test_playlist_missing_or_different_platform; test_playlist_declared_size; test_country_reference; test_country_invalid_chart; test_missing_stream_denominator; test_invalid_streams; test_country_chart_family; test_country_zero_and_top_n; test_window_bounds; test_normalize_invalid_top_level |
| [tests/adversarial/test_adv_api.py](../tests/adversarial/test_adv_api.py) | 161 | archive; es_transport; test_empty_routes; test_query_validation; test_country_iso_values; test_malformed_archive; test_bad_jsonl_top_level; test_es_fail_closed; test_malformed_es_value; test_record_limit; test_health_dependency_status; test_unknown_backend; test_endpoint_inventory; test_removed_and_traversal; test_nonfinite_serialization; test_legacy_lower_bounds |
| [tests/adversarial/test_adv_cloud_fixes.py](../tests/adversarial/test_adv_cloud_fixes.py) | 439 | test_poisoned_raw_document_does_not_hide_valid_records; test_only_invalid_addressable_raw_records_still_reject; test_batch_checkpoint_is_run_scoped_and_cleanup_refuses_parent; test_latest_bulk_uses_atomic_timestamp_guard_and_keeps_original_fields; test_latest_bulk_never_swallows_partial_rejection; test_native_state_memory_is_bounded_and_invalid_budget_rejects; test_full_profile_isolates_executor_processes_without_starving_batch; test_observer_retries_reads_but_never_replays_writes; test_empty_first_batch_publishes_empty_index_without_refresh_404; test_webhdfs_observer_fails_over_and_revalidates_query_metadata; test_workload_guard_distinguishes_autoscaling_from_degradation; test_readonly_client_accepts_valid_large_reply_but_keeps_finite_budget; test_observer_reads_only_committed_parquet_not_orphan_directory; test_observer_latest_compact_log_applies_deletes_and_uri_decoding; test_hdfs_observer_preserves_committed_offsets_ignoring_empty_orphan; test_observer_rejects_committed_paths_outside_own_dataset; test_committed_empty_truncated_or_corrupt_parquet_never_silently_skipped; test_restart_does_not_accept_other_preexisting_ready_replica; test_hdfs_eventual_poll_retries_transport_but_propagates_committed_corruption; test_webhdfs_selection_403_is_transient_but_authorization_403_remains_failure; test_fresh_storage_audit_rejects_cached_missing_duplicate_and_modified_records |
| [tests/adversarial/test_adv_crawlers.py](../tests/adversarial/test_adv_crawlers.py) | 214 | test_source_http_faults; test_malformed_200; test_apple_valid_unicode; test_missing_titles; test_kworb_fixture; test_kworb_changed_layout; test_kworb_invalid_chart; test_source_failure_isolation; test_comment_repeated_page; test_trends_backoff; test_sink_async_failure; test_jsonl_nonfinite; test_jsonl_path_traversal; test_legacy_fallback_provenance |
| [tests/adversarial/test_adv_deep_dive.py](../tests/adversarial/test_adv_deep_dive.py) | 82 | test_latest_partial_recrawl; test_three_countries; test_real_local_retry; test_real_es_replace_race |
| [tests/adversarial/test_adv_deployment.py](../tests/adversarial/test_adv_deployment.py) | 119 | resources; podspec; test_yaml_resources; test_references; test_master_service_link_port; test_recommend_checkpoint_override; test_deploy_data_dependencies; test_shell_syntax; test_ci_schema_validation; test_python_compile; test_kubernetes_schema |
| [tests/adversarial/test_adv_entities.py](../tests/adversarial/test_adv_entities.py) | 79 | test_key_aliases; test_nonlatin_key_collision; test_version_separation; test_artist_identity; test_legacy_artist_separator; test_legacy_d_stroke; test_legacy_version_collision; test_resolution_order; test_province_song_false_positive; test_count_units |
| [tests/adversarial/test_adv_fix_regressions.py](../tests/adversarial/test_adv_fix_regressions.py) | 145 | test_invalid_snapshot_no_false_departure; test_snapshot_time_tie; test_unicode_identity_and_compatibility; test_separate_liveness_readiness; test_chart_date_strict; test_real_es_cleanup_still_removes_old; test_missing_view_bootstrap; test_synthetic_excluded_from_resolution; test_es_preflight_failure_preserves_data; test_invalid_extra_row_not_promoted; test_legacy_freshness_timezones; test_lifecycle_platform_provenance; test_country_platform_metadata |
| [tests/adversarial/test_adv_insight_resource_limits.py](../tests/adversarial/test_adv_insight_resource_limits.py) | 70 | test_heavy_http_queries_are_bounded_but_health_stays_available; test_snapshot_selection_keeps_tie_order_and_whole_capture; test_snapshot_working_memory_does_not_retain_multiple_full_json_copies |
| [tests/adversarial/test_adv_performance_security.py](../tests/adversarial/test_adv_performance_security.py) | 85 | test_analysis_scaling; test_repeated_analysis; test_archive_permissions; test_long_untrusted_title; test_dashboard_xss |
| [tests/adversarial/test_adv_properties.py](../tests/adversarial/test_adv_properties.py) | 53 | test_jaccard_properties; test_country_duplicate_invariance; test_placement_property; test_unicode_normalization |
| [tests/adversarial/test_adv_real_services.py](../tests/adversarial/test_adv_real_services.py) | 169 | isolated_services; test_real_es_api; test_real_es_partial_bulk; test_real_kafka_duplicate_delivery; test_real_spark_checkpoint; test_full_stack_requires_isolation; test_real_stateful_callback; test_real_master_service_link |
| [tests/adversarial/test_adv_snapshot_regressions.py](../tests/adversarial/test_adv_snapshot_regressions.py) | 23 | test_recrawls_in_same_snapshot_bucket; test_conflicting_rank_one_period |
| [tests/adversarial/test_adv_stream_contracts.py](../tests/adversarial/test_adv_stream_contracts.py) | 123 | test_stateful_batch_full_consumption; test_callback_failure_cleanup; test_es_write_contract; test_es_replace_failed_write; test_concurrent_es_replace; test_view_corruption_visibility; test_local_es_put_path; test_insight_stream_identity |
| [tests/cloud/__init__.py](../tests/cloud/__init__.py) | 1 | — |
| [tests/cloud/agent.py](../tests/cloud/agent.py) | 310 | http; hdfs; checkpoints; committed_parquet_files; hdfs_records; producer; publish; observe; end_offsets; invoke; Handler |
| [tests/cloud/cases.py](../tests/cloud/cases.py) | 12 | case |
| [tests/cloud/conftest.py](../tests/cloud/conftest.py) | 48 | pytest_addoption; pytest_collection_modifyitems; stack; dataset |
| [tests/cloud/data.py](../tests/cloud/data.py) | 58 | Data |
| [tests/cloud/es_gate.py](../tests/cloud/es_gate.py) | 45 | Gate |
| [tests/cloud/harness.py](../tests/cloud/harness.py) | 496 | ObservationUnavailable; process; Harness |
| [tests/cloud/readonly.py](../tests/cloud/readonly.py) | 86 | ReadOnly |
| [tests/cloud/safety.py](../tests/cloud/safety.py) | 71 | SafetyError; Blocked; quantity; sha256; owned; validate_scope; sanitize; poll |
| [tests/cloud/stack.py](../tests/cloud/stack.py) | 167 | resources |
| [tests/cloud/storage_audit.py](../tests/cloud/storage_audit.py) | 18 | assert_fresh_acks |
| [tests/cloud/test_e2e_pipeline.py](../tests/cloud/test_e2e_pipeline.py) | 289 | hits; await_query_offsets; test_deployed_identity_and_isolation; test_actual_crawler_to_api; test_lifecycle_reordering_replay; test_lifecycle_partial_then_backfill; test_playlist_backfill_independent_score; test_country_independent_set_oracle; test_comment_ingestion_without_model_charge; test_actual_dashboard_four_features; test_logical_duplicate_across_partitions; test_late_chart_does_not_regress_latest; test_event_time_windows; test_additive_schema; test_real_batch_catalog; test_batch_rerun_equivalence; test_malformed_poison_pill_isolation |
| [tests/cloud/test_harness_safety.py](../tests/cloud/test_harness_safety.py) | 49 | scope; test_scope_rejects_unsafe_target; test_cleanup_refuses_foreign_resource; test_render_never_creates_billable_storage_or_external_service; test_cpu_units_cannot_bypass_guard |
| [tests/cloud/test_hdfs_checkpoint.py](../tests/cloud/test_hdfs_checkpoint.py) | 65 | checkpoint_resources; test_secondary_checkpoint_preserves_namespace |
| [tests/cloud/test_live_readonly.py](../tests/cloud/test_live_readonly.py) | 107 | live; test_live_api_es_health; test_live_kafka_es_identity; test_live_chart_read_consistency; test_live_four_insights_readable; test_live_worker_stability_precondition; test_live_scheduled_batch_completion |
| [tests/cloud/test_public_sources.py](../tests/cloud/test_public_sources.py) | 70 | BoundedSession; test_live_apple_public_feed; test_live_kworb_public_feed |
| [tests/cloud/test_recovery_performance.py](../tests/cloud/test_recovery_performance.py) | 78 | test_driver_checkpoint_recovery; test_component_restart; test_es_outage; test_dependency_latency |
| [tests/qa_phase1/campaign.py](../tests/qa_phase1/campaign.py) | 168 | git; save; source_hashes; inventory; Recorder; main |
| [tests/qa_phase1/conftest.py](../tests/qa_phase1/conftest.py) | 44 | offline; env |
| [tests/qa_phase1/test_archive_comments.py](../tests/qa_phase1/test_archive_comments.py) | 201 | test_explicit_archive_without_out_test; test_fresh_archive_routes; test_comment_non_object_archive; test_comment_bad_upstream_schema; test_atomic_daily_quota; test_model_evidence_multibatch_and_cache; test_model_error_response; test_utc_date_bounds; test_model_ids_are_exact_integers; test_actual_model_protocol; test_report_single_flight; test_comment_archive_validation_boundary |
| [tests/qa_phase1/test_cloud_oracles.py](../tests/qa_phase1/test_cloud_oracles.py) | 42 | test_observer_topic_contract |
| [tests/qa_phase1/test_comment_storage.py](../tests/qa_phase1/test_comment_storage.py) | 33 | test_comment_database_is_writable_volume |
| [tests/qa_phase1/test_credential_logging.py](../tests/qa_phase1/test_credential_logging.py) | 38 | test_crawler_exception_redacts_configured_key; test_crawler_log_transport_credentials |
| [tests/qa_phase1/test_dashboard_dom.py](../tests/qa_phase1/test_dashboard_dom.py) | 151 | browser; ui; test_four_features_and_evidence; test_stale_feature_response; test_comment_retry_after_failure; test_table_search_pagination |
| [tests/qa_phase1/test_pipeline_properties.py](../tests/qa_phase1/test_pipeline_properties.py) | 175 | test_partial_market_failure; kworb_html; test_kworb_negative_streams; test_kworb_invalid_source_period; chart; test_independent_country_math; test_archive_bad_line_diagnostics; test_raw_analysis_error_is_not_empty; test_playlist_unicode_identity; test_active_country_winner_reference |
| [tests/qa_phase1/test_report_capture.py](../tests/qa_phase1/test_report_capture.py) | 36 | test_result_capture_file_lock |
| [tests/test_comment_topics.py](../tests/test_comment_topics.py) | 45 | test_report_counts_evidence_and_reuses_sample |
| [tests/test_crawlers.py](../tests/test_crawlers.py) | 117 | test_kworb_preserves_native_period_and_country; _Response; _Session; test_youtube_duration_parser; test_youtube_data_api_fallback_mapping; test_youtube_label_title_extracts_performers; test_youtube_chart_falls_back_with_api_key; test_comment_candidates_respect_total_limit |
| [tests/test_dashboard_refresh.py](../tests/test_dashboard_refresh.py) | 109 | test_small_unknown_and_chart_playlists_are_visible_and_deduplicated; test_country_map_combines_non_spotify_sources_without_requiring_same_country_set; test_itunes_schema_and_source_date; test_youtube_country_html_has_real_source_period_and_search_link; test_youtube_html_without_http_charset_preserves_unicode; test_apple_accepts_real_rss_date_formats; test_no_country_dropdown_and_no_country_query_from_dashboard; test_comment_payload_has_song_context_and_generic_categories_are_removed |
| [tests/test_deployment.py](../tests/test_deployment.py) | 54 | test_manifests_parse_and_configmap_files_fit; test_cloud_uses_pipeline_and_country_job; test_pipeline_api_paginates_and_releases_scroll; test_pipeline_failure_never_falls_back_to_archive |
| [tests/test_insights.py](../tests/test_insights.py) | 107 | chart; test_repeated_crawls_not_source_periods; test_lifecycle_trend_and_safe_absence; test_country_same_period_and_full_denominator; test_country_missing_is_null; test_playlist_excludes_mirrors_and_missing_future; test_window_does_not_refresh_old_data; test_real_archive_country_evidence; test_numeric_value_is_not_kafka_envelope; test_api_filters_and_removed_routes; test_playlist_memberships_across_days; test_country_winner_averages_available_sources_and_days |
| [tests/test_stream_checkpoint_config.py](../tests/test_stream_checkpoint_config.py) | 38 | configured_recommend_location; test_recommend_resumes_configured_checkpoint |
| [tests/test_textnorm.py](../tests/test_textnorm.py) | 151 | test_34_provinces; test_old_provinces_cover_google_trends; test_track_key_cross_platform; test_clean_title_and_artists; test_youtube_video_titles; test_match_provinces_accented; test_match_provinces_no_false_positive; test_mention_kinds; test_mention_filters; test_match_provinces_unaccented; test_genre_bucket; test_parse_count |

Số test parametrized/Hypothesis execution không bằng số function. Test cloud còn phụ thuộc markers, scope, flags và môi trường; tên test không chứng minh đã PASS.

### H.3. Tracked files ngoài lịch sử `tmp/`

Mốc source có **2100 tracked paths**, trong đó **1923 dưới tmp/** là lịch sử đã tracked, **177 ngoài tmp/** liệt kê bên dưới. Tài liệu mới này chưa thuộc danh sách Git tại mốc khảo sát. .gitignore không tự loại file đã tracked.

| Path | Phạm vi |
| --- | --- |
| [.env.example](../.env.example) | Root config / dependencies / orchestrator / README |
| [.gitattributes](../.gitattributes) | Root config / dependencies / orchestrator / README |
| [.github/workflows/validate.yml](../.github/workflows/validate.yml) | CI validation |
| [.gitignore](../.gitignore) | Root config / dependencies / orchestrator / README |
| [PROJECT_PLAN.md](../PROJECT_PLAN.md) | Root config / dependencies / orchestrator / README |
| [Projects.pptx.pdf](references/Projects.pptx.pdf) | Tài liệu đề bài/tham khảo đã có; không phải hướng dẫn deploy hiện tại |
| [README.md](../README.md) | Root config / dependencies / orchestrator / README |
| [crawler/common.py](../crawler/common.py) | Crawler / producer / simulator cloud |
| [crawler/requirements.txt](../crawler/requirements.txt) | Crawler / producer / simulator cloud |
| [crawler/run_crawler.py](../crawler/run_crawler.py) | Crawler / producer / simulator cloud |
| [crawler/simulator.py](../crawler/simulator.py) | Crawler / producer / simulator cloud |
| [crawler/src_apple.py](../crawler/src_apple.py) | Crawler / producer / simulator cloud |
| [crawler/src_country_public.py](../crawler/src_country_public.py) | Crawler / producer / simulator cloud |
| [crawler/src_spotify.py](../crawler/src_spotify.py) | Crawler / producer / simulator cloud |
| [crawler/src_trends.py](../crawler/src_trends.py) | Crawler / producer / simulator cloud |
| [crawler/src_youtube.py](../crawler/src_youtube.py) | Crawler / producer / simulator cloud |
| [crawler/src_zing.py](../crawler/src_zing.py) | Crawler / producer / simulator cloud |
| [crawler/survey_asian.py](../crawler/survey_asian.py) | Khảo sát nguồn, không tự chạy trong CronJob chính |
| [crawler/survey_audit_asian.py](../crawler/survey_audit_asian.py) | Khảo sát nguồn, không tự chạy trong CronJob chính |
| [crawler/survey_audit_other_notes.json](../crawler/survey_audit_other_notes.json) | Khảo sát nguồn, không tự chạy trong CronJob chính |
| [crawler/survey_audit_western.py](../crawler/survey_audit_western.py) | Khảo sát nguồn, không tự chạy trong CronJob chính |
| [crawler/survey_audit_western_notes.json](../crawler/survey_audit_western_notes.json) | Khảo sát nguồn, không tự chạy trong CronJob chính |
| [crawler/survey_extra.py](../crawler/survey_extra.py) | Khảo sát nguồn, không tự chạy trong CronJob chính |
| [crawler/survey_other.py](../crawler/survey_other.py) | Khảo sát nguồn, không tự chạy trong CronJob chính |
| [crawler/survey_primary.py](../crawler/survey_primary.py) | Khảo sát nguồn, không tự chạy trong CronJob chính |
| [crawler/survey_realtime_kkbox.py](../crawler/survey_realtime_kkbox.py) | Khảo sát nguồn, không tự chạy trong CronJob chính |
| [crawler/survey_realtime_qq.py](../crawler/survey_realtime_qq.py) | Khảo sát nguồn, không tự chạy trong CronJob chính |
| [crawler/survey_recheck_sources.py](../crawler/survey_recheck_sources.py) | Khảo sát nguồn, không tự chạy trong CronJob chính |
| [crawler/survey_western.py](../crawler/survey_western.py) | Khảo sát nguồn, không tự chạy trong CronJob chính |
| [crawlers/apple_music_charts.py](../crawlers/apple_music_charts.py) | Crawler/offline tools khác schema cloud |
| [crawlers/common.py](../crawlers/common.py) | Crawler/offline tools khác schema cloud |
| [crawlers/google_trends_pytrends.py](../crawlers/google_trends_pytrends.py) | Crawler/offline tools khác schema cloud |
| [crawlers/spotify_chart_csv.py](../crawlers/spotify_chart_csv.py) | Crawler/offline tools khác schema cloud |
| [crawlers/spotify_recent.py](../crawlers/spotify_recent.py) | Crawler/offline tools khác schema cloud |
| [crawlers/system_event_producer.py](../crawlers/system_event_producer.py) | Crawler/offline tools khác schema cloud |
| [crawlers/youtube.py](../crawlers/youtube.py) | Crawler/offline tools khác schema cloud |
| [crawlers/zing_chart_unofficial.py](../crawlers/zing_chart_unofficial.py) | Crawler/offline tools khác schema cloud |
| [docs/01-mo-ta-du-an.md](../docs/01-mo-ta-du-an.md) | Tài liệu; phân biệt hiện hành và tham chiếu |
| [docs/02-kien-truc.md](../docs/02-kien-truc.md) | Tài liệu; phân biệt hiện hành và tham chiếu |
| [docs/03-trien-khai.md](../docs/03-trien-khai.md) | Tài liệu; phân biệt hiện hành và tham chiếu |
| [docs/04-kiem-thu.md](../docs/04-kiem-thu.md) | Tài liệu; phân biệt hiện hành và tham chiếu |
| [docs/05-du-lieu-va-schema.md](../docs/05-du-lieu-va-schema.md) | Tài liệu; phân biệt hiện hành và tham chiếu |
| [docs/06-bao-cao-du-lieu-crawl.md](../docs/06-bao-cao-du-lieu-crawl.md) | Tài liệu; phân biệt hiện hành và tham chiếu |
| [docs/07-y-tuong-phan-tich-du-lieu-crawl.md](../docs/07-y-tuong-phan-tich-du-lieu-crawl.md) | Tài liệu; phân biệt hiện hành và tham chiếu |
| [docs/09-four-features-implementation.md](../docs/09-four-features-implementation.md) | Tài liệu; phân biệt hiện hành và tham chiếu |
| [docs/15-trien-khai-tai-khoan-gcp-khac.md](../docs/15-trien-khai-tai-khoan-gcp-khac.md) | Tài liệu; phân biệt hiện hành và tham chiếu |
| [docs/16-cap-nhat-music-pulse-2026-11-10.md](../docs/16-cap-nhat-music-pulse-2026-11-10.md) | Tài liệu; phân biệt hiện hành và tham chiếu |
| [docs/17-tam-dung-va-bat-lai-gke.md](../docs/17-tam-dung-va-bat-lai-gke.md) | Tài liệu; phân biệt hiện hành và tham chiếu |
| [input/spotify_vn.csv](../input/spotify_vn.csv) | Dữ liệu mẫu/offline đã tracked, không mặc định live |
| [input/zing_chart.json](../input/zing_chart.json) | Dữ liệu mẫu/offline đã tracked, không mặc định live |
| [k8s/00-namespace.yaml](../k8s/00-namespace.yaml) | Manifest / cấu hình cluster |
| [k8s/01-config.yaml](../k8s/01-config.yaml) | Manifest / cấu hình cluster |
| [k8s/10-kafka.yaml](../k8s/10-kafka.yaml) | Manifest / cấu hình cluster |
| [k8s/11-kafka-topics.yaml](../k8s/11-kafka-topics.yaml) | Manifest / cấu hình cluster |
| [k8s/20-hdfs.yaml](../k8s/20-hdfs.yaml) | Manifest / cấu hình cluster |
| [k8s/21-hdfs-checkpoint.yaml](../k8s/21-hdfs-checkpoint.yaml) | Manifest / cấu hình cluster |
| [k8s/30-elasticsearch.yaml](../k8s/30-elasticsearch.yaml) | Manifest / cấu hình cluster |
| [k8s/31-es-setup.yaml](../k8s/31-es-setup.yaml) | Manifest / cấu hình cluster |
| [k8s/40-spark-cluster.yaml](../k8s/40-spark-cluster.yaml) | Manifest / cấu hình cluster |
| [k8s/41-speed-layer.yaml](../k8s/41-speed-layer.yaml) | Manifest / cấu hình cluster |
| [k8s/42-batch-jobs.yaml](../k8s/42-batch-jobs.yaml) | Manifest / cấu hình cluster |
| [k8s/50-crawlers.yaml](../k8s/50-crawlers.yaml) | Manifest / cấu hình cluster |
| [k8s/51-simulator.yaml](../k8s/51-simulator.yaml) | Manifest / cấu hình cluster |
| [k8s/52-bootstrap-jobs.yaml](../k8s/52-bootstrap-jobs.yaml) | Manifest / cấu hình cluster |
| [k8s/53-country-charts.yaml](../k8s/53-country-charts.yaml) | Manifest / cấu hình cluster |
| [k8s/60-serving.yaml](../k8s/60-serving.yaml) | Manifest / cấu hình cluster |
| [k8s/optional/kibana.yaml](../k8s/optional/kibana.yaml) | Hạ tầng tùy chọn, không mặc định deploy |
| [k8s/profiles/full/30-elasticsearch.yaml](../k8s/profiles/full/30-elasticsearch.yaml) | Profile hạ tầng thay thế base |
| [local/inspect_crawl.py](../local/inspect_crawl.py) | Tool local, có tool ghi dữ liệu khi chạy |
| [local/load_es_out.py](../local/load_es_out.py) | Tool local, có tool ghi dữ liệu khi chạy |
| [local/replay_jsonl.py](../local/replay_jsonl.py) | Tool local, có tool ghi dữ liệu khi chạy |
| [local/seed_lake.py](../local/seed_lake.py) | Tool local, có tool ghi dữ liệu khi chạy |
| [output/apple_music_chart_vn.jsonl](../output/apple_music_chart_vn.jsonl) | Dữ liệu mẫu/offline đã tracked, không mặc định live |
| [output/canonical_tracks.jsonl](../output/canonical_tracks.jsonl) | Dữ liệu mẫu/offline đã tracked, không mặc định live |
| [output/google_trends_regions.jsonl](../output/google_trends_regions.jsonl) | Dữ liệu mẫu/offline đã tracked, không mặc định live |
| [output/province_interest.jsonl](../output/province_interest.jsonl) | Dữ liệu mẫu/offline đã tracked, không mặc định live |
| [output/spotify_chart_VN.jsonl](../output/spotify_chart_VN.jsonl) | Dữ liệu mẫu/offline đã tracked, không mặc định live |
| [output/user_events.jsonl](../output/user_events.jsonl) | Dữ liệu mẫu/offline đã tracked, không mặc định live |
| [output/youtube_VN.jsonl](../output/youtube_VN.jsonl) | Dữ liệu mẫu/offline đã tracked, không mặc định live |
| [output/zing_chart_vn.jsonl](../output/zing_chart_vn.jsonl) | Dữ liệu mẫu/offline đã tracked, không mặc định live |
| [pipeline/entity_resolution.py](../pipeline/entity_resolution.py) | Phân tích/entity offline |
| [pipeline/province_interest.py](../pipeline/province_interest.py) | Phân tích/entity offline |
| [pytest.ini](../pytest.ini) | Root config / dependencies / orchestrator / README |
| [requirements-dev.txt](../requirements-dev.txt) | Root config / dependencies / orchestrator / README |
| [requirements.txt](../requirements.txt) | Root config / dependencies / orchestrator / README |
| [run_all.py](../run_all.py) | Root config / dependencies / orchestrator / README |
| [schemas/canonical_track.json](../schemas/canonical_track.json) | Ví dụ cấu trúc JSON offline, không phải validator |
| [schemas/user_event.json](../schemas/user_event.json) | Ví dụ cấu trúc JSON offline, không phải validator |
| [scripts/analyze-realtime-audit.py](../scripts/analyze-realtime-audit.py) | Deploy/crawl/audit/test tools; xem phạm vi từng script |
| [scripts/bootstrap-data.sh](../scripts/bootstrap-data.sh) | Deploy/crawl/audit/test tools; xem phạm vi từng script |
| [scripts/country_additional_normalizer.py](../scripts/country_additional_normalizer.py) | Deploy/crawl/audit/test tools; xem phạm vi từng script |
| [scripts/country_kkbox_parser.py](../scripts/country_kkbox_parser.py) | Deploy/crawl/audit/test tools; xem phạm vi từng script |
| [scripts/country_rias_parser.py](../scripts/country_rias_parser.py) | Deploy/crawl/audit/test tools; xem phạm vi từng script |
| [scripts/crawl-country-additional.py](../scripts/crawl-country-additional.py) | Deploy/crawl/audit/test tools; xem phạm vi từng script |
| [scripts/crawl-country-feasibility.py](../scripts/crawl-country-feasibility.py) | Deploy/crawl/audit/test tools; xem phạm vi từng script |
| [scripts/crawl-platform-survey.py](../scripts/crawl-platform-survey.py) | Deploy/crawl/audit/test tools; xem phạm vi từng script |
| [scripts/deploy.sh](../scripts/deploy.sh) | Deploy/crawl/audit/test tools; xem phạm vi từng script |
| [scripts/import-insight-archive.py](../scripts/import-insight-archive.py) | Deploy/crawl/audit/test tools; xem phạm vi từng script |
| [scripts/run-cloud-tests.py](../scripts/run-cloud-tests.py) | Deploy/crawl/audit/test tools; xem phạm vi từng script |
| [scripts/run.ps1](../scripts/run.ps1) | Deploy/crawl/audit/test tools; xem phạm vi từng script |
| [scripts/update-code.sh](../scripts/update-code.sh) | Deploy/crawl/audit/test tools; xem phạm vi từng script |
| [serving/api.py](../serving/api.py) | Backend hiện hành |
| [serving/comment_topics.py](../serving/comment_topics.py) | Backend hiện hành |
| [serving/es_setup.py](../serving/es_setup.py) | Backend hiện hành |
| [serving/insights.py](../serving/insights.py) | Backend hiện hành |
| [serving/requirements.txt](../serving/requirements.txt) | Backend hiện hành |
| [serving/static/insights.css](../serving/static/insights.css) | Asset UI hiện hành |
| [serving/static/insights.html](../serving/static/insights.html) | Asset UI hiện hành |
| [serving/static/insights.js](../serving/static/insights.js) | Asset UI hiện hành |
| [serving/static/world.json](../serving/static/world.json) | Asset UI hiện hành |
| [shared/__init__.py](../shared/__init__.py) | Metadata và chuẩn hóa dùng chung |
| [shared/provinces.py](../shared/provinces.py) | Metadata và chuẩn hóa dùng chung |
| [shared/textnorm.py](../shared/textnorm.py) | Metadata và chuẩn hóa dùng chung |
| [spark/batch_similarity.py](../spark/batch_similarity.py) | Spark streaming/batch/support |
| [spark/batch_views.py](../spark/batch_views.py) | Spark streaming/batch/support |
| [spark/jobs_common.py](../spark/jobs_common.py) | Spark streaming/batch/support |
| [spark/speed_layer.py](../spark/speed_layer.py) | Spark streaming/batch/support |
| [spark/submit.sh](../spark/submit.sh) | Spark streaming/batch/support |
| [tests/CLOUD_E2E_TEST_MATRIX.md](../tests/CLOUD_E2E_TEST_MATRIX.md) | Kiểm thử / fixture / thiết kế test |
| [tests/CLOUD_TEST_DESIGN.md](../tests/CLOUD_TEST_DESIGN.md) | Kiểm thử / fixture / thiết kế test |
| [tests/CLOUD_TEST_ENVIRONMENT.md](../tests/CLOUD_TEST_ENVIRONMENT.md) | Kiểm thử / fixture / thiết kế test |
| [tests/TEST_DESIGN.md](../tests/TEST_DESIGN.md) | Kiểm thử / fixture / thiết kế test |
| [tests/TEST_MATRIX.md](../tests/TEST_MATRIX.md) | Kiểm thử / fixture / thiết kế test |
| [tests/adversarial/CASE_CATALOG.json](../tests/adversarial/CASE_CATALOG.json) | Kiểm thử / fixture / thiết kế test |
| [tests/adversarial/__init__.py](../tests/adversarial/__init__.py) | Kiểm thử / fixture / thiết kế test |
| [tests/adversarial/conftest.py](../tests/adversarial/conftest.py) | Kiểm thử / fixture / thiết kế test |
| [tests/adversarial/requirements.txt](../tests/adversarial/requirements.txt) | Kiểm thử / fixture / thiết kế test |
| [tests/adversarial/spark_checkpoint_probe.py](../tests/adversarial/spark_checkpoint_probe.py) | Kiểm thử / fixture / thiết kế test |
| [tests/adversarial/spark_state_probe.py](../tests/adversarial/spark_state_probe.py) | Kiểm thử / fixture / thiết kế test |
| [tests/adversarial/support.py](../tests/adversarial/support.py) | Kiểm thử / fixture / thiết kế test |
| [tests/adversarial/test_adv_analytics.py](../tests/adversarial/test_adv_analytics.py) | Kiểm thử / fixture / thiết kế test |
| [tests/adversarial/test_adv_api.py](../tests/adversarial/test_adv_api.py) | Kiểm thử / fixture / thiết kế test |
| [tests/adversarial/test_adv_cloud_fixes.py](../tests/adversarial/test_adv_cloud_fixes.py) | Kiểm thử / fixture / thiết kế test |
| [tests/adversarial/test_adv_crawlers.py](../tests/adversarial/test_adv_crawlers.py) | Kiểm thử / fixture / thiết kế test |
| [tests/adversarial/test_adv_deep_dive.py](../tests/adversarial/test_adv_deep_dive.py) | Kiểm thử / fixture / thiết kế test |
| [tests/adversarial/test_adv_deployment.py](../tests/adversarial/test_adv_deployment.py) | Kiểm thử / fixture / thiết kế test |
| [tests/adversarial/test_adv_entities.py](../tests/adversarial/test_adv_entities.py) | Kiểm thử / fixture / thiết kế test |
| [tests/adversarial/test_adv_fix_regressions.py](../tests/adversarial/test_adv_fix_regressions.py) | Kiểm thử / fixture / thiết kế test |
| [tests/adversarial/test_adv_insight_resource_limits.py](../tests/adversarial/test_adv_insight_resource_limits.py) | Kiểm thử / fixture / thiết kế test |
| [tests/adversarial/test_adv_performance_security.py](../tests/adversarial/test_adv_performance_security.py) | Kiểm thử / fixture / thiết kế test |
| [tests/adversarial/test_adv_properties.py](../tests/adversarial/test_adv_properties.py) | Kiểm thử / fixture / thiết kế test |
| [tests/adversarial/test_adv_real_services.py](../tests/adversarial/test_adv_real_services.py) | Kiểm thử / fixture / thiết kế test |
| [tests/adversarial/test_adv_snapshot_regressions.py](../tests/adversarial/test_adv_snapshot_regressions.py) | Kiểm thử / fixture / thiết kế test |
| [tests/adversarial/test_adv_stream_contracts.py](../tests/adversarial/test_adv_stream_contracts.py) | Kiểm thử / fixture / thiết kế test |
| [tests/cloud/__init__.py](../tests/cloud/__init__.py) | Kiểm thử / fixture / thiết kế test |
| [tests/cloud/agent.py](../tests/cloud/agent.py) | Kiểm thử / fixture / thiết kế test |
| [tests/cloud/cases.py](../tests/cloud/cases.py) | Kiểm thử / fixture / thiết kế test |
| [tests/cloud/conftest.py](../tests/cloud/conftest.py) | Kiểm thử / fixture / thiết kế test |
| [tests/cloud/data.py](../tests/cloud/data.py) | Kiểm thử / fixture / thiết kế test |
| [tests/cloud/es_gate.py](../tests/cloud/es_gate.py) | Kiểm thử / fixture / thiết kế test |
| [tests/cloud/harness.py](../tests/cloud/harness.py) | Kiểm thử / fixture / thiết kế test |
| [tests/cloud/readonly.py](../tests/cloud/readonly.py) | Kiểm thử / fixture / thiết kế test |
| [tests/cloud/safety.py](../tests/cloud/safety.py) | Kiểm thử / fixture / thiết kế test |
| [tests/cloud/stack.py](../tests/cloud/stack.py) | Kiểm thử / fixture / thiết kế test |
| [tests/cloud/storage_audit.py](../tests/cloud/storage_audit.py) | Kiểm thử / fixture / thiết kế test |
| [tests/cloud/test_e2e_pipeline.py](../tests/cloud/test_e2e_pipeline.py) | Kiểm thử / fixture / thiết kế test |
| [tests/cloud/test_harness_safety.py](../tests/cloud/test_harness_safety.py) | Kiểm thử / fixture / thiết kế test |
| [tests/cloud/test_hdfs_checkpoint.py](../tests/cloud/test_hdfs_checkpoint.py) | Kiểm thử / fixture / thiết kế test |
| [tests/cloud/test_live_readonly.py](../tests/cloud/test_live_readonly.py) | Kiểm thử / fixture / thiết kế test |
| [tests/cloud/test_public_sources.py](../tests/cloud/test_public_sources.py) | Kiểm thử / fixture / thiết kế test |
| [tests/cloud/test_recovery_performance.py](../tests/cloud/test_recovery_performance.py) | Kiểm thử / fixture / thiết kế test |
| [tests/qa_phase1/campaign.py](../tests/qa_phase1/campaign.py) | Kiểm thử / fixture / thiết kế test |
| [tests/qa_phase1/conftest.py](../tests/qa_phase1/conftest.py) | Kiểm thử / fixture / thiết kế test |
| [tests/qa_phase1/test_archive_comments.py](../tests/qa_phase1/test_archive_comments.py) | Kiểm thử / fixture / thiết kế test |
| [tests/qa_phase1/test_cloud_oracles.py](../tests/qa_phase1/test_cloud_oracles.py) | Kiểm thử / fixture / thiết kế test |
| [tests/qa_phase1/test_comment_storage.py](../tests/qa_phase1/test_comment_storage.py) | Kiểm thử / fixture / thiết kế test |
| [tests/qa_phase1/test_credential_logging.py](../tests/qa_phase1/test_credential_logging.py) | Kiểm thử / fixture / thiết kế test |
| [tests/qa_phase1/test_dashboard_dom.py](../tests/qa_phase1/test_dashboard_dom.py) | Kiểm thử / fixture / thiết kế test |
| [tests/qa_phase1/test_pipeline_properties.py](../tests/qa_phase1/test_pipeline_properties.py) | Kiểm thử / fixture / thiết kế test |
| [tests/qa_phase1/test_report_capture.py](../tests/qa_phase1/test_report_capture.py) | Kiểm thử / fixture / thiết kế test |
| [tests/test_comment_topics.py](../tests/test_comment_topics.py) | Kiểm thử / fixture / thiết kế test |
| [tests/test_crawlers.py](../tests/test_crawlers.py) | Kiểm thử / fixture / thiết kế test |
| [tests/test_dashboard_refresh.py](../tests/test_dashboard_refresh.py) | Kiểm thử / fixture / thiết kế test |
| [tests/test_deployment.py](../tests/test_deployment.py) | Kiểm thử / fixture / thiết kế test |
| [tests/test_insights.py](../tests/test_insights.py) | Kiểm thử / fixture / thiết kế test |
| [tests/test_stream_checkpoint_config.py](../tests/test_stream_checkpoint_config.py) | Kiểm thử / fixture / thiết kế test |
| [tests/test_textnorm.py](../tests/test_textnorm.py) | Kiểm thử / fixture / thiết kế test |

### H.4. Kiến trúc frontend trong JavaScript

| Function declaration | Dòng JS |
| --- | --- |
| params | 12 |
| api | 13 |
| link | 14 |
| song | 15 |
| listen | 16 |
| badge | 17 |
| table | 18 |
| notice | 19 |
| empty | 20 |
| stats | 21 |
| chartName | 22 |
| sparkline | 23 |
| panelHead | 24 |
| map | 25 |
| countryPlaceholder | 26 |
| countryDetail | 31 |
| countryWorkspace | 54 |
| home | 62 |
| playlistDetails | 91 |
| lifecycleTable | 92 |
| renderReport | 93 |
| comments | 111 |
| load | 129 |
| navigate | 154 |

Callbacks/arrow functions nằm trong các function trên hoặc top-level; bảng là function declarations, không phải parser JS hoàn chỉnh.

## Phụ lục I — Dependencies, scripts và hồ sơ kiểm chứng

### `requirements.txt`

```text
requests>=2.32
python-dotenv>=1.0
kafka-python>=2.0
pytrends>=4.9.2
```

### `crawler/requirements.txt`

```text
requests==2.32.5
kafka-python==2.3.2
youtube-comment-downloader==0.1.83
```

### `serving/requirements.txt`

```text
fastapi==0.141.1
uvicorn==0.54.0
httpx==0.28.1
```

### `requirements-dev.txt`

```text
-r crawler/requirements.txt
-r serving/requirements.txt
pytest>=8,<10
PyYAML>=6,<7
-r tests/adversarial/requirements.txt
```

### `tests/adversarial/requirements.txt`

```text
# Install the selected source revision's requirements-dev.txt first.
hypothesis==6.170.15
pytest-cov==7.1.0
psutil==7.2.2
kubernetes-validate==1.37.0
python-dotenv==1.2.4
# Optional real browser DOM test:
playwright>=1.50,<2
```

### Shell/PowerShell entry points

| Entry | Tác dụng | Tác động nếu thực thi |
| --- | --- | --- |
| scripts/deploy.sh | Dựng stack theo profile vào context hiện hành | Apply nhiều resource, tạo PVC, có thể thay cấu hình/init jobs |
| scripts/update-code.sh | Nạp CMaps và restart app workloads | Đổi code live, gián đoạn ngắn; không tạo cluster |
| scripts/bootstrap-data.sh | Crawl/backfill/Trends/batch ban đầu | Tạo/xóa Jobs tên cố định, ghi nhiều dữ liệu, có fixed wait 90 giây |
| scripts/run.ps1 | Gọi Git Bash scripts từ PowerShell | Thừa hưởng tác động script được gọi |
| spark/submit.sh | Spark client-mode submit dùng env của pod | Khởi chạy app Spark và có thể ghi state/output |
| scripts/run-cloud-tests.py | Chọn offline/readonly/E2E/reliability | Tùy mode; cloud bắt buộc scope, destructive opt-in |
| run_all.py | Orchestrator offline | Ghi output local, có network crawler |

`bootstrap-data.sh` có fixed sleep trước batch, vì vậy vẫn phải kiểm HDFS ingest/progress thực tế nếu chạy; sleep hết không bảo đảm dữ liệu đã đồng bộ. Không có script deploy.ps1 trong inventory hiện tại; wrapper Windows thực sự là `scripts/run.ps1`.

### Bằng chứng cục bộ để chủ dự án lưu riêng

| Path / nhóm | Nội dung | Có trong Git mặc định? |
| --- | --- | --- |
| qa_artifacts/pre-push-full.xml | 542 tests, 493 pass, 49 skip, 0 fail; JUnit time 43.227 giây | Không |
| qa_artifacts/project-documentation/source.json | Inventory source/manifests lúc soạn | Không |
| qa_artifacts/project-documentation/cloud.json | Snapshot read-only đã whitelist, không đọc Secret values | Không |
| qa_artifacts/project-documentation/prune-static-dry-run.json | Server dry-run xóa đúng ba key cũ | Không |
| qa_artifacts/project-documentation/prune-static-apply.json | Receipt apply và SHA-256 trước/sau | Không |
| qa_artifacts/project-documentation/prune-static-verification.json | HTTP 200/404 từng replica | Không |
| test_reports/cloud_power/api-memory-fix-20261110T162313Z/ | Identity, requests, memory samples trước/sau OOM fix | Không |
| test_reports/cloud_power/spark-checkpoint-fix-20261110T114405Z/ | Chứng cứ checkpoint/commit progress thời điểm sửa | Không |
| test_reports/cloud_fixes/ | Recovery/checkpoint/full-profile/batch verification lịch sử | Không |
| tests/TEST_MATRIX.md, TEST_DESIGN.md và CLOUD_* | Thiết kế/invariants/môi trường/giới hạn của các chiến dịch | Có |

Không gửi nguyên thư mục reports/backup cho đồng nghiệp mà chưa rà dữ liệu nhạy cảm. Tài liệu này đã tóm tắt các kết quả cần bàn giao; links tới file ignored chỉ là đường lưu cục bộ cho chủ dự án, không hứa người clone sẽ có chúng.

## Phụ lục J — Quy trình dựng trên tài khoản GCP khác

Bản quy trình từ `docs/15-trien-khai-tai-khoan-gcp-khac.md`, đưa vào file này để đọc độc lập. Không thực thi lệnh khi chỉ đang đọc. Nguồn trong cùng repository có thể được cập nhật sau mốc tài liệu; kiểm lại context/quyền/chi phí trước thao tác.

Đối chiếu mã tại máy ngày **10/11/2026**. Đây là hướng dẫn dựng **hệ thống mới**: tài khoản mới → project mới → GKE mới → code hiện tại → crawl lại dữ liệu. Không chuyển Billing, khóa API hoặc dữ liệu lịch sử của cụm cũ.

Tất cả lệnh bên dưới chạy trong **Google Cloud Shell**, không chạy bằng PowerShell trên laptop. Tài liệu này chưa được thực thi trên một tài khoản mới; các script và cấu hình được đối chiếu với source hiện tại. Không có tài nguyên cloud mới nào được tạo khi soạn hướng dẫn.

### 1. Đăng nhập tài khoản mới, tạo project và bật Billing

1. Mở cửa sổ trình duyệt riêng hoặc ẩn danh để tránh nhầm tài khoản.
2. Vào [Google Cloud Console](https://console.cloud.google.com/), đăng nhập tài khoản nhận bàn giao.
3. Bấm ô chọn project cạnh logo → **New Project** → đặt tên, ví dụ `Music Pulse Demo` → **Create**.
4. Ghi **Project ID** của project vừa tạo. Không dùng `trendtoplaylist`: đó là project cũ.
5. Vào **Billing**, tạo hoặc chọn Billing account đang hoạt động rồi liên kết với project mới. Project cần Billing hoạt động để dùng GKE. [Hướng dẫn Billing của Google](https://docs.cloud.google.com/billing/docs/how-to/modify-project).

Nếu tài khoản đủ điều kiện có thể đăng ký [Free Trial](https://cloud.google.com/free); kiểm tra credit và ngày hết hạn trong Billing, không mặc định đổi email là có ưu đãi mới. Nếu thẻ bị declined hoặc Billing closed thì xử lý Billing trước, không tiếp tục tạo cluster. [Điều kiện trial](https://docs.cloud.google.com/free/docs/free-cloud-features).

### 2. Mở Cloud Shell và chọn project

Bấm biểu tượng **`>_`** góc trên bên phải Console, gần chuông. Nếu không thấy, vào [Cloud Shell](https://shell.cloud.google.com/). Bấm **Authorize** khi được hỏi.

Thay đúng Project ID ở dòng đầu rồi dán cả khối:

```bash
export MUSIC_PROJECT_ID="DIEN_PROJECT_ID_MOI"
export MUSIC_ZONE="asia-southeast1-b"
export MUSIC_CLUSTER="music"

gcloud config set project "$MUSIC_PROJECT_ID"
gcloud auth list --filter=status:ACTIVE
gcloud billing projects describe "$MUSIC_PROJECT_ID"
```

Phải thấy email tài khoản mới và `billingEnabled: true`. Tên cụm `music` có thể giống cụm cũ vì project khác nhau.

Lưu các biến không chứa bí mật để dùng ở tab sau:

```bash
printf 'export MUSIC_PROJECT_ID=%q\nexport MUSIC_ZONE=%q\nexport MUSIC_CLUSTER=%q\n' \
  "$MUSIC_PROJECT_ID" "$MUSIC_ZONE" "$MUSIC_CLUSTER" > "$HOME/music-project.env"
```

Trong **mỗi tab Cloud Shell mới** chạy `source "$HOME/music-project.env"` trước khi dùng các biến trên.

### 3. Bật API và tạo danh tính cho node

```bash
gcloud services enable compute.googleapis.com container.googleapis.com iam.googleapis.com \
  --project="$MUSIC_PROJECT_ID"

gcloud iam service-accounts create music-gke-nodes \
  --display-name="Music Pulse GKE nodes" --project="$MUSIC_PROJECT_ID"

export MUSIC_NODE_SA="music-gke-nodes@${MUSIC_PROJECT_ID}.iam.gserviceaccount.com"
gcloud projects add-iam-policy-binding "$MUSIC_PROJECT_ID" \
  --member="serviceAccount:${MUSIC_NODE_SA}" \
  --role="roles/container.defaultNodeServiceAccount" --condition=None
```

Nếu service account đã tồn tại trong project mới thì dùng lại, không tạo trùng. Với tài khoản tổ chức, cần người quản trị cấp quyền tạo cụm, tạo/gán service account và dùng service account node; không tự cấp Editor để vượt lỗi quyền. Không cần tải khóa JSON cho service account. [Cấu hình node service account](https://docs.cloud.google.com/kubernetes-engine/security/configure-node-service-accounts).

### 4. Tạo cụm GKE mới

**Bước này bắt đầu tạo tài nguyên tính phí hoặc tiêu hao credit.** Cấu hình cùng quy mô demo đang dùng: 3 máy `e2-standard-4`, mỗi máy 4 vCPU/16GB RAM, boot disk 50GB; các PVC dữ liệu sẽ được tạo thêm khi deploy. Kiểm tra quota CPU và đĩa ở Singapore trước; thiếu quota thì dừng để xử lý, không giảm máy tùy ý vì các dịch vụ có thể không đủ chỗ.

```bash
gcloud container clusters create "$MUSIC_CLUSTER" \
  --project="$MUSIC_PROJECT_ID" \
  --zone="$MUSIC_ZONE" \
  --node-locations="$MUSIC_ZONE" \
  --num-nodes=3 \
  --machine-type=e2-standard-4 \
  --disk-type=pd-standard \
  --disk-size=50 \
  --release-channel=regular \
  --service-account="$MUSIC_NODE_SA"
```

Đợi `RUNNING`, rồi kết nối:

```bash
gcloud container clusters get-credentials "$MUSIC_CLUSTER" \
  --project="$MUSIC_PROJECT_ID" --zone="$MUSIC_ZONE"
kubectl config current-context
kubectl get nodes
```

Context phải chứa **Project ID mới** và phải có 3 node `Ready`. `get-credentials` đổi context hiện hành; kiểm tra trước mỗi lần deploy. Nếu tổ chức không có VPC `default`, cần network/subnet phù hợp do quản trị viên cung cấp. [Tạo cụm zonal](https://docs.cloud.google.com/kubernetes-engine/docs/how-to/creating-a-zonal-cluster), [kết nối kubectl](https://docs.cloud.google.com/kubernetes-engine/docs/how-to/cluster-access-for-kubectl).

### 5. Đưa đúng code mới lên Cloud Shell

Nhánh `dev` được cập nhật kèm tài liệu này có giao diện mới, nguồn crawl bổ sung và bản sửa API hết RAM. Với một thư mục Cloud Shell mới, có thể lấy code bằng Git:

```bash
cd "$HOME"
git clone --branch dev --single-branch https://github.com/Exceptional-Khoi/Trend2Playlist.git trend2playlist-gcp
cd "$HOME/trend2playlist-gcp"
git rev-parse HEAD
```

Ghi commit SHA và đối chiếu SHA người bàn giao cung cấp. Sau đó bỏ qua phần upload/giải nén, chạy bước chuẩn hóa xuống dòng bên dưới rồi sang mục 6.

Nếu nhận bàn giao bằng ZIP: **`Trend2Playlist-GCP-current-2026-11-10.zip`** nằm trong `handover/` trên máy người bàn giao, được gửi riêng chứ không đưa lên Git. Gói không có `.env`, `.git`, dữ liệu crawl, kubeconfig hay khóa tài khoản.

Không chỉ `git clone dev` nếu các thay đổi hiện tại chưa được commit/push: giao diện có thể quay về bản cũ. Sau khi đã bàn giao bằng Git, có thể clone đúng commit được người bàn giao xác nhận thay cho ZIP.

Trong Cloud Shell, bấm **⋮ → Upload file**, chọn ZIP. Sau upload:

```bash
cd "$HOME"
unzip Trend2Playlist-GCP-current-2026-11-10.zip
cd "$HOME/trend2playlist-gcp"

## File có thể xuất phát từ Windows; chuẩn hóa xuống dòng của shell scripts.
find scripts spark -type f -name '*.sh' -exec sed -i 's/\r$//' {} +
chmod +x scripts/*.sh spark/submit.sh
```

Đây là thư mục mới cho lần dựng đầu; không giải nén đè một checkout đang có chỉnh sửa. `HANDOVER_MANIFEST.json` trong gói ghi SHA256 từng file để đối chiếu phiên bản.

### 6. Deploy toàn bộ hệ thống

Đầu tiên có thể tạo `.env` rỗng từ mẫu; không chép `.env` của người khác:

```bash
cp .env.example .env
kubectl config current-context
PROFILE=full bash scripts/deploy.sh
```

Chờ script hoàn tất. Code đi vào ConfigMap, dùng các image nền đã khai báo; không cần build image ứng dụng riêng. Script dựng Kafka, HDFS và checkpoint service, Elasticsearch, Spark master/worker/streaming, API và các lịch crawl/batch. Profile `full` có cấu hình worker và RAM API phù hợp với quy mô này.

```bash
kubectl -n music get pods
kubectl -n music get pvc
kubectl -n music rollout status deployment/music-api --timeout=10m
kubectl -n music rollout status deployment/speed-layer --timeout=15m
kubectl -n music logs deployment/speed-layer --tail=60
```

Các dịch vụ phải Ready, PVC phải `Bound`. Streaming hiện có các query `ingest_raw`, `insight_raw`, `comment_samples`, `rt_plays`, `rt_mentions`, `rt_charts`, `recommend` khi bật đủ cấu hình mặc định. Cụm mới tạo checkpoint riêng từ dữ liệu mới; không copy checkpoint hỏng hoặc đường khôi phục riêng của cluster cũ.

Nếu bị ngắt giữa chừng, xem trạng thái resource và lỗi trước khi chạy lại toàn bộ deploy. Script có tạo lại Job init; không dùng nó để “bật web” mỗi lần mở máy.

### 7. Crawl dữ liệu cho dashboard hiện tại

Cluster mới ban đầu không có lịch sử. Bốn tính năng hiện tại là **Thứ hạng bài hát / Bài hát trong playlist / Bản đồ âm nhạc / Khán giả nói gì?**; không cần sinh 150.000 sự kiện nghe giả lập để các tab này có dữ liệu.

```bash
export MUSIC_RUN="$(date -u +%Y%m%d%H%M%S)"
kubectl -n music create job --from=cronjob/crawl-charts "first-charts-$MUSIC_RUN"
kubectl -n music create job --from=cronjob/crawl-playlists "first-playlists-$MUSIC_RUN"
kubectl -n music create job --from=cronjob/crawl-countries "first-countries-$MUSIC_RUN"
kubectl -n music get jobs
```

Để lấy bình luận, chạy sau khi charts đã có dữ liệu và Spark đang xử lý:

```bash
kubectl -n music create job --from=cronjob/crawl-comments "first-comments-$MUSIC_RUN"
kubectl -n music get jobs
```

Lượt crawl bình luận theo cấu hình hiện tại có 3 shard, tối đa 60 video trong cấu hình crawler; có thể mất nhiều phút hoặc bị nguồn giới hạn. Xem log:

```bash
kubectl -n music logs "job/first-countries-$MUSIC_RUN" --tail=30
kubectl -n music logs "job/first-comments-$MUSIC_RUN" --tail=30
kubectl -n music logs deployment/speed-layer --tail=40
```

Job Indexed có nhiều pod; lệnh logs có thể chỉ chọn một pod, cần `get pods` để xem các shard khác. Đợi Spark ghi ES rồi bấm **Khám phá**. Một số nước/nguồn có thể chưa lấy được; không mặc định cụm mới ngay lập tức có đủ 76 nước như ảnh cụm cũ. Vòng đời cần nhiều kỳ nguồn, không tự tạo đủ lịch sử bằng cách crawl lại cùng kỳ.

`scripts/bootstrap-data.sh` là bootstrap rộng hơn có backfill nghe giả lập, Trends và batch; chỉ dùng nếu thực sự cần luồng legacy đó. Không chạy nhiều bootstrap đồng thời; script có xóa/tạo lại các Job tên cố định.

### 8. Mở web trên tài khoản mới

Trong **tab Cloud Shell riêng**:

```bash
source "$HOME/music-project.env"
gcloud container clusters get-credentials "$MUSIC_CLUSTER" \
  --project="$MUSIC_PROJECT_ID" --zone="$MUSIC_ZONE"
kubectl -n music port-forward --address=0.0.0.0 svc/music-api 8080:80
```

Giữ terminal chạy. Bấm **Web Preview → Preview on port 8080** trên thanh Cloud Shell. Đây là link HTTPS của phiên tài khoản mới. `localhost:8000` trên laptop đang dùng cho cụm cũ không tự trỏ sang cụm mới; không dùng lại link đó. Nếu port-forward mất kết nối, mở lại lệnh. [Web Preview chính thức](https://docs.cloud.google.com/shell/docs/using-web-preview).

Trên cùng địa chỉ preview, `/api/health` kiểm tra ES, `/docs` xem API. Muốn xem Spark/HDFS, mở tab terminal riêng và forward `svc/spark-master 8081:8080`, `svc/hdfs-namenode 9870:9870`, `svc/speed-layer-ui 4040:4040`, rồi đổi port trong Web Preview.

### 9. Khóa phân tích bình luận — tùy chọn

Dashboard/BXH/playlist/bản đồ mở được mà không có OpenAI key. Nút phân tích bình luận cần khóa backend của người nhận; chi phí API này tách khỏi credit GCP. Không dùng chung khóa người bàn giao một cách mặc định.

Tạo Secret riêng chỉ backend tham chiếu. Nhập khóa tại terminal; ký tự không hiện lên màn hình, không đưa khóa vào Git hoặc chat:

```bash
read -rsp "Nhap OPENAI_API_KEY: " MUSIC_OPENAI_KEY
printf '\n'
printf '%s' "$MUSIC_OPENAI_KEY" | kubectl -n music create secret generic music-openai \
  --from-file=OPENAI_API_KEY=/dev/stdin --dry-run=client -o yaml | kubectl apply -f -
unset MUSIC_OPENAI_KEY

kubectl -n music set env deployment/music-api --from=secret/music-openai
kubectl -n music rollout status deployment/music-api --timeout=10m
```

Không bật `set -x` khi nhập khóa. Lệnh `set env` tạo tham chiếu Secret cho API; không gắn Secret này vào crawler/Spark. Nếu chạy lại `deploy.sh` với manifest gốc, cần áp lại tham chiếu `music-openai` vì manifest mặc định trỏ `music-secrets`. Giới hạn/cache báo cáo hiện là theo pod, không phải quota toàn cụm.

### 10. Chi phí, nghỉ và chuyển dữ liệu

- Đóng laptop/Cloud Shell không dừng VM GKE. Cụm mới bắt đầu chi phí riêng; cụm cũ vẫn chạy nếu chưa tắt.
- Đặt budget trong **Billing → Budgets**. Loại Alerts-only chỉ cảnh báo, không tự dừng chi tiêu; nếu dùng Spend cap cần kiểm tra rõ dịch vụ/phạm vi được hỗ trợ. [Tài liệu budgets](https://docs.cloud.google.com/billing/docs/how-to/budgets).
- Khi muốn tạm dừng, lưu trạng thái workload, dừng lịch/job và ứng dụng trước, rồi mới giảm node pool về 0; giữ PVC vẫn có chi phí đĩa và cluster có thể còn phí quản lý. Không copy lệnh có project `trendtoplaylist` từ tài liệu cụm cũ sang tài khoản mới.
- Làm theo [quy trình tạm dừng/bật lại hiện tại](17-tam-dung-va-bat-lai-gke.md), dùng đúng project của cụm mới; bao gồm `hdfs-checkpoint` và khôi phục lịch CronJob theo trạng thái đã lưu.
- Muốn mang cả lịch sử cũ sang cần kế hoạch export/import HDFS/ES và kiểm tra nhất quán riêng. ZIP code không chuyển dữ liệu, PVC, Secret hay tiến độ Kafka.

### Lỗi thường gặp

| Hiện tượng | Kiểm tra |
|---|---|
| Billing not found / API 403 | Project mới đã liên kết Billing hoạt động và tài khoản có quyền chưa? |
| Quota exceeded | Quota CPU/E2 CPU, đĩa/IP đúng region; không lặp tạo cluster liên tục |
| Pod Pending | `kubectl -n music describe pod TEN_POD`: thiếu RAM/CPU, PVC, scheduling |
| CrashLoopBackOff | `kubectl -n music logs TEN_POD --previous --tail=80` |
| Giao diện cũ | Dùng đúng ZIP; ConfigMap chứa code mới; Ctrl+F5; không chỉ git pull bản chưa có thay đổi |
| Giao diện chưa có dữ liệu | Xem Job crawl, Kafka/Spark và ngày chọn; không chỉ nhìn Pod Running |
| Phân tích bình luận 503/502 | Secret/khóa/quota API, có bình luận trong kỳ chưa; không gửi khóa qua chat |
| Cloud Shell reconnect | Các Job trên GKE vẫn có thể chạy; reconnect và xem trạng thái trước khi tạo lại |

## Phụ lục K — Quy trình tạm dừng và bật lại

Bản quy trình từ `docs/17-tam-dung-va-bat-lai-gke.md`, đưa vào file này để đọc độc lập. Không thực thi lệnh khi chỉ đang đọc. Nguồn trong cùng repository có thể được cập nhật sau mốc tài liệu; kiểm lại context/quyền/chi phí trước thao tác.

Áp dụng cho cluster **test riêng**, profile full, một node pool `default-pool`, ba node và chưa bật autoscaling node pool như hướng dẫn dựng mới. Nếu cấu hình khác hoặc có workload chung, không chạy nguyên lệnh này. Tài liệu là quy trình thao tác, không tự tắt cluster khi đọc.

**Đóng tab/port-forward không tắt VM.** Đưa node về 0 vẫn giữ cluster/PVC và có thể còn phí quản lý/đĩa. Xem [giá GKE](https://cloud.google.com/kubernetes-engine/pricing) và [resize Standard cluster](https://docs.cloud.google.com/kubernetes-engine/docs/how-to/resizing-a-cluster).

### 1. Chọn đúng đích và lưu trạng thái trước khi nghỉ

Trong Cloud Shell đã tạo file biến theo hướng dẫn tài khoản mới:

```bash
source "$HOME/music-project.env"
export MUSIC_NODE_POOL="default-pool"
export MUSIC_STATE="$HOME/music-ops/${MUSIC_PROJECT_ID}-${MUSIC_CLUSTER}"
gcloud container clusters get-credentials "$MUSIC_CLUSTER" \
  --project="$MUSIC_PROJECT_ID" --zone="$MUSIC_ZONE"
kubectl config current-context
gcloud container node-pools describe "$MUSIC_NODE_POOL" \
  --cluster="$MUSIC_CLUSTER" --project="$MUSIC_PROJECT_ID" --zone="$MUSIC_ZONE" \
  --format='value(autoscaling.enabled)'
mkdir -p "$MUSIC_STATE"
```

Kiểm tra project/context và node pool không bật autoscaling. Nếu `before-pause.json` đã có từ lần nghỉ chưa phục hồi, không ghi đè; tiếp tục kiểm tra trạng thái lần đó trước.

```bash
test ! -e "$MUSIC_STATE/before-pause.json" && \
  kubectl -n music get deployment,statefulset,cronjob -o json > "$MUSIC_STATE/before-pause.json"
test -s "$MUSIC_STATE/before-pause.json"
```

Giữ file trạng thái riêng ở Cloud Shell; không commit snapshot cluster vào Git.

### 2. Ngừng lịch và chờ Job đang chạy

```bash
for task in $(kubectl -n music get cronjob -o name); do
  kubectl -n music patch "$task" --type=merge -p '{"spec":{"suspend":true}}'
done
kubectl -n music get jobs
```

Suspend không dừng Job đang chạy. Đợi tất cả Job active kết thúc hoặc xử lý lỗi bằng log trước khi tiếp tục; không xóa dữ liệu/PVC để dừng Job.

### 3. Dừng ứng dụng rồi node

```bash
kubectl -n music scale deployment/music-api statefulset/listener-sim --replicas=0
kubectl -n music wait --for=delete pod -l 'app in (music-api,listener-sim)' --timeout=5m
kubectl -n music scale deployment/speed-layer --replicas=0
kubectl -n music wait --for=delete pod -l app=speed-layer --timeout=5m
kubectl -n music scale deployment/spark-worker deployment/spark-master deployment/hdfs-checkpoint --replicas=0
kubectl -n music wait --for=delete pod -l 'app in (spark-worker,spark-master,hdfs-checkpoint)' --timeout=5m
kubectl -n music scale statefulset/kafka statefulset/hdfs-datanode statefulset/hdfs-namenode statefulset/elasticsearch --replicas=0
kubectl -n music wait --for=delete pod -l 'app in (kafka,hdfs-datanode,hdfs-namenode,elasticsearch)' --timeout=10m
```

Nếu không còn pod nên `wait` báo không tìm thấy, xác minh bằng `get pods`. Nếu timeout còn Terminating, xử lý trước khi resize. API HPA cấu hình min > 0 ngừng điều chỉnh target được đặt thủ công về 0; không apply lại deployment trong lúc nghỉ. [Kubernetes maintenance mode](https://v1-35.docs.kubernetes.io/docs/concepts/workloads/autoscaling/horizontal-pod-autoscale/#implicit-maintenance-mode-deactivation).

```bash
gcloud container clusters resize "$MUSIC_CLUSTER" --node-pool="$MUSIC_NODE_POOL" \
  --num-nodes=0 --project="$MUSIC_PROJECT_ID" --zone="$MUSIC_ZONE"
gcloud compute instance-groups managed list --project="$MUSIC_PROJECT_ID" \
  --format='table(name,zone.basename(),targetSize)'
kubectl -n music get deployment,statefulset,cronjob,pvc
```

Đọc đích trong câu hỏi xác nhận của gcloud. Thành công khi node pool đúng về 0, workload 0, lịch suspend, PVC còn nguyên. Không xóa namespace hoặc volume để nghỉ.

### 4. Bật lại

Mở tab mới thì chạy lại các biến ở mục 1 nhưng **không ghi đè snapshot**. Sau đó:

```bash
gcloud container clusters resize "$MUSIC_CLUSTER" --node-pool="$MUSIC_NODE_POOL" \
  --num-nodes=3 --project="$MUSIC_PROJECT_ID" --zone="$MUSIC_ZONE"
kubectl get nodes
```

Đợi ba node Ready. Khởi động dữ liệu trước:

```bash
kubectl -n music scale statefulset/kafka statefulset/hdfs-datanode statefulset/elasticsearch --replicas=3
kubectl -n music scale statefulset/hdfs-namenode --replicas=1
for task in kafka hdfs-namenode hdfs-datanode elasticsearch; do
  kubectl -n music rollout status "statefulset/$task" --timeout=15m
done
kubectl -n music exec hdfs-namenode-0 -- hdfs dfsadmin -safemode get
```

HDFS phải rời safe mode bình thường sau kiểm tra block. Nếu còn ON, xem log/dung lượng/Live DataNodes; không ép leave để bỏ lỗi.

```bash
kubectl -n music scale deployment/hdfs-checkpoint deployment/spark-master --replicas=1
kubectl -n music scale deployment/spark-worker --replicas=3
kubectl -n music rollout status deployment/spark-master --timeout=10m
kubectl -n music rollout status deployment/spark-worker --timeout=10m
kubectl -n music scale deployment/speed-layer --replicas=1
kubectl -n music rollout status deployment/speed-layer --timeout=15m
kubectl -n music scale deployment/music-api --replicas=2
kubectl -n music scale statefulset/listener-sim --replicas=3
kubectl -n music rollout status deployment/music-api --timeout=10m
```

Khôi phục lịch đúng trạng thái đã lưu, kể cả lịch vốn suspend. Chạy trong cùng tab có `MUSIC_STATE`:

```bash
python3 - <<'PY'
import json, os, pathlib, subprocess
path=pathlib.Path(os.environ['MUSIC_STATE'])/'before-pause.json'
snapshot=json.loads(path.read_text())
for item in snapshot['items']:
    if item['kind']!='CronJob': continue
    body={'spec':{'suspend':item['spec'].get('suspend',False),'startingDeadlineSeconds':600}}
    subprocess.run(['kubectl','-n','music','patch','cronjob',item['metadata']['name'],
                    '--type=merge','-p',json.dumps(body)],check=True)
PY
kubectl -n music get deployment,statefulset,cronjob,pvc
```

Sau khi kiểm tra đủ dịch vụ và query tiếp tục tiến độ, đổi tên file trạng thái để lần nghỉ sau có bản chụp mới:

```bash
mv "$MUSIC_STATE/before-pause.json" "$MUSIC_STATE/resumed-$(date -u +%Y%m%d%H%M%S).json"
```

Mở lại web theo [hướng dẫn deploy](03-trien-khai.md). Không bootstrap hoặc xóa checkpoint chỉ để bật lại. Giữ PVC không bảo đảm sự kiện Kafka tồn tại vô hạn sau retention.

## Phụ lục L — Câu trả lời ngắn cho người mới nhận dự án

| Câu hỏi | Trả lời theo hệ thống hiện tại |
| --- | --- |
| Một kỳ có phải một ngày? | Tùy nguồn. Daily thường một ngày nguồn; weekly là kỳ tuần; realtime/không period không tự đổi mỗi lần crawl thành ngày. |
| Có 100 quan sát sao vẫn chưa đủ lịch sử? | Cần ba kỳ nguồn xác định khác nhau cho lifecycle; nhiều capture thiếu period không thay điều kiện đó. |
| Sửa code có tạo lại Kubernetes không? | Không. Update code/config và rollout workload liên quan; chỉ thay cluster nếu có nhu cầu hạ tầng riêng đã đánh giá. |
| Pull dev rồi sao vẫn cũ? | Cloud không chạy trực tiếp thư mục Git laptop; cần nạp ConfigMaps/rollout và kiểm hash/cache. |
| Có crawl play/skip/like mọi người không? | Không có quyền công khai như vậy. Luồng hiện tại chủ yếu simulator; UI mới không có listen event endpoint. |
| Tại sao chỉ có một nguồn ở một nước? | Feed khác không hỗ trợ/bị chặn/chưa crawl/thiếu hạng/kỳ ngoài cửa sổ; không bịa số liệu bù. |
| Bài trong 5 playlists có nghĩa đang nổi? | Chỉ biết đã thấy trong 5 playlist thuộc kỳ chọn, không đủ để kết luận nghe nhiều hoặc quan hệ nhân quả. |
| Điểm map 0,8 là 80% người nghe? | Không. Đó là trung bình điểm vị trí trên các chart/nguồn/ngày quan sát. |
| AI có đọc hết bình luận không? | Không. Đọc tối đa limit đã chọn từ mẫu có trong kho; số đếm và evidence chỉ trong mẫu. |
| Có OpenAI key rồi là không tốn GCP? | Không. API OpenAI và hạ tầng GCP là các khoản riêng. |
| Tắt máy là cluster tắt? | Không. Phải thao tác nghỉ đúng quy trình node/workload; port-forward chỉ là kết nối. |
| Dữ liệu còn nếu pod mất? | PVC thường còn; emptyDir/report cache thì không bảo đảm. Phục hồi còn phụ thuộc checkpoint/replication/retention. |
| ES green là pipeline đúng? | Không. Chỉ nói shard health, cần đối chiếu dữ liệu đầu vào/offset/state/output/API. |
| Test pass hết có production-ready không? | Không. Còn các rủi ro bảo mật, HA, dữ liệu, tải, retention và AI đã ghi ở mục 28. |

Khi source, schema, môi trường hoặc quy tắc nghiệp vụ thay đổi, cập nhật lại mốc SHA và các bảng liên quan thay vì giữ nguyên những số liệu snapshot như thuộc tính cố định của dự án.
