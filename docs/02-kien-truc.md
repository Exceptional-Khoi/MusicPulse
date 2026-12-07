# Kiến trúc và dữ liệu Music Pulse

Tài liệu mô tả cụm GKE bàn giao đã được đối chiếu ngày 06/12/2026. Khi triển khai hoặc kiểm thử, đối chiếu commit bàn giao theo [hướng dẫn GKE](03-trien-khai.md).

## Luồng dữ liệu

```mermaid
flowchart LR
  C[Crawler Python] --> K[Kafka]
  K --> SP[Spark Structured Streaming]
  SP --> H[HDFS raw và checkpoint]
  SP --> R[Elasticsearch raw và realtime views]
  SP --> M[Elasticsearch music-comments]
  H --> B[Spark Batch Analytics]
  B --> E
  E[Elasticsearch views theo phiên bản] --> A[FastAPI]
  M --> A
  A --> UI[Music Pulse: bốn tính năng]
  A -->|Mẫu bình luận được chọn| L[OpenAI API tùy chọn]
  L --> A
```

Trên GKE, code được mount từ ConfigMap. API, Spark Streaming và Batch Analytics dùng các ConfigMap theo phiên bản. Profile `full` có Kafka/Elasticsearch/HDFS DataNode ba replica, Spark master và ba worker, một streaming driver và API có HPA. Các node thuộc cùng một zone.

## Nguồn dữ liệu và schema

| Topic Kafka | Nội dung chính | Trường để đối chiếu |
|---|---|---|
| `music.charts`, `music.country-charts` | Hạng từ Spotify/Kworb, YouTube, Apple Music, iTunes và Zing theo các nguồn được cấu hình | Nguồn, ID BXH, thị trường, ID bài, hạng, kích thước BXH, `source_period` |
| `music.playlists` | Bài trong playlist và thông tin playlist | Nguồn, ID bài, ID playlist, loại, vị trí và URL |
| `music.comments` | Mẫu bình luận YouTube theo bài | ID bài/video/bình luận, thời điểm đăng, nội dung |
| `music.trends`, `music.events` | Tín hiệu Trends và sự kiện nghe của backend | Từ khóa/khu vực/thời gian hoặc ID sự kiện/bài/hành động |

`source_period` là kỳ BXH do nguồn xác nhận. `crawled_ms` là thời điểm thu thập. HDFS giữ JSON gốc và tọa độ Kafka `(topic, partition, offset)` trong Parquet. Schema thực thi nằm trong [jobs_common.py](../spark/jobs_common.py). Điểm vào crawler quốc gia nằm trong [src_country_public.py](../crawler/src_country_public.py).

## Spark Streaming và Batch

| Query hoặc job | Đọc từ | Ghi vào và vai trò | Nhịp mặc định |
|---|---|---|---|
| `ingest_raw` | Các topic được cấu hình | Parquet tại `/datalake/raw`, làm đầu vào Batch và đối soát về Kafka | 1 phút |
| `insight_raw` | BXH, BXH quốc gia, playlist | `music-insight-raw` để kiểm tra dữ liệu gốc hoặc phục vụ API ở chế độ raw | 30 giây |
| `comment_samples` | `music.comments` | Elasticsearch `music-comments`, tab Khán giả nói gì? chọn mẫu từ đây | Micro-batch theo trigger mặc định |
| `rt_plays`, `rt_mentions`, `rt_charts`, `recommend` | Sự kiện nghe, bình luận hoặc BXH tùy query | View realtime và gợi ý của backend | Theo cấu hình từng query |
| `batch-insights` | Parquet BXH và playlist đã commit, gồm lịch sử và lượt ingest mới | Parquet theo phiên bản dưới `/views/dashboard` và index Elasticsearch theo phiên bản cho ba tab phân tích | Phút 55 mỗi 3 giờ, giờ Việt Nam |

Trigger là nhịp xử lý Spark, còn thời điểm dữ liệu xuất hiện phụ thuộc lượt crawl, độ trễ pipeline và lúc Batch công bố. Hai lịch `batch-views` và `batch-similarity` cũ đã được dừng trên cụm bàn giao. Script deploy mặc định đã bỏ hai lịch này và workload nghe giả lập. Một số luồng backend vẫn đọc view đã tạo trước đó.

FastAPI ở chế độ `materialized` đọc phiên bản mà alias `music-insights-batch-active` trỏ tới. Khi bấm **Khám phá**, API tính kết quả trong khoảng ngày đã chọn từ phiên bản đó. Tab bình luận đọc `music-comments` và gọi AI theo yêu cầu. [API và quy tắc bốn tính năng](09-four-features-implementation.md).

## State và giới hạn

- Kafka/HDFS/ES/Spark recovery dùng PVC theo manifest; checkpoint query không tự xóa khi update code.
- HDFS checkpoint service `k8s/21-hdfs-checkpoint.yaml` dùng để tránh edit logs tích lũy vô hạn trên NameNode nhỏ.
- SQLite báo cáo đặt trong volume ghi được của API; `emptyDir` không bền qua thay pod và không dùng chung giữa replica.
- Namespace `music` chứa workload của ứng dụng. PVC giữ dữ liệu qua lần thay pod. Spark dùng checkpoint để lưu tiến độ giữa các lần chạy.
- Kiểm thử mock không chứng minh fault tolerance hoặc exactly-once; xem [cách kiểm chứng](04-kiem-thu.md).
