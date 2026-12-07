# Bốn tính năng đang phục vụ

Hợp đồng dashboard đã đối chiếu trên GKE ngày 06/12/2026. Ba tab đầu đọc dữ liệu Batch ở chế độ `materialized` và trả phiên bản trong `data.version`. Xem [luồng xử lý dữ liệu](02-kien-truc.md).

## Endpoint và dữ liệu

| UI | Endpoint | Dữ liệu chính |
|---|---|---|
| Thứ hạng bài hát | `GET /api/insights/lifecycle` | Lịch sử `chart_entry` theo nguồn, BXH, lần chụp và kỳ nguồn |
| Bài hát trong playlist | `GET /api/insights/playlists` | `playlist_item` với tên, link, vị trí và loại playlist |
| Bản đồ âm nhạc | `GET /api/insights/countries` | Điểm xếp hạng theo ngày, nước và nguồn |
| Khán giả nói gì? | `GET /api/comments/tracks`, `POST /api/comments/report` | Bình luận đã chọn theo bài/khoảng ngày/sort |

Dashboard không có tab phản hồi nghe hoặc nút gửi `/api/listen`. Không diễn giải thao tác mở link nghe thành thời lượng phát nhạc. `/legacy`, `/static/index.html`, `/static/app.js`, `/static/style.css` không thuộc giao diện bàn giao.

## Quy tắc chính

- **Vòng đời.** Nhóm theo định danh bài trong từng BXH. So ba kỳ nguồn xác định gần nhất để phân loại. Hạng `30 → 20 → 10` là tăng hạng, `10 → 20 → 30` là giảm hạng. Khi hạng đảo chiều hoặc đứng yên, biên độ tối đa ba hạng được coi là ổn định. Biên độ lớn hơn là biến động. Crawl nhiều lần cùng kỳ chỉ thêm quan sát. Trạng thái **Rời BXH** được ưu tiên khi kỳ xác định mới nhất sau lần cuối thấy bài có đủ hạng và vắng bài.
- **Playlist:** đếm playlist ID khác nhau trong từng nguồn cho một bài trong cửa sổ; gồm editorial, genre collection, unknown và chart mirror. Hiện link có thật/canonical của nguồn, không đoán Zing slug. Kết quả là quan sát membership, không phải chứng minh playlist gây tăng hạng. `analyze_playlist_exposure` là hàm legacy có test riêng, không phải bảng hiện tại.
- **Quốc gia.** Mọi nước có dữ liệu hiện cùng lúc. Bấm nước để mở chi tiết. Trong một BXH, điểm của bài bằng `(N − r + 1) / N`, với `N` là kích thước BXH và `r` là hạng bài. Mỗi nguồn đóng góp điểm cao nhất của bài trong ngày. Điểm ngày chia cho số nguồn có BXH tại nước đó và điểm kỳ chia tiếp theo số ngày có dữ liệu. Bài có điểm kỳ cao nhất đứng đầu nước. Chỉ dùng BXH đủ hạng. Các nguồn đo những nhóm người dùng khác nhau, nên điểm thể hiện vị trí tương đối trên các BXH được quan sát.
- **Bình luận:** giới hạn mẫu, ngữ cảnh theo bài, structured output, tần suất keyword tính lại từ văn bản. Không dùng nhãn chung để lấp chỗ trống; mô tả chỉ áp dụng cho mẫu. Quota/cache theo SQLite từng pod; cần OpenAI key backend.

## Chế độ chạy và an toàn

`INSIGHT_BACKEND=materialized` đọc phiên bản Batch qua alias `music-insights-batch-active`. `INSIGHT_BACKEND=elasticsearch` đọc `music-insight-raw` để khởi tạo hoặc đối soát. `INSIGHT_BACKEND=archive` dùng JSONL cục bộ có timestamp gốc.

Raw có trần 200.000 bản ghi đã lọc theo tính năng và thời gian. Materialized có ngân sách riêng theo nhóm và kích thước phản hồi. Vượt giới hạn trả 422. Nếu ES hoặc phiên bản Batch chưa sẵn sàng, API trả lỗi kiểm soát.

Streaming đưa charts/playlists/country vào `music-insight-raw`, bình luận vào `music-comments`; các raw topics vẫn được ingest vào HDFS. Events/simulator đi luồng backend riêng, không trộn vào raw insight hiện tại.

Chạy/triển khai theo [hướng dẫn hiện tại](03-trien-khai.md), kiểm tra theo [tài liệu test](04-kiem-thu.md). Không dùng số liệu audit cũ làm cam kết độ phủ của một cluster mới.
