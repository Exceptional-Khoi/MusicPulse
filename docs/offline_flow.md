# Runbook: Luồng offline “Xếp hạng tổng hợp từ lịch sử BXH”

## Mục tiêu

Các nền tảng có đối tượng người nghe, cách chọn bài và quy mô BXH khác nhau. Vì vậy, không thể cộng hoặc so trực tiếp hạng thô giữa các nguồn (ví dụ hạng #5 của BXH A không mặc nhiên tương đương hạng #5 của BXH B). Luồng offline cần tạo ra một **xếp hạng tổng hợp có chuẩn hóa**, đồng thời giữ lại hạng gốc theo từng nền tảng để người xem kiểm chứng.

Luồng trả lời:

> **Trong cùng một thị trường và kỳ thời gian, bài nào có vị trí tương đối tốt và ổn định trên nhiều nền tảng; bài nào chỉ nổi bật ở một nguồn; và nguồn nào ghi nhận đà tăng sớm hơn?**

Đây là **xếp hạng tương đối trong các BXH quan sát được**, không phải thứ hạng tuyệt đối về lượt nghe hay mức phổ biến của toàn bộ dân số. Chuẩn hóa độ dài BXH không xóa được khác biệt về chính sách chọn bài và quần thể người nghe giữa các nền tảng.

Kết quả được lưu thành batch view có phiên bản; API đọc kết quả đó và một trang “Phân tích lịch sử BXH” hiển thị điểm tổng hợp cùng hạng gốc, thành phần, độ phủ dữ liệu và thông tin lần chạy.

## Vấn đề cụ thể ở feature hiện tại

API lifecycle phân tích theo từng nhóm nguồn/BXH; `best_rank` là hạng tốt nhất của bài **trong BXH đó**, không phải hạng toàn cục. Bảng chi tiết hiện vẫn giữ cột “Bảng xếp hạng”, nên có thể đọc kết quả trong phạm vi nguồn. Tuy nhiên, trang chủ đang sắp các dòng lifecycle bằng `best_rank` rồi khử trùng theo tên bài/nghệ sĩ để tạo “Top 5 bài hát”. Cách này đem hạng thô của các BXH khác nhau ra so trực tiếp, nên Top 5 đó không có ý nghĩa liên nền tảng.

Luồng offline cần giải quyết đúng chỗ này: tạo bảng tổng hợp lịch sử có chuẩn hóa và giải thích được; trang chủ hoặc trang phân tích mới dùng điểm tổng hợp đó. Không được thay `best_rank` bằng một con số gộp khác nếu chưa giữ breakdown theo nguồn, coverage và giới hạn diễn giải.

Luồng dự kiến:

```text
HDFS raw lịch sử
    → Spark batch: chọn snapshot hợp lệ, chuẩn hóa trong từng BXH, tổng hợp qua nền tảng và phân tích lịch sử
    → HDFS view phiên bản hóa + Elasticsearch index
    → API đọc một run cụ thể
    → Trang “Phân tích lịch sử”
    → Báo cáo ablation và hiệu năng
```

## Giai đoạn 1 — Kiểm tra dữ liệu trước khi viết thuật toán

**Phụ trách:** Data/Spark  
**Đầu ra:** Báo cáo độ phủ dữ liệu và danh sách nguồn đủ điều kiện.

Đếm dữ liệu trong HDFS theo `data_provider`, `source`, `chart_id`, `period_type`:

- Có bao nhiêu `source_period` duy nhất?
- Ngày đầu/cuối của lịch sử là khi nào?
- Bao nhiêu kỳ có snapshot đầy đủ?
- Có bao nhiêu track xuất hiện qua ít nhất ba kỳ trên từng BXH?
- Có bao nhiêu kỳ ngày/tuần mà các nền tảng có thể so sánh cùng khoảng thời gian?
- Mỗi nền tảng có bao nhiêu BXH cùng loại? Có thể chỉ định một BXH đại diện hay cần quy tắc gộp trong nền tảng?
- Các trường `source_period`, `period_type`, `data_provider` có giá trị ở những nguồn nào?

Không giả định mọi crawler đều có kỳ nguồn. Một số record có thể không có `source_period`; trong trường hợp đó không dùng chúng để kết luận về xu hướng theo kỳ. Hãy lưu rõ nguồn nào bị loại và lý do.

**Lưu ý kỹ thuật quan trọng:** crawler có thể ghi metadata kỳ nguồn vào JSON, nhưng schema `CHART_SCHEMA` trong `jobs_common.py` hiện chưa khai báo đầy đủ các trường này. `read_raw()` parse theo schema đó, nên nếu dùng nó nguyên trạng thì metadata có thể bị mất trước khi phân tích. Team cần bổ sung schema hoặc tạo schema riêng cho job mới, rồi kiểm tra dữ liệu sau parse.

## Giai đoạn 2 — Chốt quy tắc và hợp đồng kết quả

**Phụ trách:** Data/Spark + người phụ trách sản phẩm  
**Đầu ra:** Một trang đặc tả ngắn, được chốt trước khi chạy ablation.

Quy định rõ:

1. **So sánh cùng loại kỳ:** dùng `source_period`; tách daily với weekly, thị trường và loại BXH. Chỉ tổng hợp các kỳ cùng khoảng thời gian hoặc quy đổi về một cửa sổ thời gian đã định nghĩa trước. Không dùng thời điểm crawl thay cho kỳ BXH.
2. **Giữ hạng theo nguồn:** hạng gốc chỉ có ý nghĩa bên trong BXH của nó. Không gộp rank thô và không gộp các bài chỉ dựa vào title gần giống; dùng định danh track đã được kiểm chứng.
3. **Chuẩn hóa trong từng BXH:** đề xuất điểm vị trí tương đối `P = 1 - (rank - 1) / (chart_size - 1)` (0–1, cao hơn là vị trí tốt hơn; nếu `chart_size = 1` thì P=1). Đây chỉ chuẩn hóa vị trí và kích thước BXH, không biến các nền tảng thành cùng một quần thể.
4. **Không đếm nền tảng nhiều lần:** trước khi tổng hợp liên nền tảng, mỗi nền tảng chỉ đóng góp một điểm cho mỗi track/kỳ. Ưu tiên chỉ định BXH đại diện theo `chart_family`; nếu cần nhiều BXH trong cùng nền tảng, chốt cách gộp trước (ví dụ trung bình điểm của các family đủ điều kiện), không cộng tất cả BXH như các phiếu độc lập.
5. **Thiếu dữ liệu không phải điểm 0:** tính điểm tổng hợp trên các nền tảng có snapshot hợp lệ; trả kèm số nền tảng và danh sách nguồn có mặt. Có thể đặt mức coverage tối thiểu để đủ điều kiện xuất hiện trong bảng tổng hợp.
6. **Snapshot:** không trộn nhiều capture thành một BXH. Chọn capture đầy đủ mới nhất của mỗi kỳ theo luật nhất quán với `insights.py`. Kỳ thiếu/chưa đầy đủ không được dùng để kết luận bài rời BXH.
7. **Đầu ra có giải thích:** ngoài điểm/xếp hạng tổng hợp, lưu hạng gốc và điểm chuẩn hóa theo từng nguồn, số nền tảng đóng góp, độ ổn định qua kỳ, và lý do xếp hạng.

Hợp đồng kết quả tối thiểu: `track`, `market`, `period_type`, `source_period`, `composite_score`, `composite_rank`, `platform_coverage`, điểm từng nền tảng, hạng gốc theo từng BXH, chuỗi lịch sử, tín hiệu persistence/momentum và trạng thái đủ dữ liệu hay không. Chốt quy tắc đại diện/gộp BXH, coverage, top-K và ngưỡng nhãn trước khi xem kết quả.

## Giai đoạn 3 — Xây dựng job batch

**Phụ trách:** Data/Spark  
**Đầu ra:** Job chạy được trên một bản dữ liệu lịch sử cố định.

Tạo job riêng, chẳng hạn `spark/chart_journey.py`, thay vì đưa thêm logic vào toàn bộ `batch_views.py`. Job mới nên:

1. Đọc chart records từ HDFS raw.
2. Parse đủ metadata kỳ nguồn.
3. Khử record crawl trùng, chọn capture đầy đủ theo quy tắc đã chốt.
4. Tính điểm vị trí tương đối trong từng BXH; sau đó gộp BXH trong cùng nền tảng theo quy tắc đã chốt, rồi mới tổng hợp giữa các nền tảng.
5. Tính lịch sử điểm/hạng tổng hợp, persistence, momentum và breadth. Không dùng kỳ tương lai trong điểm tại kỳ đang đánh giá.
6. Ghi output có `run_id` vào HDFS, ví dụ `views/chart_journey/run_id=...`.
7. Ghi output vào ES với `run_id`.
8. Chỉ cập nhật metadata “run mới nhất” sau khi kiểm tra việc ghi dữ liệu thành công.

Kèm metadata của run: `run_id`, Git SHA, thời điểm chạy, khoảng dữ liệu đầu vào, nguồn được dùng, độ phủ, ngưỡng/phiên bản thuật toán và thời gian chạy. API nên đọc theo một `run_id` cụ thể; nếu run mới lỗi giữa chừng, trang vẫn có thể đọc run trước đó.

Nếu dùng chung hàm phân tích cho Spark và API, đặt phần logic thuần vào module dùng chung. Hiện `update-code.sh` và `submit.sh` chỉ đưa một số file `shared/` vào ConfigMap và `--py-files`; nhớ cập nhật cả hai nơi cho module mới.

## Giai đoạn 4 — Tạo API và trang hiển thị

**Phụ trách:** API/UI  
**Đầu ra:** Có thể xem kết quả batch và biết nó đại diện cho dữ liệu nào.

Thêm API riêng, ví dụ `/api/analytics/journey`, để:

- Đọc `run_id` hiện hành.
- Trả kết quả cùng thông tin độ phủ và thời điểm chạy.
- Hỗ trợ lọc theo bài, nền tảng/BXH và khoảng lịch sử.
- Trả trạng thái “chưa đủ dữ liệu” rõ ràng thay vì tự tạo nhãn.

Thêm trang **“Phân tích lịch sử BXH”**; đây là kết quả batch, không cần cập nhật realtime. Trang nên có:

- Bảng xếp hạng tổng hợp với điểm, coverage và bộ lọc thị trường/loại kỳ.
- Hạng gốc và điểm chuẩn hóa của từng nền tảng cạnh điểm tổng hợp; ghi rõ nền tảng nào thiếu dữ liệu.
- Biểu đồ lịch sử theo thời gian, tách series theo nền tảng (không vẽ rank thô của nhiều BXH như một trục so sánh chung).
- Nhãn “đồng thuận nhiều nền tảng”, “nổi bật ở một nền tảng”, “thiếu coverage” với bằng chứng; tránh gọi đây là thị phần hoặc thứ hạng phổ biến tuyệt đối.
- Thông tin run: `run_id`, Git SHA, khoảng dữ liệu, nguồn, kỳ cập nhật, phiên bản công thức.

UI hiện tại nằm trong `serving/static/`; API hiện có trong `api.py`.

## Giai đoạn 5 — Kiểm thử và ablation

### A. Đo hiệu năng: cùng thuật toán, khác cách phục vụ

| Biến thể | Cách tính |
|---|---|
| **A — raw/on-demand** | Đọc raw từ `music-insight-raw`; áp dụng đúng phép chuẩn hóa và gộp của feature mới khi API được gọi |
| **B — batch** | Spark tính đúng cùng công thức trước từ HDFS; API chỉ đọc kết quả của `run_id` |

A và B phải dùng cùng dữ liệu, công thức, quy tắc chọn snapshot và coverage. Trước khi đo tốc độ, kiểm tra đầu ra hai bên tương đương; nếu không, benchmark chưa công bằng. Baseline lifecycle hiện tại có thể dùng để tham khảo nhưng chưa phải baseline cho bảng tổng hợp đa nền tảng, vì nó phân tích riêng từng chart/source.

Đo p50/p95/p99, số record đọc, tỷ lệ lỗi, peak RAM, CPU, thời gian chạy batch và độ trễ dữ liệu. Chạy cùng cấu hình, cùng mốc dữ liệu; tách cache nóng/lạnh và concurrency. API hiện có giới hạn đọc raw ở 200.000 record và có thể trả 422 khi vượt ngưỡng, nên ghi kết quả đó là **không phục vụ được trong giới hạn hiện tại**, không biến nó thành một con số latency.

### B. Đo chất lượng insight: thêm/bớt tín hiệu

Chạy đánh giá theo thời gian: tại mốc `t`, chỉ dùng dữ liệu đến `t`; các kỳ sau dùng làm kiểm chứng.

- **N0 — rank thô gộp:** baseline minh họa lỗi cần tránh; không dùng làm sản phẩm vì hạng giữa BXH không tương đương.
- **N1 — điểm vị trí tương đối:** chuẩn hóa rank theo `chart_size`, gộp trong nền tảng rồi macro-average các nền tảng có dữ liệu. Đây là baseline hợp lệ cho xếp hạng tổng hợp.
- **S1:** N1 + persistence — độ ổn định của điểm/hạng qua các kỳ lịch sử.
- **S2:** S1 + momentum — xu hướng thay đổi qua nhiều kỳ.
- **S3:** S2 + breadth/đồng thuận nền tảng.
- **D:** từ S3 lần lượt bỏ persistence, momentum, breadth để xác định tín hiệu nào đóng góp.

Không có ground truth về lượt nghe/phổ biến tuyệt đối chỉ từ các BXH này. Vì vậy, không tuyên bố NDCG của điểm tổng hợp chứng minh “bài phổ biến nhất”. Định nghĩa trước nhãn kiểm chứng theo tương lai, ví dụ track có điểm vị trí tương đối cao hoặc vào top-K ở ít nhất M kỳ tiếp theo; dùng rolling-origin để tại mốc `t` chỉ dùng lịch sử đến `t`. Đo Precision@K, Recall@K, NDCG@K riêng từng nền tảng rồi macro-average giữa các nền tảng để tránh nền tảng có nhiều dữ liệu chi phối. Bổ sung coverage và độ ổn định thứ hạng. Đánh giá lead-lag riêng, chỉ trên các kỳ có cadence/coverage đủ so sánh; không suy ra nền tảng “phát hiện đầu tiên” nếu ngày bắt đầu crawl khác nhau. Nếu lịch sử hoặc số mẫu không đủ, ghi kết quả là thăm dò.

Bộ unit/regression test nên bao gồm: record trùng, thứ tự input khác nhau, snapshot thiếu hạng, nhiều capture cùng kỳ, bài vắng ở snapshot chưa đầy đủ, nguồn không có `source_period`, và trường hợp không đủ kỳ.

## Giai đoạn 6 — Chạy thử, triển khai và nghiệm thu

Trước hết chạy test offline:

```powershell
python -m pytest tests -q
python -m compileall -q serving crawler spark
```

Sau đó chạy job trên dữ liệu thử/cluster cô lập để xác nhận HDFS → Spark → ES → API → trang web. Không benchmark trên cluster dùng chung nếu chưa có scope, tài nguyên và quyền chạy rõ ràng. Khi đưa vào Kubernetes, khai báo job/CronJob theo cách phù hợp với lịch thu thập; manifest batch hiện có ở `42-batch-jobs.yaml`. Đo tài nguyên thật trước khi chốt lịch chạy, không sao chép cấu hình mẫu mà chưa kiểm tra tải.

**Điều kiện nghiệm thu:**

- Kết quả truy nguyên được về input window, code SHA, `run_id` và công thức chuẩn hóa.
- Không có phép cộng rank thô giữa nền tảng; mỗi điểm tổng hợp có coverage và breakdown theo nguồn.
- Trang/báo cáo ghi rõ đây là vị trí tương đối trong các BXH quan sát được, không phải thị phần/lượt nghe tuyệt đối.
- A/B cùng logic cho kết quả tương đương.
- Batch có số đo hiệu năng và chi phí chạy, không chỉ có ảnh dashboard.
- Trang mới hiện lịch sử cùng bằng chứng và độ phủ.
- Báo cáo ghi cả kết quả không cải thiện; không tuyên bố batch nhanh/tốt hơn nếu số đo chưa chứng minh.

### Phân công gợi ý

- **Data/Spark:** kiểm kê dữ liệu, schema, luật snapshot, job batch, output/run metadata.
- **API/UI:** endpoint theo run, trang lịch sử và trạng thái thiếu dữ liệu.
- **QA/Data evaluation:** test luật dữ liệu, rolling-origin, ablation và kiểm tra rò rỉ tương lai.
- **Platform:** triển khai job và cấp môi trường benchmark cô lập.

Trước khi bắt đầu code, giao **Giai đoạn 1** cho một người phụ trách dữ liệu. Đây là cổng quyết định: nếu không đủ lịch sử theo kỳ, team vẫn có thể đo lợi ích precompute, nhưng chưa nên tuyên bố rằng mô hình phát hiện xu hướng đã được kiểm chứng.