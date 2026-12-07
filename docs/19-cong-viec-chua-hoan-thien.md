# Báo cáo các công việc chưa hoàn thiện — Music Pulse / Trend2Playlist

**Ngày rà soát:** 01/12/2026  
**Nhánh / commit source:** `dev` / `f19968b75655039c879c6a2cadd67d1656cbecb0`  
**Phạm vi:** đối chiếu source trong checkout, kế hoạch, tài liệu bàn giao, báo cáo batch HDFS, test matrix và cloud-test design.  
**Đây là báo cáo backlog và giới hạn đã ghi nhận, không phải kết quả kiểm tra trực tiếp GKE ngày 01/12/2026.**

**Lưu ý cấu trúc:** báo cáo phản ánh checkout trước đợt sắp xếp lại repository; các đường dẫn nguồn trong nội dung là của snapshot đó. Layout hiện tại được mô tả trong [README](../README.md).

## Lưu ý khi chuyển thành báo cáo trình bày

Khi dùng nội dung này để viết hoặc thuyết trình báo cáo dự án, cần bảo đảm có đủ các phần sau; đây là yêu cầu về cách trình bày, không phải xác nhận rằng các hạng mục đã được triển khai hoặc đo mới:

1. **Giới thiệu — khó khăn và proposal giải quyết:** nêu mục tiêu, phạm vi và trạng thái hiện tại của dự án; chỉ ra các khó khăn cụ thể có bằng chứng (ví dụ: insight lịch sử còn đọc raw nên cold request chậm, coverage nguồn chưa dễ theo dõi, kiểm thử tải/soak còn thiếu). Với mỗi khó khăn chính, đề xuất hướng xử lý tương ứng và giải thích vì sao phù hợp. Tách rõ việc đã làm, việc đề xuất và việc cần quyết định; không trình bày proposal như kết quả đã hoàn thành.
2. **Tính năng bổ sung (nếu có):** mô tả tính năng mới chỉ khi thực sự được triển khai trong phạm vi báo cáo. Nêu người dùng/nhu cầu, hành vi, luồng dữ liệu/API/UI liên quan và cách kiểm chứng. Nếu không có tính năng mới, ghi rõ báo cáo tập trung đánh giá và đề xuất hoàn thiện bốn chức năng hiện hành, không tạo thêm tính năng giả định.
3. **Đánh giá hiệu năng:** trình bày phương pháp đo, môi trường, phiên bản source, dữ liệu/cửa sổ, tải/concurrency, số lần chạy và metric (ít nhất latency percentile nếu có, throughput, lỗi, RAM/CPU; thêm consumer lag hoặc thời gian batch khi phù hợp). Phân biệt benchmark, smoke test, unit test và số liệu snapshot lịch sử. Chỉ kết luận trong giới hạn phép đo; nếu chưa có load/soak hoặc metric thì ghi “chưa đo”, không suy ra hiệu năng từ pod Ready hay một request thành công.
4. **Giải thích đầy đủ các công thức:** với mỗi công thức xuất hiện trong báo cáo, định nghĩa ký hiệu/đơn vị, phạm vi và cách lấy mẫu, mẫu số, trọng số/ngưỡng, xử lý dữ liệu thiếu/0, ví dụ tính từng bước và ý nghĩa/giới hạn diễn giải. Đối chiếu công thức với đúng phiên bản code; không dùng công thức offline/legacy như thể đang chạy cho dashboard nếu không đúng.

Riêng phần mở đầu nên tóm tắt theo mạch **bối cảnh và mục tiêu → khó khăn/giới hạn hiện có → proposal giải quyết và thứ tự ưu tiên → cách đánh giá kết quả**. Với các đề xuất cần cloud, dữ liệu thật, chi phí hoặc thay đổi phạm vi sản phẩm, nêu rõ điều kiện/phê duyệt cần có trước khi thực hiện.

## 1. Kết luận điều hành

Các luồng chính và bốn chức năng dashboard đã được triển khai: vòng đời BXH, membership playlist, bản đồ quốc gia và báo cáo bình luận. Batch HDFS, Spark streaming, Elasticsearch và API cũng đã có code và từng có bằng chứng vận hành. Những thiếu sót nổi bật không phải là “chưa có pipeline”, mà là:

1. **Ba màn hình lịch sử vẫn đọc raw insight rồi tính trong API.** Batch views đã tồn tại cho catalog, tỉnh và analytics khác, nhưng chưa thay thế đường đọc raw cho lifecycle/playlist/country. Cold request từng mất khoảng 38–80 giây; raw read bị giới hạn ở 200.000 record.
2. **Chưa có kiểm thử tải/soak executable và chưa có số đo vận hành đủ để đặt SLA.** `CP-001` và `CP-002` vẫn deferred. Các số đo smoke/OOM-fix trước đây không chứng minh tải đỉnh, độ bền dài hạn hoặc hiệu năng hiện tại.
3. **Chưa có cơ chế giám sát độ phủ và độ mới dữ liệu đủ tổng thể.** Nhiều nguồn được phép lỗi riêng lẻ/partial success; số market cấu hình không đồng nghĩa số market có dữ liệu đầy đủ.
4. **Chính sách giữ dữ liệu, cảnh báo dung lượng và phục hồi độc lập chưa hoàn chỉnh.** Kafka retention không tự xóa raw HDFS hoặc các index Elasticsearch; SecondaryNameNode/checkpoint không phải backup.
5. **Chất lượng ngữ nghĩa của nhãn AI chưa được đo bằng bộ dữ liệu con người gán nhãn.** Test schema/evidence không đo độ đúng của chủ đề.
6. **Quota/cache báo cáo bình luận đang theo từng API pod.** SQLite đặt trên `emptyDir`, nên hai replica không có một quota/cache chung và dữ liệu có thể mất khi pod thay.

Các điểm trên được tài liệu dự án nêu là ưu tiên hoặc giới hạn. Một số hạng mục khác — HA, bảo mật production, khả năng phục hồi khi mất node/zone, source migration, recommendation UI, đo lượt nghe thật — chỉ cần làm nếu mục tiêu sản phẩm/vận hành yêu cầu. Không nên coi tất cả là blocker để chạy demo.

## 2. Cách đọc trạng thái và độ tin cậy của bằng chứng

### 2.1. Nhãn dùng trong báo cáo

| Nhãn | Ý nghĩa |
|---|---|
| **Chưa hoàn thiện — đã ghi nhận** | Tài liệu/kế hoạch hiện hành nói rõ còn thiếu hoặc đang deferred. |
| **Đã có nền tảng, chưa đạt mục tiêu** | Có code/hạ tầng liên quan, nhưng chưa đáp ứng mục tiêu cuối hoặc chưa có bằng chứng đủ. |
| **Cần quyết định phạm vi** | Chưa thể gọi là lỗi trước khi chủ dự án chốt hành vi/sản phẩm mong muốn. |
| **Chỉ khi hướng production** | Không cần cho demo nội bộ; cần đánh giá nếu có người dùng/dữ liệu/vận hành production. |
| **Tài liệu lịch sử** | Có thông tin hữu ích nhưng không phải trạng thái hiện hành; không đưa thẳng vào backlog. |

### 2.2. Giới hạn thời gian của bằng chứng

- Tài liệu bàn giao ghi source tại commit trên và snapshot GKE vào **10/11/2026**.
- Báo cáo offline HDFS có metadata PDF ngày **21/11/2026**, nhưng không chỉ rõ Git SHA, phiên bản source, lần chạy batch hay run ID làm cơ sở.
- Vì vậy, báo cáo này xác nhận **những gì còn thiếu theo bằng chứng trong repository**, không xác nhận các CronJob, replica, quota, dữ liệu hoặc trạng thái GKE vẫn giữ nguyên vào ngày rà soát.
- Suite offline được tài liệu bàn giao ghi nhận là **493 PASS / 49 SKIP / 0 FAIL** ở một lượt trước đó. Lượt này không được chạy lại trong quá trình lập báo cáo.
- Worktree có thay đổi sẵn của người dùng (`.gitignore` sửa đổi và các file chưa được Git theo dõi). Không có thay đổi code nào được thực hiện khi lập báo cáo này; báo cáo mới cũng cần được chủ dự án review trước khi commit.

## 3. Backlog ưu tiên đề xuất

Ưu tiên dưới đây là đề xuất dựa trên tác động đến bốn chức năng hiện hành, không phải severity đã được chủ dự án phê duyệt. P1 là cải thiện trực tiếp độ trễ/độ tin cậy của demo; P2 là độ trưởng thành vận hành; P3 là phạm vi mở rộng hoặc production.

### MP-01 — Đưa các insight lịch sử sang materialized views

**Ưu tiên đề xuất:** P1 — tác động trực tiếp tới màn hình hiện hành.  
**Trạng thái:** Đã có batch views dùng cho catalog/tỉnh/analytics, nhưng chưa có serving path batch thay cho ba insight raw.

**Hiện trạng**

- `batch_views.py` đọc HDFS và publish các view/index như catalog, trending tỉnh và `music-an-*`.
- UI lifecycle, playlist và country hiện được API tính từ `music-insight-raw`, không đọc các view batch nói trên.
- API lọc raw theo thời gian/loại trước khi đọc, serialize công việc nặng trong mỗi process, cache response ngắn hạn và từ chối yêu cầu vượt 200.000 record. Đây là biện pháp giảm rủi ro RAM, không phải đường phục vụ lịch sử đã materialize.
- Tài liệu ghi cold request từng khoảng 38–80 giây trong một lượt đo cụ thể; đó không phải latency hiện tại hoặc SLA.
- HDFS có `music.country-charts`, nhưng batch typed `read_raw` hiện chưa đọc topic này. Country view cần xác định rõ nguồn dữ liệu và schema, không giả định batch hiện tại đã chứa đủ dữ liệu bản đồ.

**Công việc cần làm**

1. Thiết kế view/API riêng cho:
   - lifecycle theo identity, chart/source/scope, source period, capture completeness và history;
   - playlist membership theo `song_key`, source và playlist ID;
   - country winner theo ngày/kỳ nguồn, source, chart size/rank và các đóng góp dùng để giải thích.
2. Đọc dữ liệu từ HDFS theo contract đã thống nhất; đặc biệt quyết định xử lý `music.country-charts` và các mở rộng raw chỉ tồn tại trong JSON `value`.
3. Giữ nguyên semantics hiện hành: crawl time khác source period; chart thiếu/partial không được kết luận rời BXH; replay cùng snapshot không nhân kỳ; playlist ID được phân biệt theo source; nước/nguồn thiếu không bị gán 0.
4. Publish version/run metadata, xử lý first run rỗng, lỗi giữa chừng và concurrent runs. Không giả định nhiều view cùng publish là một transaction nguyên tử.
5. Đổi API sang query view phù hợp sau khi có oracle tương đương; giữ hành vi fail-closed, không dùng archive để che lỗi ES.

**Điều kiện nghiệm thu**

- Với cùng một tập raw bất biến, kết quả view và kết quả analyzer hiện tại khớp trên fixture/oracle độc lập cho lifecycle, playlist và country.
- Regression bao phủ replay, chọn capture mới nhất nguyên vẹn, snapshot thiếu, source period null, trùng playlist, Unicode và cửa sổ ngày biên.
- API không cần đọc toàn bộ raw records cho các yêu cầu đã được materialize; giới hạn và lỗi vượt giới hạn được định nghĩa rõ.
- Có phép đo cold/warm latency, lượng raw/view được đọc và tài nguyên API; mục tiêu latency được chủ dự án chốt trước khi tuyên bố đạt.
- Batch fail không làm API phục vụ một thế hệ dữ liệu trộn lẫn mà không có run/version metadata để phát hiện.

**Tham chiếu:** [PROJECT_PLAN.md](../PROJECT_PLAN.md), [api.py](../serving/api.py), [insights.py](../serving/insights.py), [batch_views.py](../spark/batch_views.py), [jobs_common.py](../spark/jobs_common.py), [tài liệu bàn giao](../18-tai-lieu-du-an-trien-khai-day-du.md).

### MP-02 — Xây dựng performance/load test có giới hạn và soak test

**Ưu tiên đề xuất:** P1 — cần trước khi công bố hiệu năng hoặc mở rộng tải.  
**Trạng thái:** `CP-001` và `CP-002` được ghi **DEFERRED**; runner `gke-performance` hiện BLOCKED vì chưa có scenario thực thi.

**Còn thiếu**

- Chưa có load profile baseline/moderate/peak với concurrency và thời lượng được chặn.
- Chưa có soak test ngắn theo dõi RAM, CPU, latency và tiến độ theo thời gian.
- Chưa có số liệu P50/P95/P99 hiện hành cho API; chưa có consumer lag mọi Kafka partition, peak throughput, memory growth lâu dài hoặc billing attribution.
- Request đồng thời hai insight cùng pod từng được kiểm tra, nhưng kết quả đó không phải bài load test/soak test.

**Công việc cần làm**

1. Chốt capacity target và tiêu chí dừng trước khi tạo scenario: số request đồng thời, loại endpoint, cửa sổ dữ liệu, thời lượng, memory/node guard và timeout.
2. Chạy trên stack test cô lập, dữ liệu/run ID riêng; không dùng pod, topic, index, checkpoint hoặc PVC dùng chung để tiêm tải/fault.
3. Ghi throughput, status/error rate, latency percentile, API RSS/cgroup, node CPU/RAM, batch duration và Kafka lag theo partition.
4. Lưu source SHA, ConfigMap/image identity, test config và raw result để có thể so sánh giữa các lượt.

**Điều kiện nghiệm thu**

- `CP-001` có executable bounded load test; `CP-002` có executable bounded soak test; cả hai chạy đúng ownership guard.
- Mọi metric chính có đơn vị, cách lấy, thời gian lấy mẫu, run identity và ngưỡng pass/fail được phê duyệt.
- Không có OOM/restart hoặc vượt giới hạn tài nguyên đã chốt; test tự dừng an toàn khi chạm guard.
- Kết quả được phân biệt rõ với smoke/integration test; SKIP/BLOCKED không được báo thành PASS.

**Tham chiếu:** [CLOUD_E2E_TEST_MATRIX.md](../tests/CLOUD_E2E_TEST_MATRIX.md), [CLOUD_TEST_ENVIRONMENT.md](../tests/CLOUD_TEST_ENVIRONMENT.md), [CLOUD_TEST_DESIGN.md](../tests/CLOUD_TEST_DESIGN.md), [tài liệu bàn giao](../18-tai-lieu-du-an-trien-khai-day-du.md).

### MP-03 — Theo dõi coverage, freshness và partial success theo nguồn

**Ưu tiên đề xuất:** P1 — cần để biết dashboard thiếu dữ liệu do nguồn hay do code.  
**Trạng thái:** Crawler có log provider và partial-success policy; chưa có báo cáo coverage/freshness tổng thể được xác nhận.

**Rủi ro hiện tại**

- `Completed`/exit thành công có thể vẫn là partial success; một provider lỗi không nhất thiết làm cả crawler fail.
- Có 76 market cấu hình không có nghĩa cả 76 market có đủ mọi feed, chart hoàn chỉnh hoặc cùng kỳ nguồn.
- Nguồn không công bố `source_period`, feed rỗng, thiếu bài hoặc snapshot không complete có thể tạo kết quả ít hơn mà không phải lỗi analyzer.
- Dashboard không được bù nước/ngày/source thiếu bằng số 0; vì vậy operator cần phân biệt “không có dữ liệu” với “đã đo bằng 0”.

**Công việc cần làm**

1. Định nghĩa record/job health tối thiểu: provider, market, chart family, source period, crawl time, số record, chart size/completeness, trạng thái partial/failure và lý do.
2. Lưu trạng thái theo lần chạy để xem coverage/freshness qua thời gian, không chỉ dựa vào log Job gần nhất.
3. Tạo dashboard hoặc endpoint vận hành tách khỏi insight UI; cảnh báo nguồn stale, nhiều lần lỗi liên tiếp, giảm coverage bất thường, thiếu source period và Job partial kéo dài.
4. Quy định nguồn nào là bắt buộc cho một kết quả, nguồn nào optional; không biến danh sách provider thành yêu cầu tất cả phải thành công.

**Điều kiện nghiệm thu**

- Có thể trả lời với bằng chứng: lần crawl gần nhất của từng provider/market, kỳ nguồn cuối, lượng record, completeness và lỗi gần nhất.
- Test cho partial success chứng minh trạng thái nguồn lỗi vẫn được ghi nhận, không bị che bởi Job-level success.
- Không dùng số sample cũ trong tài liệu crawl làm coverage hiện tại.

**Tham chiếu:** [PROJECT_PLAN.md](../PROJECT_PLAN.md), [common.py](../crawler/common.py), [run_crawler.py](../crawler/run_crawler.py), [src_country_public.py](../crawler/src_country_public.py), [tài liệu bàn giao](../18-tai-lieu-du-an-trien-khai-day-du.md).

### MP-04 — Chính sách retention, dung lượng và cảnh báo dữ liệu

**Ưu tiên đề xuất:** P1/P2 tùy thời gian cụm chạy.  
**Trạng thái:** Dữ liệu tiếp tục tăng; tài liệu ghi chưa có retention/ILM tổng thể đồng bộ cho HDFS, Elasticsearch, Kafka và metrics history.

**Công việc cần làm**

1. Chốt retention theo loại dữ liệu cho Kafka, HDFS raw, HDFS views/checkpoints, `music-insight-raw`, comments, realtime aggregates và `music-metrics-history`.
2. Phân biệt dữ liệu nguồn cần giữ để replay/audit với index có thể tái tạo từ HDFS; ghi rõ điều kiện xóa, quyền sở hữu và cách phục hồi.
3. Thêm cảnh báo dung lượng Kafka PVC, HDFS DataNode/NameNode metadata, ES data nodes, tăng trưởng raw/index và backlog batch.
4. Xác định quy trình khi raw vượt API cap: materialized view/archival/retention có kế hoạch, không xóa dữ liệu tùy tiện để làm request qua.
5. Định nghĩa cleanup batch checkpoint theo run ownership và tuổi; không xóa checkpoint streaming hoặc PVC bằng wildcard.

**Điều kiện nghiệm thu**

- Có retention table được duyệt, ước tính tăng trưởng/capacity theo quan sát thực tế và ngưỡng cảnh báo.
- Job cleanup chỉ xóa dữ liệu đã hết hạn/được tái tạo, có dry-run, audit log và test từ chối xóa path ngoài ownership.
- Có kiểm tra sau retention để xác nhận raw cần cho batch/replay và checkpoint đang hoạt động không bị ảnh hưởng.

**Tham chiếu:** [tài liệu bàn giao](../18-tai-lieu-du-an-trien-khai-day-du.md), [batch_views.py](../spark/batch_views.py), [k8s/](../k8s).

### MP-05 — Dùng quota/cache báo cáo bình luận chung giữa các API replica

**Ưu tiên đề xuất:** P1 nếu giữ nhiều API pod; nếu chỉ demo một pod ổn định thì P2.  
**Trạng thái:** Đã có SQLite, quota atomic trong một DB và single-flight trong một process; nhưng DB đặt trên `emptyDir` riêng của pod.

**Hệ quả**

- Mỗi pod có usage counter riêng, nên quota cấu hình không đồng nghĩa quota toàn cluster.
- Request được cân bằng sang pod khác có thể không dùng lại cache của pod trước.
- Pod thay mới làm mất cache/quota history trên volume tạm.
- Lock trong process không tuần tự hóa báo cáo giữa hai replica.

**Công việc cần làm**

1. Chọn store chung phù hợp (database/cache bền vững có transaction/atomic reservation) hoặc chốt rõ một replica/limitation được chấp nhận.
2. Định nghĩa quota theo comments reserved, ngày UTC, xử lý retry và batch thất bại; tránh đếm hai lần khi request retry.
3. Định nghĩa TTL, kích thước/cleanup cache và bảo vệ dữ liệu comment/evidence trong store.
4. Kiểm tra concurrent requests đi qua nhiều API replicas và restart pod.

**Điều kiện nghiệm thu**

- Nhiều replica cùng chia sẻ một quota, không vượt quota khi request đồng thời.
- Cache key vẫn phụ thuộc prompt version, model, input sample và context; thay prompt/dữ liệu tạo report mới.
- Khôi phục/restart không reset quota ngoài chính sách; lỗi store hiển thị rõ, không trả success giả.
- Có chính sách backup/retention và quyền truy cập cho nội dung report.

**Tham chiếu:** [comment_topics.py](../serving/comment_topics.py), [k8s/60-serving.yaml](../k8s/60-serving.yaml), [tài liệu bàn giao](../18-tai-lieu-du-an-trien-khai-day-du.md), [PROJECT_PLAN.md](../PROJECT_PLAN.md).

### MP-06 — Đánh giá chất lượng nhãn/chủ đề AI bằng người gán nhãn

**Ưu tiên đề xuất:** P2 — bắt buộc nếu kết quả được dùng để báo cáo/ra quyết định.  
**Trạng thái:** Cấu trúc JSON, keyword count và evidence IDs có kiểm tra; độ chính xác/ngữ nghĩa chưa có benchmark trên tập gán nhãn.

**Công việc cần làm**

1. Lập tập mẫu bình luận có quyền sử dụng, ẩn danh phù hợp, đa dạng bài/ngôn ngữ/kiểu bình luận.
2. Tạo hướng dẫn gán nhãn cho keyword, topic, evidence support, nhãn chung chung, sarcasm/spam và trường hợp không đủ bằng chứng.
3. Có ít nhất hai người gán nhãn một phần tập để đo đồng thuận; xử lý bất đồng trước khi dùng làm oracle.
4. Đánh giá model/prompt version theo precision/recall hoặc rubric phù hợp; báo riêng keyword extraction và topic assignment.
5. Kiểm tra tác động khi thay model/prompt, cắt batch, giới hạn mẫu và thay sort recent/popular.

**Điều kiện nghiệm thu**

- Có dataset/version và rubric được duyệt, metric có định nghĩa và báo cáo lỗi định tính.
- Có ngưỡng chấp nhận do chủ sản phẩm chốt; không tự đặt một con số đạt nếu chưa thống nhất.
- Model output không được mô tả đại diện toàn bộ khán giả; kết luận luôn gắn với sample size/cửa sổ/sort.

**Tham chiếu:** [PROJECT_PLAN.md](../PROJECT_PLAN.md), [comment_topics.py](../serving/comment_topics.py), [tài liệu bàn giao](../18-tai-lieu-du-an-trien-khai-day-du.md).

## 4. Hạng mục kiểm thử cloud/recovery còn deferred

Các hạng mục dưới đây được liệt kê trong cloud test design/matrix. Chúng không phải test PASS và không nên chạy trên cluster dùng chung. Mọi thử nghiệm cần stack/resource có ownership rõ ràng, ngân sách nếu phát sinh và cleanup có guard.

| ID | Việc còn thiếu | Cần quyết định/làm gì | Điều kiện cần trước khi gọi hoàn tất |
|---|---|---|---|
| **CP-001** | Load test baseline/moderate/peak | Thiết kế bounded HTTP load; đo latency, lỗi, lag và tài nguyên. Xem MP-02. | Scenario chạy được, oracle/threshold được duyệt, artifact đầy đủ. |
| **CP-002** | Soak ngắn và quan sát memory | Theo dõi RAM/CPU/latency/lag trong thời lượng hữu hạn, có stop guard. | Không OOM hoặc leak vượt ngưỡng được duyệt; test tự dừng an toàn. |
| **CD-001** | Watermark boundary, record trễ hơn watermark, timestamp tương lai bất thường | Trước hết chốt accepted lateness/future timestamp policy; cô lập query/checkpoint riêng. | Có policy nghiệp vụ và test stateful thật xác nhận boundary/late/future behavior. |
| **CD-002** | Recommendation sau batch similarity/replay | Chỉ làm nếu còn mục tiêu vận hành recommendation; không thuộc 4 tab UI. | Có catalog/history riêng, chạy batch similarity/realtime thật và oracle end-to-end. |
| **CD-003** | Batch/realtime publish đồng thời, rollout/rollback ConfigMap, graceful termination | Chốt publication/version visibility contract và cách khôi phục code ConfigMap. | Test xác định phiên bản đầu vào/đầu ra, không trộn view thế hệ mà không phát hiện. |
| **CD-004** | Checkpoint corruption, HDFS node loss, network partition | Cần môi trường stateful riêng; không phá volume/checkpoint dùng chung. | Có fault scope, history oracle, restore procedure và bằng chứng không mất dữ liệu theo mục tiêu. |
| **CD-005** | Workload Identity/IAM denial, PVC/PD restore, image-pull failure | Cần quyền và ngân sách hạ tầng được phê duyệt; profile ephemeral hiện tại không kiểm chứng các trường hợp này. | Least-privilege identity cùng bài restore/denial được thực thi trong project cô lập. |
| **CD-006** | Multi-hour soak, tăng trưởng state, autoscaling/scalability | Không stress vô hạn; phải có capacity/budget guard riêng. | Có thời lượng/concurrency/node cap, metric tăng trưởng state và tiêu chí dừng. |
| **CD-007** | Độ ổn định public source và migration HTML/API | Mock regression hiện có không thay kiểm tra thay đổi contract của provider. | Test có kiểm soát theo provider, giới hạn request, lưu fixture/evidence và không phụ thuộc API key thật nếu không cần. |

Ngoài các mã trên, tài liệu còn ghi chưa có coverage đầy đủ cho full-network partition, schema incompatibility, exact recovery ở môi trường production, ES multi-node recovery, zone outage và khả năng phục hồi dữ liệu khi mất PVC/node. Bài checkpoint `CH-001` kiểm chứng một kịch bản SecondaryNameNode có giới hạn trên môi trường owned; **không** chứng minh backup ngoài cluster, lịch 15 phút production, HA hoặc restore sau mất volume.

**Tham chiếu:** [CLOUD_E2E_TEST_MATRIX.md](../tests/CLOUD_E2E_TEST_MATRIX.md), [CLOUD_TEST_DESIGN.md](../tests/CLOUD_TEST_DESIGN.md), [CLOUD_TEST_ENVIRONMENT.md](../tests/CLOUD_TEST_ENVIRONMENT.md), [test_hdfs_checkpoint.py](../tests/cloud/test_hdfs_checkpoint.py).

## 5. Rủi ro production — chỉ làm khi mục tiêu yêu cầu

Những việc dưới đây không nhất thiết cần cho demo trong mạng kiểm soát. Nếu đưa hệ thống cho người dùng thật hoặc dữ liệu nhạy cảm, cần xử lý trước khi tuyên bố production-ready.

### MP-07 — Bảo mật truy cập và phân vùng mạng

**Hiện trạng theo tài liệu:** không có đăng nhập/phân quyền ứng dụng; Kafka plaintext; Elasticsearch security off; HDFS permissions off; chưa có bộ NetworkPolicy/Workload Identity least-privilege hoàn chỉnh. NodePort không tự có nghĩa là public, nhưng cũng không phải biện pháp xác thực.

**Việc cần làm:** threat model; authn/authz; TLS cho các đường cần thiết; giới hạn network exposure; service account/quyền tối thiểu; tách Secret khỏi `.env` dùng chung; rà quyền đọc logs/backup; kiểm tra API/ES/Kafka/HDFS từ ngoài namespace.

**Nghiệm thu:** kiểm thử truy cập trái phép bị từ chối, secret không xuất hiện trong source/log/manifest công khai, service nội bộ không mở ngoài dự kiến, quyền workload được kiểm chứng bằng test denial/allow.

### MP-08 — Backup/restore và HA có kiểm chứng

**Hiện trạng theo tài liệu:** một NameNode và một zone; replication không thay backup; PVC/emptyDir có vòng đời khác nhau; checkpoint không phải failover. Chưa có bằng chứng diễn tập restore độc lập toàn bộ dữ liệu/state.

**Việc cần làm:** định nghĩa RPO/RTO cho demo/production; backup metadata NameNode và dữ liệu cần giữ; xác định ES index có thể tái tạo từ HDFS; quy trình restore PVC/PD/HDFS/ES; diễn tập theo scope/budget. Nếu cần HA, thiết kế đa zone/NameNode/ES và đánh đổi chi phí trước.

**Nghiệm thu:** restore vào môi trường cô lập từ backup thực, đối chiếu file/block/record IDs và API output; thời gian thực tế được đo; runbook không xóa volume/checkpoint để “sửa” lỗi.

### MP-09 — Retention và khả năng kiểm toán AI/dữ liệu

Hạng mục MP-04 bao phủ retention kỹ thuật. Nếu dùng báo cáo bình luận cho sản phẩm, cần thêm chính sách lưu text/evidence, thời hạn, quyền truy cập và xóa; OpenAI usage/retention phải được xét theo chính sách tổ chức. Tài liệu hiện không chứng minh có chính sách toàn diện này.

### MP-10 — Bảo đảm reproducible deploy

Ứng dụng Python/static được mount từ ConfigMap; dependency được tải lúc startup; image tag nền không đại diện cho toàn bộ phiên bản code/dependency. Rollback image đơn lẻ không khôi phục nội dung ConfigMap. Đây là rủi ro tái lập/rollback khi vận hành nghiêm túc.

**Việc cần làm:** pin dependency transitive, ghi hash source/config và image digest, kiểm version từng pod, định nghĩa rollback đồng bộ code ConfigMap/checkpoint/schema; cân nhắc immutable application image nếu yêu cầu.

**Nghiệm thu:** dựng lại cùng revision trong môi trường mới; manifest/config/source hashes xác định được; rollback có test và không tái sử dụng checkpoint không tương thích.

**Tham chiếu:** [tài liệu bàn giao](../18-tai-lieu-du-an-trien-khai-day-du.md), [deploy.sh](../scripts/deploy.sh), [update-code.sh](../scripts/update-code.sh), [k8s/](../k8s).

## 6. Hạng mục cần chốt phạm vi trước khi đưa vào backlog thực thi

### 6.1. Thuật toán/listening feedback và recommendation

- Dashboard hiện không có nút play/skip/like hoặc `/api/listen`; simulator tạo events không phải người nghe thật.
- `listen_ms` từ simulator/legacy flow không đo playback thật; không thể dùng để tuyên bố tỷ lệ nghe hết/bỏ qua sớm.
- Recommendation còn code backend/streaming nhưng không thuộc bốn tính năng hiện hành.
- Nếu muốn triển khai, cần chốt có player trong ứng dụng hay chỉ mở link ngoài, consent/telemetry, playback identity, định nghĩa completion/skip và cách tách event mô phỏng khỏi event thật.

**Không đưa task “thêm listening feedback/recommendation UI” vào backlog bắt buộc nếu chưa có yêu cầu sản phẩm.** Nếu chỉ thống kê backend thử nghiệm thì phải gắn nhãn simulator và không diễn giải là hành vi người dùng thật.

### 6.2. Ý tưởng lan rộng qua tỉnh

Ý tưởng geographic spread trong tài liệu cũ được ghi “để bàn bạc sau”, không nằm trong phạm vi dashboard hiện hành. Muốn làm phải xác định ngưỡng tín hiệu, coverage Trends, hiệu ứng cửa sổ trượt và cách không kết luận từ tỉnh thiếu dữ liệu.

### 6.3. Quy tắc xử lý event ID trùng nhưng payload mâu thuẫn

Test design ghi nhận chưa có policy tie-break chính thức khi cùng `event_id` xuất hiện với action/source/payload khác nhau. Cần chốt **first-wins / reject-quarantine / latest-wins** (hoặc policy khác), xác định phạm vi dedup giữa partition/window/batch, rồi bổ sung test đảo thứ tự. Không nên gọi đây là bug đã xác nhận trước khi có contract.

### 6.4. Playlist position vượt `playlist_size`

Test design cũng ghi nhận schema hiện hành không bắt buộc `playlist_size` cho mọi nguồn. Cần chốt có yêu cầu loại position vượt declared size hay không; nếu có, quy định nguồn nào cung cấp size đáng tin và hành vi khi size thiếu. Không trộn yêu cầu legacy của playlist exposure với membership UI hiện tại.

**Tham chiếu:** [docs/07-y-tuong-phan-tich-du-lieu-crawl.md](07-y-tuong-phan-tich-du-lieu-crawl.md), [TEST_DESIGN.md](../tests/TEST_DESIGN.md), [TEST_MATRIX.md](../tests/TEST_MATRIX.md), [docs/09-four-features-implementation.md](09-four-features-implementation.md).

## 7. Chất lượng tài liệu và đồng bộ báo cáo offline

### MP-11 — Đồng bộ test matrix lịch sử với hợp đồng hiện hành

[TEST_MATRIX.md](../tests/TEST_MATRIX.md) tự ghi là baseline/regression model, không phải đặc tả dashboard hiện tại; tuy nhiên trong bảng vẫn có nhiều dòng mô tả `/api/listen`, `feedback` và giả định bốn insight route gồm `feedback`. Hợp đồng hiện hành không có route/UI đó.

**Việc cần làm:** giữ lại phần test legacy có giá trị nhưng thêm cột `legacy/not in current UI` hoặc chuyển sang phụ lục; sửa các dòng mô tả route hiện hành; thêm liên kết rõ tới API/UI hiện tại. Không xóa testcase chỉ để làm gọn matrix nếu code/test đó vẫn được duy trì.

**Nghiệm thu:** người đọc phân biệt được test legacy, test hiện hành, deferred design và test đã chạy; không còn mô tả `/api/listen` như API đang phục vụ.

### MP-12 — Gắn version/run identity cho báo cáo offline HDFS

Báo cáo PDF mô tả pipeline và công thức, nhưng thiếu Git SHA, run ID, ngày chạy batch và nguồn số liệu đi kèm. Một số câu như “Source of Truth”, “phục vụ Dashboard”, hoặc “nhật ký nghe” có thể bị hiểu rộng hơn hiện trạng:

- Batch HDFS có pipeline/view thực, nhưng ba tab lịch sử hiện vẫn đọc raw insight từ API.
- Country chart topic có trong luồng raw/insight nhưng chưa được batch typed `read_raw` dùng như các topic chart/playlist/comments/events/trends.
- Báo cáo nói tín hiệu event `play/like`; trong code batch, tập event có thể chọn cả hai action nhưng giá trị `plays` dùng trong smoothing là lượt `play`; `likes` được tổng hợp riêng. Cần ghi đúng phép tính theo source revision khi cập nhật báo cáo.
- Tài liệu bàn giao cho biết batch province/similarity/recommendation là backend; không phải các tab UI hiện hành.

**Việc cần làm:** khi cập nhật PDF/Markdown, ghi commit, batch run ID, thời điểm, input window, topic được đọc, output index/view và phân biệt code đã có với metric đã quan sát. Không dùng một PDF không có source identity làm bằng chứng trạng thái live.

### MP-13 — Làm rõ dữ liệu lịch sử `tmp/` trong repository

Tại checkout được kiểm tra có **2.100 tracked paths**, trong đó **1.923 dưới `tmp/`**; tài liệu bàn giao giải thích đây là lịch sử đã tracked từ trước, không nằm trong ConfigMap runtime. Đây là vấn đề maintainability/clone size, không phải lỗi chạy hệ thống.

**Việc cần làm nếu muốn dọn:** lập inventory và phân loại giá trị lưu trữ; xác định phần cần giữ cho báo cáo/traceability; chuyển archive cần giữ sang nơi có version/retention; sau đó mới đề xuất untrack/xóa theo lô có review. Không xóa hoặc rewrite history chỉ dựa vào tên `tmp/`.

### MP-14 — Diễn tập quy trình dựng mới trên project GCP độc lập

Hướng dẫn tài khoản mới được đối chiếu với source nhưng tài liệu nói rõ chưa được diễn tập trên tài khoản mới. Đây không phải blocker nếu không cần chuyển giao/dựng cụm mới; là hạng mục cần làm khi yêu cầu portability được cam kết.

**Điều kiện nghiệm thu:** project test có billing/quota được chấp thuận; dựng stack theo đúng revision, crawl bounded, kiểm tra bốn màn hình, ghi chi phí/tài nguyên phát sinh, rồi dừng theo runbook mà không xóa PVC cần giữ.

**Tham chiếu:** [báo cáo offline HDFS](references/báo-cáo-offline-hdfs.pdf), [docs/15](15-trien-khai-tai-khoan-gcp-khac.md), [docs/17](17-tam-dung-va-bat-lai-gke.md), [docs/04](04-kiem-thu.md), [docs/06](06-bao-cao-du-lieu-crawl.md).

## 8. Các mục không tính là công việc chưa làm

1. **Bốn dashboard feature đã có code và từng được kiểm chứng ở mức giới hạn.** Không cần “xây lại dashboard”; việc còn lại là latency, coverage, độ bền và benchmark như các task ở trên.
2. **Batch layer/HDFS không phải chưa được triển khai.** Batch views và similarity có code/lịch; mục còn thiếu là view phù hợp để phục vụ ba tab lịch sử, consistency/versioning và mức kiểm chứng vận hành.
3. **Ý tưởng cũ trong `docs/07` không mặc định là backlog.** Tài liệu tự cảnh báo đã bị thay thế; feedback nghe không còn UI, geographic spread để thảo luận, còn phân tích country hiện đã có đường triển khai mới.
4. **Số liệu trong `docs/06` là crawl mẫu lịch sử.** Không cập nhật dashboard/nguồn dựa trên số liệu đó như thể là coverage hiện nay.
5. **Không cần dùng simulator/backfill 150.000 events để dashboard có dữ liệu.** Events giả lập chỉ thuộc luồng backend; không thay dữ liệu BXH/playlist/country/comment.
6. **`pytest` pass không có nghĩa cloud E2E/performance pass.** Cloud tests opt-in; SKIP/BLOCKED vẫn là chưa có bằng chứng.
7. **ES green, pod Ready hoặc Job Completed không chứng minh dữ liệu đủ/đúng.** Cần đối chiếu crawl status, source period, Kafka offset, HDFS, ES và API theo đúng test oracle.
8. **Không có TODO/FIXME marker code nào được tìm thấy trong lượt tìm kiếm này.** Backlog chủ yếu nằm trong kế hoạch, test design, giới hạn vận hành và tài liệu; điều đó không chứng minh không còn bug chưa phát hiện.

## 9. Lộ trình đề xuất

### Giai đoạn A — Cải thiện trải nghiệm hiện hành

1. Chốt semantics và schema của lifecycle/playlist/country batch views.
2. Thực hiện MP-01, gồm country topic path và kiểm tra parity với analyzer hiện hành.
3. Bổ sung MP-03 để có thể thấy độ mới/coverage và lỗi partial theo từng nguồn.
4. Chạy bounded performance test MP-02 sau khi có view/API path mới; đo baseline trước/sau.

### Giai đoạn B — Vận hành có kiểm soát

1. Chốt retention/capacity/alert policy MP-04.
2. Nếu giữ nhiều API replicas, triển khai shared quota/cache MP-05.
3. Tạo bộ dữ liệu đánh giá AI và tiêu chí chấp nhận MP-06.
4. Chạy các cloud reliability case đã được phê duyệt; chỉ đưa CD-001/003 vào sau khi chốt policy/publication contract.

### Giai đoạn C — Chỉ khi nhận mục tiêu production

1. Threat model và hoàn thiện MP-07.
2. Chốt RPO/RTO, backup/restore/HA và thực hiện MP-08.
3. Cải thiện reproducible build/rollback MP-10.
4. Chỉ mở rộng listening feedback, recommendation, geographic spread hoặc thêm provider sau khi có quyết định phạm vi, dữ liệu và acceptance criteria.

## 10. Các quyết định cần chủ dự án chốt

| Câu hỏi | Vì sao cần quyết định |
|---|---|
| Đây là demo học thuật hay hệ thống production có người dùng thật? | Quyết định mức ưu tiên auth/TLS/HA/backup/monitoring. |
| Latency mục tiêu cho lifecycle/playlist/country là bao nhiêu? | Làm cơ sở thiết kế materialized views và nghiệm thu load test. |
| Cần giữ raw/comments/events/metrics trong bao lâu? | Cần cho retention, disk capacity, chi phí và quyền riêng tư. |
| Nguồn/market nào bắt buộc để gọi một kết quả là đủ? | Tránh hiểu partial success là đủ hoặc đòi mọi provider luôn thành công. |
| Có đưa listening feedback/recommendation/geographic spread vào UI không? | Những luồng này hiện không thuộc dashboard hiện hành; listening simulator không phải hành vi thật. |
| Quota bình luận là theo pod hay toàn hệ thống? | Hiện có nhiều API replica nhưng quota SQLite không chia sẻ. |
| Mức đánh giá AI nào đủ để dùng kết quả? | Cần rubric, tập nhãn và ngưỡng chấp nhận do chủ sản phẩm duyệt. |
| Có ngân sách/môi trường cloud riêng cho recovery/performance/restore test không? | Các bài kiểm thử có state/fault không được chạy trên cluster dùng chung. |

## 11. Nguồn đối chiếu chính

- [Tài liệu bàn giao dự án](../18-tai-lieu-du-an-trien-khai-day-du.md) — kiến trúc, trạng thái, giới hạn, snapshot cloud, test và vận hành.
- [Báo cáo offline HDFS](references/báo-cáo-offline-hdfs.pdf) — mô tả batch layer/công thức; không có Git SHA/run ID.
- [PROJECT_PLAN.md](../PROJECT_PLAN.md) — năm ưu tiên tiếp theo.
- [docs/04 — Kiểm thử hiện hành](04-kiem-thu.md) và [docs/16 — Thay đổi ngày 10/11](16-cap-nhat-music-pulse-2026-11-10.md).
- [CLOUD_E2E_TEST_MATRIX.md](../tests/CLOUD_E2E_TEST_MATRIX.md), [CLOUD_TEST_DESIGN.md](../tests/CLOUD_TEST_DESIGN.md), [CLOUD_TEST_ENVIRONMENT.md](../tests/CLOUD_TEST_ENVIRONMENT.md) — deferred designs, giới hạn scope và safety guard.
- [TEST_MATRIX.md](../tests/TEST_MATRIX.md) và [TEST_DESIGN.md](../tests/TEST_DESIGN.md) — test legacy/current và các quyết định contract chưa chốt.
- [docs/07 — Ý tưởng phân tích dữ liệu crawl](07-y-tuong-phan-tich-du-lieu-crawl.md) — tài liệu ý tưởng lịch sử; phải đọc cùng cảnh báo phạm vi ở đầu file.

