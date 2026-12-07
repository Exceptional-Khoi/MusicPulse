# Chiến dịch kiểm thử đối kháng — thiết kế, 08/11/2026

## Đối tượng và hai pha

Baseline lịch sử của chiến dịch phát hiện lỗi là **main sạch, commit `4ab6c756adb36ba96ec7c67883ce448bff928817`**. Checkout hiện tại đã có các thay đổi sản phẩm sau chiến dịch; không còn là baseline sạch. Báo cáo/bằng chứng trước sửa được giữ riêng, không ghi đè bằng kết quả mới. Hợp đồng UI/API hiện hành nằm trong [bốn tính năng](../docs/09-four-features-implementation.md). Các phần inventory/oracle lịch sử bên dưới giải thích test model/legacy, không phải danh sách endpoint hay màn hình đang chạy.

PHA 1: đọc tài liệu/code, viết test và matrix. PHA 2 chỉ bắt đầu sau khi lưu `test_reports/PHASE1_COMPLETE.json`. Khi PHA 2 tìm thấy test sai, lưu lý do điều chỉnh và bằng chứng; không đổi oracle để che bug. Có thể bổ sung regression nhỏ để xác minh phát hiện ở PHA 2, phải ghi rõ đó là bước đào sâu.

Mã test nằm trong `tests/adversarial/`. Mặc định source là root repository nếu có `serving/insights.py`; biến `QA_SOURCE_ROOT` cho phép chọn checkout khác. Cài `requirements-dev.txt` rồi chạy `python -m pytest tests`. Các test cũ của main được giữ nguyên. Dependency thật yêu cầu manifest container local thuộc quyền sở hữu chiến dịch, nếu không thì đánh dấu BLOCKED. Performance artifacts mặc định dùng tmp_path khi không chạy qua report harness.

## Khảo sát hệ thống thực tế

Đã đối chiếu README, PROJECT_PLAN, tài liệu 07/09/10, workflow, API và các module liên quan. Inventory AST, interfaces và SHA-256 của production source nằm trong `test_reports/SOURCE_INVENTORY.json`.

| Nhóm | Vai trò và trạng thái thực tế | Input → output | Dependency / điểm rủi ro |
|---|---|---|---|
| `serving/insights.py` | Phân tích thứ hạng, playlist và bản đồ | raw dict có record_type, platform_id, source_period, timestamp → kết quả JSON | Độ đầy đủ snapshot, phân biệt kỳ nguồn và lúc crawl, khử trùng, kiểm tra số và ID |
| `serving/api.py` | FastAPI với backend archive, ES raw và materialized | HTTP → JSON | Validation, phân trang ES, timeout, giới hạn bộ nhớ và các route đã gỡ trả 404 |
| `serving/comment_topics.py` | Chọn mẫu bình luận và tạo báo cáo | Bình luận theo bài → từ khóa, chủ đề và trích đoạn | Ngày công bố, báo cáo lưu đệm, hạn mức AI và lỗi từ dịch vụ mô hình |
| `serving/static/insights.*` | Dashboard duy nhất trên main | API JSON → DOM và form thao tác | XSS, trạng thái lỗi, kết quả rỗng, stale request; dùng textContent |
| API vận hành | Bảng xếp hạng realtime và theo dõi Spark | ES realtime → JSON | Trạng thái dịch vụ và tiến độ xử lý |
| `crawler/common.py` | Session retry, record builders và sinks hiện hành | HTTP/record → Kafka, stdout hoặc JSONL | Timeout, dữ liệu thiếu, async delivery failure, serialization, tên file topic |
| `crawler/src_*` | Apple, Spotify/Kworb, Zing, YouTube | HTTP JSON/HTML → chart, playlist và bình luận | Schema drift, rate-limit, period metadata, malformed HTML, pagination |
| `crawler/run_crawler.py` | Entrypoint CronJob và isolation theo nguồn | job/sources/env → sink + exit code | Partial success/strict mode; empty source; lỗi sink |
| `crawler/simulator.py` | Tạo events giả lập | Catalog + cấu hình → music.events | Phải tách source simulator khỏi web; không phải người nghe thật |
| `shared/textnorm.py` | Chuẩn hóa khóa bài và thể loại cho crawler, Spark và API | Unicode, tên bài và nghệ sĩ → khóa và thể loại | Latin-only slug, version distinctions, artist splitting |
| `spark/speed_layer.py` | Raw ingest, raw insight, BXH realtime và mẫu bình luận | Kafka → HDFS raw và Elasticsearch | Checkpoint, raw volume, replay |
| `spark/jobs_common.py` | Schema và hàm ghi dữ liệu chung | DataFrame → HDFS/ES | Lỗi ghi một phần và ID ổn định khi xử lý lại |
| `spark/batch_insights.py`, `spark/batch_retention.py` | Dựng, công bố và quản lý lịch sử dashboard | HDFS → bản dữ liệu có phiên bản và alias Elasticsearch | Kiểm tra stage, publish, rollback và retention trong môi trường có Spark |
| `k8s/`, scripts | Standard Kubernetes deployment, code qua ConfigMap | YAML/Bash → cluster | Namespace/reference, probes, resources, injected env ports, LF, dependency order |
| CI | pytest, compileall, bash -n | Push/PR → checks | Tài liệu đã thừa nhận YAML parse không phải API schema; campaign bổ sung offline schema validation |

Tài liệu 07 giữ thiết kế ý tưởng ban đầu và được gắn nhãn tham khảo. README/PROJECT_PLAN/tài liệu 09 hiện mô tả bốn tính năng Music Pulse, trong đó có phân tích bình luận bằng LLM. Số test/tích hợp mà báo cáo lịch sử kể lại không được đưa vào kết quả chạy mới; lấy collection/JUnit mới làm bằng chứng.

## Oracle và bất biến

- **Vòng đời:** 3 kỳ nguồn được quan sát mới đủ luật tăng/giảm; stable có biên độ ≤3. Chỉ snapshot đủ hạng, đủ ID mới là bằng chứng rời BXH. Không dùng ngày crawl để chế tạo kỳ nguồn.
- **Playlist:** đếm membership theo nguồn và playlist ID, kể cả playlist chưa phân loại và bản sao BXH. Kiểm tra khử trùng và đường dẫn playlist.
- **Bản đồ:** tính độc lập điểm từ thứ hạng và kích thước BXH, trung bình theo nguồn và ngày có dữ liệu. Kiểm tra bài dẫn đầu và điểm khi đảo hoặc lặp dữ liệu.
- **Bình luận:** đối chiếu mẫu theo bài và ngày công bố. Chủ đề và từ khóa cần bằng chứng trích từ mẫu. Kiểm tra báo cáo, cache và lỗi thiếu cấu hình AI.
- **HTTP:** TestClient chạy handler ASGI thật. Dependency HTTP có MockTransport ở test offline; không mock cả handler. Test limit vẫn decode thật từng raw record, chỉ thay bước phân tích sau read-limit để cô lập hợp đồng phân trang.
- **State/ES helper:** compile/call function AST thực với doubles, ghi rõ unit contract. Không gắn nhãn Spark integration hay exactly-once cho kết quả này.
- **Kubernetes:** parsing/reference và OpenAPI schema là hai mức khác nhau. Không gọi apply/delete, không chạy script fault tolerance lên GKE.
- **Performance:** đo perf_counter, process CPU, tracemalloc; không tự đặt SLA hoặc bịa throughput. Dataset bounded, không stress GCP.

## Kỹ thuật đối kháng

Test cố định gồm equivalence partitions, biên, decision tables và state transitions. Hypothesis kiểm tra các thuộc tính như bất biến khi lặp BXH và chuẩn hóa Unicode tương đương. Function-scoped fixture của các test này chỉ trả module không giữ trạng thái hoặc đường dẫn.

Metamorphic tests kiểm tra duplicate replay, đảo thứ tự, canonical Unicode và không mutate input. Differential tests tự tính công thức. Faults được tiêm vào HTTP, Kafka producer double, ES writer và filesystem. Concurrency dùng ThreadPoolExecutor cùng Event với deadline; không sleep để đoán thứ tự. Network ngoài loopback bị chặn trong offline tests.

Browser security test chạy DOM/JS thật, nhưng mọi HTTP route được fulfill bằng fixture. Đây là kiểm thử giao diện với backend giả, không phải E2E hệ dịch vụ. Không gửi fixture tới API đang port-forward trên máy.

## Môi trường và integration

Không dùng cụm GCP hiện có, kể cả để chèn event thử, restart hay tiêm lỗi. Không tạo tài nguyên cloud tính phí. PHA 2 sẽ kiểm tra Docker/local packages read-only. Nếu có Docker phù hợp, chỉ được tạo container riêng, có label campaign, cổng loopback và giới hạn RAM. Integration chỉ được chạy khi ownership manifest xác minh container thuộc campaign; không mặc định localhost:9200 là môi trường test.

R01/R02 kiểm tra ES thật; R03 Kafka thật; R04 Spark file-source/checkpoint thật nếu có PySpark và runtime phù hợp. R05 là **danh sách kế hoạch cluster NOT RUN**, không phải test fault đã thực thi: full E2E, outage broker/HDFS, consumer restart, late/watermark, corrupted checkpoint, schema evolution và state growth. Một bài test file-source Spark không chứng minh pipeline Kafka→HDFS→ES exactly-once.

Fault semantics cần cluster: kiểm soát input UUID, checkpoint/offset trước-sau, số record HDFS/ES/API, inject failure vào từng boundary, rồi đối chiếu không mất/trùng. Các script fault/scalability hiện có có lệnh delete/scale không có guard context test; chỉ audit, không chạy.

## Coverage, mutation, lặp lại và bằng chứng

Đo statement/branch coverage trên các nhóm source còn trong repo (`serving`, `crawler`, `shared` và `spark`), kể cả file không import. Ghi rõ phép đo dùng dependency giả lập hay dịch vụ thật.

Fixture mutation có thể đảo điều kiện tăng hạng trong bộ nhớ qua `QA_MUTANT=lifecycle_direction`. Chạy với test vòng đời tương ứng và ghi lại kết quả subprocess.

Chạy baseline, các nhóm test mới, full suite, rồi lặp subset quan trọng bằng seed khác và đảo thứ tự node IDs. Artifact lưu nodeid/ID, input parametrized, expected, traceback, elapsed và JSON report. Hash source trước/sau phải khớp. Unique bug được dedup theo root cause, không theo số param fail; lỗi test, environment và yêu cầu chưa rõ có mục riêng.
