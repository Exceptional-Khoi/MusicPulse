# Chiến dịch 2 — thiết kế Cloud E2E

Thiết kế ban đầu ngày 08/11/2026, cập nhật ngày 07/12/2026. Runner ghi SHA, working tree và hash từng file trước và sau kiểm thử. Kiểm chứng source của pod qua ConfigMap đang mount. Namespace hiện hữu được quan sát ở chế độ read-only. Kiểm thử ghi dữ liệu hoặc tiêm lỗi chạy trong môi trường riêng đã được phê duyệt.

## Topology và đường dữ liệu thực

Profile test dùng ba Kafka KRaft broker (RF3/minISR2), HDFS NameNode và hai DataNode (replication2), Elasticsearch một node, Spark master/worker/driver, FastAPI và observer. Mọi dịch vụ có state đều riêng namespace, own Kafka DNS, ES index instance và HDFS `/qa/<run-id>`. Không dùng chung state với `music`. Dùng emptyDir có giới hạn; không PVC, disk mới, LoadBalancer, nodepool hay IAM. Đây là profile thu nhỏ: không suy rộng thành HA ES hay node-loss durability của production.

`crawler/src_apple.py` đọc HTTP fixture nội bộ có schema Apple rồi đẩy qua producer và Kafka thật. `ingest_raw` ghi HDFS và `insight_raw` ghi ES raw cho `/api/insights/*`. Bình luận được giữ ở HDFS và ghi vào `music-comments` để API chọn bài và lập báo cáo. Cụm kiểm thử để trống khóa AI và kiểm tra báo cáo trả 503. Các test Direction 1 và Batch rollout dựng dữ liệu dashboard từ HDFS và kiểm tra alias công bố.

Dashboard có bốn tính năng. CronJob thu thập dùng mã trong `crawler/`. Trên GKE, đối chiếu phiên bản source mà từng pod mount khi kiểm tra Batch và các workload.

## Oracle và adversarial scenarios

Kết quả kỳ vọng được tính độc lập từ dữ liệu fixture. Thứ hạng dùng kỳ nguồn và độ đầy đủ của BXH. Playlist đếm các ID khác nhau, gồm cả loại chưa rõ và bản sao BXH. Bản đồ dùng thứ hạng và kích thước BXH. Đối chiếu Kafka qua topic, partition, offset và payload gốc. Bình luận lặp qua hai partition tạo một mẫu trong Elasticsearch. Gửi capture cũ ở microbatch sau để kiểm tra BXH realtime giữ capture mới.

Checkpoint commit + offset log chứng minh Spark đã commit qua records cần kiểm tra, không suy luận chỉ từ pod Ready. HDFS đọc Parquet thật qua WebHDFS/pyarrow; ES mget đối chiếu doc ID và raw bytes; API đi HTTP thật từ observer. Image IDs, revision, ConfigMap và mounted file hashes được lưu. Event-time cửa sổ phút tách khỏi Kafka ingest timestamp. Polling bounded, không sleep để đoán readiness. Các case dùng unique keys; thứ tự cố định vì watermark là state dùng chung trong stack test. Điều này được khai báo, không gọi là test-order independence hoàn toàn.

Recovery chỉ restart Pod có đúng namespace, run label và UID; ES outage/latency qua proxy đến ES thật. Không xóa shared pods/PVC hay sửa production source. Pod readiness RTO khác data recovery; không tuyên bố exactly-once chỉ dựa vào số lượng. Các case tải CP-001/CP-002 hiện là thiết kế deferred, chưa có executable test; không coi một lần chạy smoke ở chế độ performance là đã đo tải/SLA.

## Safety, cost, cleanup

Scope JSON bắt buộc explicit context/project/cluster/zone/run; xác minh GKE endpoint và nodepool autoscale disabled trước write. Không dùng ambient gcloud project đang trỏ project khác. Headroom và node metrics guard; dừng khi node memory >90%, CPU >95%, node inventory thay đổi hoặc workload baseline restart/readiness xuống. Quota requests CPU3/memory7Gi, limits CPU8/memory14Gi, pods18; max runtime3600s. Không thay cluster config. Resource journal có UID; cleanup chỉ own resources, kiểm toàn bộ namespace metadata rồi mới xóa namespace, giữ lại nếu còn object không thuộc run. Thu log trước cleanup. Không log Secret data/token.

## Giới hạn thiết kế đã biết

Sáu bài RO-001..006 dùng namespace hiện hữu theo chế độ read-only: health API/ES, Kafka seek exact offset với auto-commit=false, chart REST/ES consistency, bốn insight HTTP, worker stability và latest batch completion/logs. Chúng kiểm source đang triển khai (hash/digest lưu riêng), không gọi là E2E `dev`, không ghi data/checkpoint. Hai port-forward được đóng khi kết thúc. Thay đổi phạm vi này không bỏ qua safety guard hay tự restart workload gốc. Rollout sửa workload hiện hữu phải được chủ môi trường cho phép riêng.

Hai case nguồn công khai PS-001/PS-002 yêu cầu opt-in và chỉ gọi tối đa một feed Apple hoặc Spotify mỗi case. E2E pipeline dùng nguồn kiểm soát. Thiết kế hiện có phạm vi giới hạn ở kiểm thử dịch vụ và pod riêng, lưu trữ tạm và tiêm lỗi có giới hạn. Các tình huống mất node hoặc zone, lỗi checkpoint dùng chung, thay đổi IAM, mất PVC, soak, autoscaling, phục hồi ES nhiều node, gián đoạn toàn mạng và watermark boundary nằm ngoài phạm vi đã xác minh. Rollout và công bố Batch đồng thời với Streaming cần bằng chứng theo từng test. Ghi BLOCKED khi thiếu môi trường chạy.
## NameNode metadata checkpoint regression (CH-001)

This additional real-service regression checks a separate failure mode from Spark checkpoint recovery: primary NameNode edit logs can fill its metadata PVC without periodic fsimage compaction. The test creates sixteen owned HDFS directories, starts the source SecondaryNameNode manifest against the owned NameNode, waits for the primary fsimage transaction to advance, and checks that all sixteen entries survive. Both owned nodes use accelerated test policy (10s period,10transactions,5s checks) so a tiny fixture can pass the primary's normal upload timing/transaction gate; production XML and upload validation remain unchanged. Initial tests demonstrated HTTP409 primary rejection despite a secondary command reporting success. The physical primary-image assertion is retained. It records image IDs, mounted configuration, manifest hash and checkpoint logs. A TCP-ready checkpoint pod alone is insufficient to pass. The test remains cloud opt-in, uses temporary checkpoint storage, and does not certify the production15-minute scheduling interval, long-term disk capacity or HA. An independent read-only Kafka/ES sample now prefers descending physical document order to reduce retention misses; exact offset payload equality is unchanged.
