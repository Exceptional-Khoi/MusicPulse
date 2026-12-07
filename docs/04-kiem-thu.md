# Kiểm thử hiện hành

## Offline mặc định

```bash
python -m pip install -r requirements-dev.txt
python -m pytest tests -q
python -m compileall -q serving crawler spark
find scripts -name '*.sh' -exec bash -n {} \;
```

Unit/property/API tests dùng filesystem tạm và dependency giả lập khi cần, không yêu cầu API key thật. Test HTTP chạy qua FastAPI; browser tests có ghi rõ khi intercept API. Test browser thiếu Playwright/Edge hoặc archive không được commit sẽ SKIP có lý do.

## Phân nhóm

| Nhóm | Phạm vi |
|---|---|
| `tests/test_*.py` | Model, crawler, deployment, checkpoint config và tính năng hiện tại |
| `tests/adversarial/` | Input biên, schema sai, property/metamorphic, security, API faults và concurrency/memory |
| `tests/qa_phase1/` | Regression bổ sung: report storage, credential logging, raw errors, browser DOM, observer contracts |
| `tests/cloud/` | E2E/reliability với dịch vụ thật, opt-in và scope riêng |

Các hàm legacy như playlist exposure/Jaccard vẫn có regression vì còn là code phân tích; không coi chúng là response schema của bảng membership/bản đồ hiện tại.

## Cloud tests

Dùng `scripts/run-cloud-tests.py --help`, đọc `tests/CLOUD_TEST_ENVIRONMENT.md` và cung cấp scope đã xác nhận. Không tự chạy cluster, node pool hoặc test destructive trên workload chung. Scope phải cô lập topics/indices/storage, không chỉ tách namespace.

`pytest tests` thông thường không chạy cloud cases. SKIP/BLOCKED không phải PASS E2E. Test public feed cũng opt-in, có giới hạn request. Không kết luận Kafka/Spark recovery hoặc exactly-once từ mock.

## Bản sửa quan trọng đã có bằng chứng

- Snapshot thiếu không bị coi là rời BXH hoàn chỉnh; source period khác processing/crawl time.
- Playlist membership hiện tính cả unknown/chart mirror/playlist nhỏ và hiện URL từ nguồn.
- Query raw theo feature/time trước raw cap; ES lỗi không fallback archive.
- Hai query nặng không đọc/phân tích chồng working set trong cùng API process. Health/static vẫn phục vụ; test trùng request kiểm tra cache sau khi chờ.
- Snapshot không giữ nhiều bản sao JSON; test kiểm tra allocation và tie order độc lập.
- Untrusted text được kiểm tra ở DOM; asset dashboard cũ, `/legacy` và traversal phải 404.

Lượt kiểm tra GKE ngày 06/12/2026 ghi nhận cả ba API Batch trả HTTP 200 với cùng phiên bản. API danh sách bài có bình luận cũng trả HTTP 200. Phép kiểm tra này bao phủ truy vấn dashboard và danh sách bình luận.

Bàn giao Direction 1 lưu bằng chứng về lần Spark driver phục hồi và đối soát `472/472` offset trong tập đo, thử nghiệm Kafka → HDFS với `600/600` sự kiện ở mỗi cấu hình một và hai worker, cùng kiểm tra đưa alias về phiên bản Batch trước. Xem tài liệu chi tiết tại commit `55fd5e0` khi cần đối chiếu các phép đo lịch sử.

CI chạy toàn suite offline, compile và kiểm tra syntax Bash. Độ ổn định dài hạn, phục hồi lỗi dịch vụ thật và chất lượng nhãn AI cần bằng chứng riêng.
