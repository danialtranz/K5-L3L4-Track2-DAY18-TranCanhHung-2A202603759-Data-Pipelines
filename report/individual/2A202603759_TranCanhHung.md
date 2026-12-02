# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Trần Cảnh Hưng
- MSSV: 2A202603759
- Lớp: K5 Track2 L3/L4
- Repo bài nộp: https://github.com/danialtranz/K5-L3L4-Track2-DAY18-TranCanhHung-2A202603759-Data-Pipelines
- Commit được nộp: (điền hash sau khi commit/push)
- Python, hệ điều hành và phiên bản dependency thực tế: Python 3.13.5 · Windows 10 (build 26300) · pytest 8.4.2

## 2. Tóm tắt cách làm

Lab 18 mô phỏng pipeline CDC trên dữ liệu LogiX-VN bằng engine SQLite cục bộ (`pipeline_engine.py`), không cần Docker/cloud/API key. Tôi chỉ sửa `lab/src/template.py` và hoàn thành 5 milestone core:

1. **M1 — Delete Visibility:** so sánh nightly batch (chỉ thấy trạng thái hiện tại) với log-based CDC (đọc WAL đủ lịch sử, gồm `op=d` và tombstone).
2. **M2 — Transactional Outbox:** ghi `cod_shipments` + `outbox_events` trong một transaction ACID; route sự kiện theo Debezium Outbox Event Router (topic theo `aggregatetype`, key = `aggregateid`).
3. **M3 — Crash-and-Replay:** consumer at-least-once ghi sink trước khi commit offset; chứng minh Merge sink idempotent còn Append sink bị nhân đôi khi replay.
4. **M4 — Slot Hygiene:** connector dừng → WAL lag tăng → phục hồi bằng heartbeat hoặc drop slot + reclaim.
5. **M5 — Schema BACKWARD:** chấp nhận thêm cột có `default`, từ chối cột bắt buộc không default và đổi kiểu.

Giới hạn mô phỏng: WAL/replication slot/Kafka/Schema Registry đều là giả lập trên SQLite và broker in-memory; không thay thế vận hành Postgres + Debezium + Kafka thật.

## 3. Kết quả và bằng chứng

Code: [`../../lab/src/template.py`](../../lab/src/template.py)

Lệnh kiểm tra từ root repo:

```powershell
python lab/tools/check_frozen.py
python lab/tools/test_lab.py lab/tests/autograder -q  2>&1 | Tee-Object -FilePath lab/results/pytest-core.txt
python lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q 2>&1 | Tee-Object -FilePath lab/results/pytest-edge.txt
```

Log:
- Autograder: [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt) — **10 passed**
- Edge + FROZEN: [`../../lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt) — **18 passed**
- FROZEN: 17/17 protected files match

### M1 — Delete Visibility

Hàm: `run_delete_visibility_drill`.

Cách làm: tạo replication slot `logix_m1_slot` trước khi nạp seed; cập nhật `LX-HOP-001` qua `IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`; hard-delete `LX-DEL-001`; so sánh `extract_nightly_batch` với `read_cdc_events(..., include_tombstones=True)`.

Kết quả quan sát:
- Batch: `batch_saw_delete=False`, `LX-DEL-001` không còn trong bảng; `batch_saw_intermediate_failed=False` (chỉ còn trạng thái cuối `COD_COLLECTED`).
- CDC: 1 sự kiện `op=d` cho `LX-DEL-001`, 1 tombstone (`value=None`), chuỗi hop statuses: `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`.

Kết luận: batch polling mù trước DELETE và trạng thái trung gian; log-based CDC giữ đủ lịch sử.

### M2 — Transactional Outbox

Hàm: `write_order_and_outbox_atomic`, `route_outbox_event`.

Cách làm: bọc `insert_shipment` và `insert_outbox_event` trong `with db.transaction()`. Khi `fail_after_order=True`, ném `RuntimeError` sau khi ghi order để cả hai bảng rollback. Router tạo topic `logix.outbox.event.{aggregatetype}`, key = `aggregateid`, parse payload JSON nếu là string, gắn headers `event_id` / `event_type`.

Kết quả:
- Commit thành công → cả `cod_shipments` và `outbox_events` có dữ liệu.
- Fail giữa chừng → cả hai bảng rỗng (không dual-write).
- Nhiều sự kiện cùng `aggregateid` đi cùng một Kafka partition (đúng thứ tự theo shipment).

### M3 — Crash-and-Replay Proof

Hàm: `consume_batch_with_sink`, `run_crash_and_replay_proof` trên `lab/raw-data/logix_cod_events.jsonl`.

Consumer xử lý tombstone an toàn (`value is None` chỉ tăng `processed`, không ghi sink); Merge dùng upsert/delete; Append chỉ insert cho `c/u/r` và bỏ qua delete. Crash được tiêm **trước** `commit_offset`, nên replay đọc lại từ offset cũ.

Bốn lượt đối chứng (`crash_after_n=4`):

| Lượt | Sink | Crash? | Số dòng | Tổng COD (VND) | Ghi chú |
|---|---|---|---:|---:|---|
| 1. Golden | merge | Không | 5 | 2.650.000 | SHA-256 `f5f296713454475e...0398fa56` |
| 2. Merge replay | merge | Có (sau 4 msg) rồi replay | 5 | 2.650.000 | cùng SHA-256 golden; `merge_matches_golden=True` |
| 3. Append baseline | append | Không | 12 | 7.850.000 | SHA-256 khác golden (append giữ mọi version) |
| 4. Append replay | append | Có rồi replay | 16 | 10.900.000 | `replay_extra_rows=4`; `append_corrupted=True` |

Phân biệt sai số:
- Chênh lệch append baseline so với merge (12 vs 5 dòng; 7.850.000 vs 2.650.000) đến từ **kiểu sink append** (giữ mọi version + không xóa được `LX-2003`).
- Chênh lệch thêm khi crash/replay (`replay_extra_rows = 16 − 12 = 4`) đến từ **at-least-once replay** 4 thông điệp đã ghi sink nhưng chưa commit offset.

### M4 — Replication Slot Hygiene

Hàm: `run_slot_hygiene_drill`.

Cách làm: tạo slot `logix_cod_slot` → `pause_connector` → `write_noise_events(12, 4096)` → đo lag → `resume_connector` + `emit_heartbeat` → `drop_replication_slot` + `reclaim_wal`.

Kết quả chạy thật:
- `lag_while_paused_bytes=50918` (> 32768) → `alert_triggered=True`
- `lag_after_heartbeat_bytes=0`
- `retained_wal_after_drop_bytes=0`

### M5 — Schema Evolution BACKWARD

Hàm: `check_schema_evolution_backward`.

Quy tắc: không có schema trước → đăng ký; field mới `required=True` không có `default` → breaking; đổi `type` field cũ → breaking; còn lại → đăng ký.

Kết quả với `schema_versions.json`:
- v1 baseline: chấp nhận, version 1
- v2 additive có default: chấp nhận, version 2
- v3 required không default (`customs_clearance_code`): từ chối
- v4 đổi type (`cod_amount_vnd`): từ chối

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Đã bỏ qua Stretch S1 trong lần nộp này.

## 4. Quyết định kỹ thuật

Quyết định quan trọng nhất ở M3: **ghi sink trước, commit offset sau**, và **không commit trong khối xử lý crash**.

- Đầu vào: batch uncommitted từ `poll_ordered_by_lsn`, tùy chọn `crash_after_n`.
- Đầu ra: sink phản ánh đủ sự kiện đã xử lý; nếu crash giữa chừng thì offset không tiến → replay at-least-once.
- Đánh đổi: Merge/upsert phải idempotent theo `shipment_id` + LSN (và delete watermark) để replay an toàn; Append đổi lấy đơn giản nhưng bị nhân đôi dòng khi replay. Engine chỉ mô phỏng semantics này trên SQLite/broker cục bộ, khác production Kafka consumer + exactly-once/transactional sink.

## 5. Khó khăn và cách xử lý

1. **Tombstone `value=None`:** nếu truy cập `msg.value["op"]` trực tiếp sẽ lỗi. Đã tách nhánh kiểm `msg.value is None` trước khi đọc envelope.
2. **Nested transaction outbox:** `insert_shipment`/`insert_outbox_event` tự có transaction; phải bọc thêm `with db.transaction()` ở ngoài để fail giữa hai lệnh rollback cả hai — engine hỗ trợ nested yield khi đã `_in_tx`.
3. **Phân biệt lỗi append vs replay:** ban đầu dễ quy toàn bộ chênh lệch so với merge cho replay. Đã thêm lượt append baseline (không crash) để tách `replay_extra_rows`.

Kiểm chứng lại bằng `python lab/tools/test_lab.py lab/tests/autograder -q` và edge tests.

## 6. Tự đánh giá và sử dụng AI

Đối chiếu [`docs/RUBRIC.md`](../../docs/RUBRIC.md):

| Tiêu chí | Tự đánh giá | Bằng chứng |
|---|---|---|
| CP1/M1 (15đ) | Đạt | batch miss delete/intermediate; CDC đủ delete+tombstone+hops; test m1 |
| CP2/M2 (20đ) | Đạt | atomic commit/rollback + keyed routing; test m2 |
| CP3/M3 (35đ) | Đạt đủ 2 tiêu chí bắt buộc | merge khớp golden; append corrupted + replay_extra_rows=4; test m3 |
| CP4/M4 (15đ) | Đạt | lag alert + heartbeat 0 + reclaim 0; test m4 |
| CP5/M5 (15đ) | Đạt | v1/v2 ok, v3/v4 reject; test m5 |

Công cụ AI: Cursor (Composer) — hỗ trợ đọc đề/checkpoint, implement TODO trong `template.py`, chạy pytest và soạn khung báo cáo theo kết quả chạy thật. Tôi đã tự chạy lại smoke/autograder/edge, đối chiếu số liệu M1–M5 với output chương trình, và chịu trách nhiệm giải thích khi vấn đáp.

## 7. Tài liệu tham khảo

- `docs/student_guide.md`, `docs/exercises.md`, `docs/CHECKPOINTS.md`, `docs/RUBRIC.md`, `docs/SUBMISSION.md`, `docs/RULES.md` trong repo Lab 18
- `lab/src/pipeline_engine.py` (API mô phỏng SourceDatabase, LocalKafkaBroker, CodSinkTable, LocalSchemaRegistry)
- Không dùng nguồn ngoài khác
