# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên:Phan Trung Hiếu
- MSSV:2A202603763
- Lớp:H202
- Repo bài nộp: https://github.com/TrungHieuPh/K5-L3L4-Track2-Day18-PhanTrungHieu-2A202603763-Data-Pipelines
- Python, hệ điều hành và phiên bản dependency thực tế:

- Commit được nộp: `a46bcf1f8fee5d37d5fb831ad61b9552ee10a981` *(commit chứa mã nguồn và các file log đã kiểm thử; file báo cáo được commit riêng sau commit này)*
- Python, hệ điều hành và phiên bản dependency thực tế: Python `3.14.3`, `Windows-11-10.0.26200-SP0`, `pytest 8.4.2`

## 2. Tóm tắt cách làm

Luồng xử lý của Lab 18 mô phỏng pipeline CDC end-to-end từ cơ sở dữ liệu nguồn đến bảng đích:
1. **Delete Visibility (`run_delete_visibility_drill`)**: Đối chiếu hai cách đọc dữ liệu: batch snapshot chỉ thấy trạng thái hiện tại (nên bỏ sót bản ghi đã xóa và các trạng thái trung gian), trong khi CDC giữ lại toàn bộ lịch sử sự kiện gồm delete, tombstone và mọi trạng thái trung gian.
2. **CDC & Transactional Outbox (`write_order_and_outbox_atomic`, `route_outbox_event`)**: Ghi nghiệp vụ vào `cod_shipments` và bản ghi sự kiện vào `outbox_events` trong cùng một transaction nguyên tử (`with db.transaction():`) để tránh tình trạng ghi bảng chính nhưng mất event. Sau đó, Outbox Event Router chuyển bản ghi outbox thành Kafka message với topic `{topic_prefix}.outbox.event.{aggregatetype}`, key là `aggregateid` (đảm bảo thứ tự theo từng shipment trên cùng partition), payload JSON đã parse và headers `event_id`, `event_type`.
3. **Consumer & Sink (`consume_batch_with_sink`)**: Đọc các message chưa commit theo thứ tự LSN (`poll_ordered_by_lsn`), bỏ qua tombstone (`msg.value is None`) nhưng vẫn tính vào tiến độ và commit offset, áp dụng thay đổi vào `CodSinkTable` theo mode (`merge` dùng `upsert_shipment`/`delete_shipment`; `append` dùng `append_shipment` và bỏ qua delete), và chỉ gọi `broker.commit_offset(...)` sau khi xử lý xong batch để đảm bảo ngữ nghĩa *at-least-once*.
4. **Bốn lượt đối chứng Crash-and-Replay (`run_crash_and_replay_proof`)**: Trên 4 `LocalKafkaBroker` và 4 `CodSinkTable` độc lập (topic `logix.public.cod_shipments`, 6 partition), chạy lần lượt:
   - *Golden Run (`merge`, không crash)*: làm mốc chuẩn về số dòng, tổng COD và SHA-256.
   - *Merge Replay (`merge`, crash sau `crash_after_n` message rồi replay)*: kiểm tra tính idempotent của `upsert`/`delete` khi đọc lại message chưa commit.
   - *Append Baseline (`append`, không crash)*: đo kết quả append bình thường.
   - *Append Replay (`append`, crash sau `crash_after_n` message rồi replay)*: đo lượng dòng trùng phát sinh (`replay_extra_rows`) và sai lệch dữ liệu (`append_corrupted`).
5. **Replication Slot Hygiene (`run_slot_hygiene_drill`) & Schema Evolution (`check_schema_evolution_backward`)**: Mô phỏng connector tạm dừng gây tích tụ WAL ngoài publication, phục hồi bằng `emit_heartbeat` hoặc `drop_replication_slot` + `reclaim_wal`, và kiểm tra tương thích `BACKWARD` (chỉ cho phép thêm field mới có `default`, từ chối field `required=True` thiếu `default` hoặc đổi `type` của field cũ).

**Trạng thái các checkpoint**: Khi thực hiện từng phần, M1 chưa được chạy kiểm tra riêng lẻ ở thời điểm đó; ở lần chạy tổng thể sau khi hoàn thiện code, bộ test core đạt **10 passed** (`../../lab/results/pytest-core.txt`), bộ test edge/frozen đạt **18 passed** (`../../lab/results/pytest-edge.txt`), và `python lab/tools/check_frozen.py` đạt **FROZEN 17/17** (chưa lưu thành file log riêng).

**Giới hạn mô phỏng cục bộ**:
- `SourceDatabase` (SQLite) không có WAL vật lý, logical decoding plugin hay tiến trình nền như PostgreSQL thật; WAL lag và `reclaim_wal` được mô phỏng bằng bộ đếm byte.
- `LocalKafkaBroker` chạy đồng bộ trong bộ nhớ (single-process), không có network partition, broker replication hay rebalance consumer group.
- `LocalSchemaRegistry` kiểm tra cấu trúc dict/JSON cục bộ, chưa bao phủ đầy đủ các quy tắc của Avro/Protobuf trong môi trường production.

## 3. Kết quả và bằng chứng

- Mã nguồn triển khai: `../../lab/src/template.py`
- Commit code & log: `a46bcf1f8fee5d37d5fb831ad61b9552ee10a981`
- Lệnh kiểm tra core: `python lab/tools/test_lab.py lab/tests/autograder -q` → `../../lab/results/pytest-core.txt` (**10 passed in 0.03s**)
- Lệnh kiểm tra edge/frozen: `python lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q` → `../../lab/results/pytest-edge.txt` (**18 passed**)
- Lệnh kiểm tra hash file khóa: `python lab/tools/check_frozen.py` → **FROZEN 17/17** *(chạy trực tiếp, không ghi vào `pytest-edge.txt`)*

### M1 — Delete Visibility
- **Bằng chứng**: Pass trong `../../lab/results/pytest-core.txt` (`10 passed in 0.03s`, lệnh `python lab/tools/test_lab.py lab/tests/autograder -q`), commit `a46bcf1f8fee5d37d5fb831ad61b9552ee10a981`. Chưa có log chạy riêng cho M1.
- **Hành vi quan sát & giải thích**: Batch snapshot chỉ phản ánh trạng thái cuối nên không thấy vận đơn bị xóa `LX-DEL-001` và bỏ sót các trạng thái trung gian (bao gồm `DELIVERY_FAILED` của `LX-HOP-001`). Ngược lại, luồng CDC ghi nhận đầy đủ lịch sử thay đổi: các sự kiện tạo/cập nhật (trong đó có `DELIVERY_FAILED` của `LX-HOP-001`), sự kiện delete và tombstone của `LX-DEL-001`.

### M2 — Transactional Outbox
- **Bằng chứng**: Pass trong `../../lab/results/pytest-core.txt` (`10 passed in 0.03s`, lệnh `python lab/tools/test_lab.py lab/tests/autograder -q`), commit `a46bcf1f8fee5d37d5fb831ad61b9552ee10a981`.
- **Hành vi quan sát & giải thích**: Khi `write_order_and_outbox_atomic` chạy bình thường, cả bảng `cod_shipments` và `outbox_events` đều được commit cùng lúc. Khi `fail_after_order=True`, `RuntimeError` được ném trước khi ghi outbox khiến transaction rollback cả hai lần ghi của lời gọi đó (trên database mới khởi tạo trong test, cả hai bảng đều giữ trạng thái rỗng). `route_outbox_event` định tuyến đúng topic `{topic_prefix}.outbox.event.Shipment`, dùng `aggregateid` làm Kafka key và gắn đủ headers `event_id`, `event_type`.

### M3 — Crash-and-Replay Proof
- **Bằng chứng**: Pass trong `../../lab/results/pytest-core.txt` (`10 passed in 0.03s`, lệnh `python lab/tools/test_lab.py lab/tests/autograder -q`) và kiểm tra bổ sung sink/consumer, replay trong `../../lab/results/pytest-edge.txt` (`18 passed`, lệnh `python lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q`), commit `a46bcf1f8fee5d37d5fb831ad61b9552ee10a981`.
- **Kết quả đo thực tế từ `run_crash_and_replay_proof()`** *(chạy trực tiếp hàm để lấy count, tổng COD và SHA-256 do log pytest không in các mã hash này)*:
  - *Golden Run (`merge`, không crash)*: **5** dòng, **2.650.000** VND, SHA-256 `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56`.
  - *Merge Replay (`merge`, crash sau 4 message rồi replay)*: **5** dòng, **2.650.000** VND, SHA-256 `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` (`merge_matches_golden = True`).
  - *Append Baseline (`append`, không crash)*: **12** dòng, **7.850.000** VND, SHA-256 `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9`.
  - *Append Replay (`append`, crash sau 4 message rồi replay)*: **16** dòng, **10.900.000** VND, SHA-256 `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b`, tăng thêm `replay_extra_rows = 4` dòng (`append_corrupted = True`).
- **Giải thích**: Nhờ cơ chế upsert theo `shipment_id` ở mode `merge`, việc replay 4 message chưa commit sau crash không tạo dòng trùng và khớp hoàn toàn với Golden Run. Ngược lại, mode `append` ghi thêm 4 bản sao cho các message bị đọc lại (từ 12 lên 16 dòng), làm tổng COD tăng từ 7.850.000 lên 10.900.000 VND và sai lệch SHA-256.

### M4 — Replication Slot Hygiene
- **Bằng chứng**: Pass trong `../../lab/results/pytest-core.txt` (`10 passed in 0.03s`, lệnh `python lab/tools/test_lab.py lab/tests/autograder -q`), commit `a46bcf1f8fee5d37d5fb831ad61b9552ee10a981`.
- **Kết quả đo thực tế từ `run_slot_hygiene_drill()`**: `lag_while_paused_bytes = 50918` (vượt ngưỡng `32768`, `alert_triggered = True`), `lag_after_heartbeat_bytes = 0`, `retained_wal_after_drop_bytes = 0`.
- **Giải thích**: Khi connector bị pause và có ghi WAL ngoài publication (`write_noise_events`), lag tăng lên 50.918 byte (> 32.768 byte) và kích hoạt cảnh báo. Khi resume và gọi `emit_heartbeat`, slot xác nhận được LSN mới nên lag giảm về `0`. Khi dừng dài hạn, `drop_replication_slot` kết hợp `reclaim_wal` đưa `retained_wal_after_drop_bytes` về `0`.

### M5 — Schema Evolution BACKWARD
- **Bằng chứng**: Pass trong `../../lab/results/pytest-core.txt` (`10 passed in 0.03s`, lệnh `python lab/tools/test_lab.py lab/tests/autograder -q`), commit `a46bcf1f8fee5d37d5fb831ad61b9552ee10a981`.
- **Hành vi quan sát & giải thích** *(kiểm thử với `raw-data/schema_versions.json`)*:
  - `v1_baseline` và `v2_additive_with_default` (thêm `cod_fee_vnd` có `default: 0`): được chấp nhận và đăng ký lần lượt `registered_version = 1` và `2`, `compatible = True`, `breaking_fields = []`.
  - `v3_breaking_required_no_default` (thêm `customs_clearance_code` với `required=True` nhưng thiếu `default`): bị từ chối với `compatible = False`, `registered_version = None`, `breaking_fields = ["customs_clearance_code"]`, `reasons = ["New required field 'customs_clearance_code' is missing a 'default' value"]`.
  - `v4_breaking_type_change` (đổi kiểu `cod_amount_vnd` từ `int` sang `string`): bị từ chối với `compatible = False`, `registered_version = None`, `breaking_fields = ["cod_amount_vnd"]`, `reasons = ["Field 'cod_amount_vnd' changed type from 'int' to 'string'"]`.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)
- Bỏ qua phần tham khảo Docker/dbt (S1) và không nộp log pytest stretch.

## 4. Quyết định kỹ thuật

- **Quyết định**: Trong `consume_batch_with_sink`, ghi dữ liệu xuống `sink` trước và chỉ gọi `broker.commit_offset(topic, group_id, partition, max_offset + 1)` sau khi toàn bộ vòng lặp xử lý xong không lỗi; khi `crash_after_n` kích hoạt `SimulatedCrashError`, tuyệt đối không commit offset (kể cả trong `finally`).
- **Đầu vào / Đầu ra**: Đầu vào là các message chưa commit theo thứ tự LSN từ `poll_ordered_by_lsn`; đầu ra là trạng thái bảng `CodSinkTable` và offset mới trên `LocalKafkaBroker`.
- **Đánh đổi**: Chấp nhận ngữ nghĩa *at-least-once* (có thể đọc lại và xử lý trùng các message trước điểm crash) để tránh mất dữ liệu (*at-most-once* nếu commit trước khi ghi sink). Với sink `merge`, việc xử lý trùng được triệt tiêu nhờ `upsert` theo `shipment_id`; ngược lại, sink `append` sẽ sinh dòng trùng và làm sai lệch tổng COD.
- **Giải thích tham khảo / nhận định tổng quát về production**: Trong các hệ thống phân tán thực tế (như mô hình Kafka Connect kết hợp warehouse), việc lưu offset thường diễn ra bất đồng bộ theo chu kỳ và bước merge ở đích thường chạy theo batch định kỳ; trong engine mô phỏng của Lab 18, commit offset thực hiện đồng bộ trong bộ nhớ ngay cuối mỗi batch và `upsert` áp dụng trực tiếp trên từng message.

## 5. Khó khăn và cách xử lý

1. **Sai thứ tự khối `if` và kiểu tham số trong `write_order_and_outbox_atomic`**:
   - *Lỗi*: Đặt `db.insert_outbox_event(...)` sai vị trí và truyền keyword arguments thay vì một dictionary, đồng thời dùng `aggregatetype="cod_shipments"` thay vì `"Shipment"`.
   - *Cách xử lý*: Đưa `db.insert_outbox_event({...})` ra sau khối `if fail_after_order:`, truyền đúng dictionary gồm `id`, `aggregatetype="Shipment"`, `aggregateid`, `type`, `payload`, rồi kiểm tra lại cả hai nhánh commit và rollback.
2. **Lỗi `AttributeError` khi commit offset và sai chữ ký hàm sink trong `consume_batch_with_sink`**:
   - *Lỗi*: Test nhánh tombstone báo `AttributeError: 'LocalKafkaBroker' object has no attribute 'commit'`; ngoài ra `sink.upsert_shipment` / `sink.append_shipment` yêu cầu từng trường riêng lẻ (`shipment_id`, `depot_id`, `cod_amount_vnd`, `status`, `lsn`) chứ không nhận cả dictionary `after`.
   - *Cách xử lý*: Đổi sang `broker.commit_offset(...)` và truyền tường minh từng trường từ `after` kèm `lsn`, sau đó chạy lại test tombstone và M3.

## 6. Tự đánh giá và sử dụng AI

- **Tự đánh giá theo `docs/RUBRIC.md`**:
  - *CP1 / M1 — Delete Visibility (15 điểm)*: Đạt — `run_delete_visibility_drill` pass trong `../../lab/results/pytest-core.txt` (`10 passed in 0.03s`), phân biệt được batch snapshot với CDC (delete, tombstone `LX-DEL-001`, `DELIVERY_FAILED` của `LX-HOP-001`).
  - *CP2 / M2 — Transactional Outbox (20 điểm)*: Đạt — `write_order_and_outbox_atomic` và `route_outbox_event` pass trong `../../lab/results/pytest-core.txt`, đảm bảo atomic commit/rollback và routing đúng topic, key, headers.
  - *CP3 / M3 — Crash-and-Replay Proof (35 điểm)*: Đạt — `consume_batch_with_sink` và `run_crash_and_replay_proof` pass ở cả `../../lab/results/pytest-core.txt` (`10 passed in 0.03s`) và `../../lab/results/pytest-edge.txt` (`18 passed`); số liệu đo thực tế khớp yêu cầu rubric (merge sau replay đạt 5 dòng, 2.650.000 VND, cùng SHA-256 với golden; append tăng từ 12 lên 16 dòng khi replay 4 thông điệp).
  - *CP4 / M4 — Replication Slot Hygiene (15 điểm)*: Đạt — `run_slot_hygiene_drill` pass trong `../../lab/results/pytest-core.txt`, lag đạt 50.918 byte (> 32.768), heartbeat đưa lag về 0 và drop slot + reclaim đưa retained WAL về 0.
  - *CP5 / M5 — Schema Evolution BACKWARD (15 điểm)*: Đạt — `check_schema_evolution_backward` pass trong `../../lab/results/pytest-core.txt`, chấp nhận `v1`, `v2` và từ chối `v3`, `v4` kèm tên trường và lý do cụ thể.
  - *Điều kiện FROZEN*: Đã chạy `python lab/tools/check_frozen.py` đạt **FROZEN 17/17**, không chỉnh sửa file khóa, engine hay bộ test.
  - *Phần còn thiếu / lưu ý*: Chưa tách log chạy riêng cho từng milestone (bằng chứng test chính nằm chung trong `../../lab/results/pytest-core.txt`), chưa lưu log riêng cho `python lab/tools/check_frozen.py`, đã bỏ qua phần tham khảo Docker/dbt (S1, không tính điểm), và file báo cáo này được commit riêng sau commit code/log `a46bcf1f8fee5d37d5fb831ad61b9552ee10a981`.
- **Sử dụng AI**: Trợ lý AI đã trực tiếp viết phần M1 và hỗ trợ hướng dẫn, rà lỗi cho các hàm ở M2–M5 (`write_order_and_outbox_atomic`, `route_outbox_event`, `consume_batch_with_sink`, `run_crash_and_replay_proof`, `run_slot_hygiene_drill`, `check_schema_evolution_backward`). Người học tự chỉnh sửa mã nguồn theo API của lab, tự chạy kiểm thử (`python lab/tools/test_lab.py lab/tests/autograder -q`, `python lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q`, `python lab/tools/check_frozen.py`) và tự đối chiếu kết quả trong `../../lab/results/pytest-core.txt` và `../../lab/results/pytest-edge.txt`.

## 7. Tài liệu tham khảo

- Không dùng nguồn ngoài; chỉ sử dụng tài liệu và tệp trong repository của Lab 18 (`docs/RUBRIC.md`, `../../lab/src/template.py`, `../../lab/results/pytest-core.txt`, `../../lab/results/pytest-edge.txt`).