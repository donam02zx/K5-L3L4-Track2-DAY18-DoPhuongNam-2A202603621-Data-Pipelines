# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Đỗ Phương Nam
- MSSV: 2A202603621
- Lớp: H201
- Repo bài nộp: https://github.com/donam02zx/K5-L3L4-Track2-DAY18-DoPhuongNam-2A202603621-Data-Pipelines
- Commit được nộp: commit cuối cùng trên nhánh `main` — code + log tại `2f1f6f7`, báo cáo tại `37f4f20`
- Môi trường: Python 3.14.6, pytest 8.4.2, Windows 11 Home

## 2. Tóm tắt cách làm

Bài lab mô phỏng một luồng dữ liệu từ hệ thống nghiệp vụ sang hệ thống phân tích. Phần M1 so sánh cách đọc Batch với CDC để quan sát sự khác nhau giữa ảnh chụp trạng thái hiện tại và nhật ký thay đổi. M2 sử dụng Transactional Outbox để ghi dữ liệu nghiệp vụ và sự kiện phát sinh trong cùng một transaction. M3 mô phỏng consumer đọc message, ghi vào sink rồi mới commit offset, từ đó kiểm tra tình huống crash khiến message được đọc lại. M4 mô phỏng replication slot giữ WAL khi connector dừng và hai hướng xử lý là heartbeat hoặc drop slot. M5 kiểm tra một số thay đổi schema theo quy tắc BACKWARD.

Trong M3, bài chạy bốn lượt đối chứng: Merge không crash (golden), Merge có crash/replay, Append không crash và Append có crash/replay. Kết quả cho thấy Merge giữ được trạng thái cuối giống golden sau replay, trong khi Append tạo thêm bản ghi khi message bị phát lại.

Giới hạn: Đây là mô phỏng cục bộ dựa trên các thành phần SQLite/Kafka/WAL/Schema Registry giả lập trong pipeline_engine.py, không phải triển khai production thực tế với PostgreSQL, Kafka broker, Debezium hay Schema Registry thật. Các kết quả chỉ chứng minh hành vi trong phạm vi engine và dữ liệu của bài lab.

## 3. Kết quả và bằng chứng

- Code: [lab/src/template.py](../../lab/src/template.py)
- Log: [pytest-core.txt](../../lab/results/pytest-core.txt) (`10 passed`), [pytest-edge.txt](../../lab/results/pytest-edge.txt) (`18 passed`)
- `python lab/tools/check_frozen.py` → `FROZEN OK: 17/17 protected files match.`

### M1 — Delete Visibility

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q`

| Luồng đọc | Kết quả |
|---|---|
| Nightly batch | 9 vận đơn: LX-1001…LX-1008, LX-HOP-001. Không có LX-DEL-001; LX-HOP-001 chỉ ở trạng thái cuối COD_COLLECTED |
| CDC (WAL) | 1 sự kiện `op='d'` cho LX-DEL-001 (`after=None`, `before` có dữ liệu), 1 tombstone (`value=None`); LX-HOP-001: CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED |

Nightly Batch đọc một ảnh chụp của bảng tại thời điểm truy vấn. Khi một vận đơn bị hard-delete trước lúc batch chạy, bản ghi đó không còn tồn tại trong bảng nên batch không thể nhìn thấy bản ghi đã bị xóa. Tương tự, với LX-HOP-001, batch chỉ đọc trạng thái hiện tại là COD_COLLECTED, không lưu lại các trạng thái trung gian đã xảy ra trước đó.

CDC đọc nhật ký thay đổi nên có thể quan sát các thao tác đã commit theo thứ tự, bao gồm insert, update và delete. Vì vậy CDC vẫn ghi nhận được sự kiện delete của LX-DEL-001 và các trạng thái trung gian của LX-HOP-001.

Tombstone là message có key của bản ghi nhưng value=None. Trong mô hình Kafka compacted topic, tombstone đánh dấu key đó cần được loại bỏ khỏi trạng thái đã compact sau thời gian retention phù hợp. Khi xử lý message, cần kiểm tra value is None trước khi truy cập các trường như op, before hoặc after, vì tombstone không có payload; nếu truy cập trực tiếp sẽ gây lỗi.

### M2 — Transactional Outbox

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m2 -q`

| Trường hợp | Kết quả |
|---|---|
| Ghi bình thường | `cod_shipments`: 1 dòng, `outbox_events`: 1 dòng, `aggregateid = LX-OBX-01` |
| Tiêm lỗi giữa hai lần ghi | RuntimeError; cả hai bảng 0 dòng |
| Routing 3 sự kiện LX-KEY-99 | Topic `logix.outbox.event.Shipment`, key `LX-KEY-99`, cùng 1 partition, thứ tự CREATED → IN_TRANSIT → COD_COLLECTED; headers `event_id`, `event_type` |

Dual write là tình huống một thao tác nghiệp vụ cần ghi vào hai nơi độc lập, ví dụ ghi đơn hàng vào database và đồng thời gửi event sang message broker. Nếu hai thao tác không có cơ chế phối hợp, có thể xảy ra trường hợp database đã commit nhưng gửi event thất bại, hoặc event đã được gửi nhưng transaction database rollback. Khi đó dữ liệu nghiệp vụ và sự kiện không còn nhất quán.

Transactional Outbox giải quyết phần ghi kép bằng cách lưu bản ghi nghiệp vụ và event tương ứng vào hai bảng trong cùng một database transaction. Nếu transaction commit, cả hai thay đổi cùng được lưu; nếu có lỗi trước commit, cả hai cùng rollback. Một tiến trình/connector khác có thể đọc outbox và chuyển event sang broker.

aggregateid được dùng làm Kafka message key để các event thuộc cùng một shipment được phân vùng theo cùng key. Trong mô hình broker của bài lab, điều này giúp các event của cùng shipment đi vào cùng partition và giữ thứ tự tương đối trong partition. Key không tự đảm bảo thứ tự toàn cục giữa nhiều partition.

### M3 — Crash-and-Replay Proof

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m3 -q` (crash_after_n = 4)

| Lượt | Số dòng | Tổng COD (đồng) | SHA-256 |
|---|---:|---:|---|
| Merge không crash (golden) | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge có replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Append không crash | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append có replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

- `merge_matches_golden = True`, `append_corrupted = True`, `replay_extra_rows = 4`
- Edge test: crash sau 2 và sau 8 message, merge vẫn cùng SHA với golden.

Consumer trong bài lab thực hiện ghi dữ liệu vào sink trước, sau đó mới commit offset. Nếu consumer crash sau khi ghi sink nhưng trước khi commit offset, broker vẫn xem các message đó là chưa được xác nhận. Khi consumer khởi động lại, các message chưa commit được đọc lại. Đây là đặc tính at-least-once: message có thể được xử lý lại, vì hệ thống ưu tiên không làm mất message.

Với Merge sink, thao tác upsert dựa trên định danh shipment và thông tin LSN giúp áp dụng lại cùng một thay đổi mà không tạo thêm một dòng trùng. Thao tác delete cũng được áp dụng theo shipment và LSN. Do đó sau replay, kết quả Merge có 5 dòng, tổng COD 2.650.000 đồng và SHA-256 trùng với golden.

Với Append sink, mỗi lần nhận message tạo thêm một dòng mới. Sink không có cơ chế hợp nhất bản ghi theo shipment nên khi bốn message được phát lại, bốn dòng bổ sung được tạo ra. Cần phân biệt hai phần chênh lệch:
- Khác biệt vốn có giữa Append và golden Merge: Append không crash có 12 dòng thay vì 5 dòng, tức chênh 7 dòng do ngữ nghĩa append-only và cách lưu các sự kiện.
- Phần tăng thêm do replay: Append tăng từ 12 lên 16 dòng, tức thêm 4 dòng do bốn message được xử lý lại sau crash.
Như vậy, replay không tự động làm sai mọi sink; mức độ ảnh hưởng phụ thuộc vào khả năng idempotent của thao tác ghi ở sink. Merge trong mô hình này xử lý lặp an toàn hơn Append.

### M4 — Replication Slot Hygiene

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m4 -q`

| Bước | Kết quả |
|---|---|
| Tạm dừng connector + 12 lần ghi noise | Lag = 50.918 byte > 32.768 → cảnh báo bật |
| Resume + heartbeat | Lag = 0 |
| Drop slot + reclaim WAL | Retained WAL = 0 |

Replication slot lưu trạng thái tiến độ đọc WAL của consumer/connector. Khi connector dừng nhưng replication slot vẫn tồn tại, PostgreSQL (trong hệ thống thực tế) phải giữ lại phần WAL mà slot chưa xác nhận đã đọc, vì connector có thể cần đọc lại phần log đó khi hoạt động trở lại. Nếu dừng quá lâu và dữ liệu tiếp tục được ghi, WAL được giữ lại có thể tăng và gây áp lực lên dung lượng lưu trữ.

Heartbeat tạo một tín hiệu/record giúp connector tiếp tục tiến độ và cập nhật vị trí đã xử lý, nhờ đó phần WAL không còn cần thiết có thể được giải phóng theo cơ chế của hệ thống. Nếu connector không còn được sử dụng lâu dài, drop replication slot là cách loại bỏ trạng thái giữ WAL của slot; sau đó hệ thống có thể reclaim phần WAL không còn bị slot nào giữ.

Heartbeat phù hợp khi connector vẫn cần tiếp tục hoạt động và cần duy trì tiến độ. Drop slot chỉ phù hợp khi xác định không còn cần consumer/connector đó, vì xóa slot có thể khiến consumer không thể tiếp tục từ vị trí cũ và phải tạo lại luồng đồng bộ phù hợp.

### M5 — Schema Evolution BACKWARD

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m5 -q`

| Schema | Kết quả | Trường gây lỗi / lý do |
|---|---|---|
| v1 | Chấp nhận, version 1 | — (baseline) |
| v2 (thêm `cod_fee_vnd`, default 0) | Chấp nhận, version 2 | — |
| v3 (thêm `customs_clearance_code`, bắt buộc, không default) | Từ chối | `customs_clearance_code`: trường mới bắt buộc, không có default |
| v4 (`cod_amount_vnd` int → string) | Từ chối | `cod_amount_vnd`: đổi kiểu int → string |

BACKWARD compatibility trong bài được mô tả theo hướng consumer/schema mới có thể đọc dữ liệu được tạo bởi producer/schema cũ. Khi thêm một trường mới, dữ liệu cũ chưa có trường đó. Nếu trường mới có default, consumer có thể sử dụng giá trị mặc định khi đọc bản ghi cũ, nên thay đổi này được chấp nhận trong quy tắc mô phỏng.

Ở v3, customs_clearance_code là trường mới bắt buộc nhưng không có default. Bản ghi cũ không chứa trường này nên không thể cung cấp giá trị cần thiết cho schema mới; vì vậy thay đổi bị từ chối. Ở v4, cod_amount_vnd đổi từ int sang string, làm thay đổi kiểu dữ liệu mà consumer có thể kỳ vọng; bài lab đánh dấu đây là thay đổi breaking và từ chối.

Cần lưu ý bộ kiểm tra trong bài là phiên bản giản lược theo các quy tắc được nêu trong đề, không thay thế toàn bộ quy tắc tương thích của một Schema Registry thực tế.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Không thực hiện phần tham khảo Docker/dbt; không có log pytest stretch.

## 4. Quyết định kỹ thuật

Các quyết định có thể rút ra trực tiếp từ cách triển khai trong template.py:
1. Dùng snapshot và CDC cho hai mục đích khác nhau: Batch phù hợp truy vấn trạng thái hiện tại; CDC phù hợp theo dõi thay đổi và xử lý các thao tác delete/update.
2. Ghi nghiệp vụ và outbox trong cùng transaction: giảm nguy cơ database commit nhưng không có event tương ứng.
3. Ghi sink trước, commit offset sau: mô phỏng at-least-once; có thể phát lại message nếu crash, vì vậy sink cần xử lý lặp an toàn.
4. Dùng Merge/upsert cho dữ liệu trạng thái: phù hợp khi cần trạng thái cuối theo shipment và cần chống ghi trùng khi replay.
5. Theo dõi replication lag và vòng đời slot: connector dừng không đồng nghĩa slot tự biến mất; cần cơ chế cảnh báo, phục hồi hoặc xóa slot khi không còn dùng.
6. Kiểm tra schema trước khi đăng ký version mới: chỉ đăng ký schema nếu vượt qua các điều kiện tương thích đã định nghĩa.

## 5. Khó khăn và cách xử lý

- **Thiếu pytest:** lần chạy test đầu tiên bằng Python hệ thống (3.14.6) báo `No module named pytest`. Cách xử lý: tạo môi trường ảo `python -m venv .venv`, cài `lab/config/requirements.txt` (pytest 8.4.2), chạy lại bằng `.venv/Scripts/python.exe`. Kiểm tra lại: `check_frozen.py` báo FROZEN OK 17/17; autograder 10 passed; edge + frozen 18 passed. `.venv/` đã nằm trong `.gitignore` nên không bị commit.

## 6. Tự đánh giá và sử dụng AI

| CP | Điểm tối đa | Bằng chứng | Kết quả |
|---|---:|---|---|
| M1 — Delete Visibility | 15 | 2 test M1 trong `pytest-core.txt` | Đạt |
| M2 — Transactional Outbox | 20 | 3 test M2 trong `pytest-core.txt` | Đạt |
| M3 — Crash-and-Replay | 35 | 2 test M3 trong `pytest-core.txt`; `test_multiple_crashes_still_match_golden_checksum`, `test_append_control_isolates_replayed_rows` trong `pytest-edge.txt` | Đạt cả hai tiêu chí bắt buộc |
| M4 — Slot Hygiene | 15 | 1 test M4 trong `pytest-core.txt` | Đạt |
| M5 — Schema BACKWARD | 15 | 2 test M5 trong `pytest-core.txt` | Đạt |

**Sử dụng AI — Claude Code (Anthropic), trong VS Code:**
- Tóm tắt đề bài và các checkpoint.
- Viết code cho 7 hàm TODO trong `lab/src/template.py`; tạo `.venv`, chạy test và lưu log `pytest-core.txt`, `pytest-edge.txt`.
- Ôn tập khái niệm M1–M5 bằng câu hỏi trắc nghiệm (3 vòng, 8/12 câu đúng; các câu sai được giải thích lại).
- Soạn khung báo cáo chứa số liệu thật từ lần chạy code (bảng kết quả, lệnh, đường dẫn log); nhận xét bản nháp; điền mục 5, bảng đối chiếu rubric ở trên và phần khai báo AI này.
- Các đoạn giải thích ở mục 2, mục 3 (M1–M5) và mục 4 do tôi viết.

**Tự kiểm chứng:** chạy `python lab/tools/check_frozen.py`, `python lab/src/template.py`, autograder và edge tests; đối chiếu số liệu trong báo cáo với output thực tế.

## 7. Tài liệu tham khảo

Tài liệu đề bài: docs/student_guide.md, docs/exercises.md, docs/RUBRIC.md, docs/RULES.md, docs/SUBMISSION.md.
Mã mô phỏng được cấp: lab/src/pipeline_engine.py (đọc để hiểu API; không chỉnh sửa).
Mã triển khai bài làm: lab/src/template.py.
Tài liệu tham khảo trong repo: docs/references/README.md, các cấu hình Docker Compose, Debezium connector và SQL dbt trong docs/references/docker/.
Công cụ AI: Claude Code (Anthropic) — phạm vi sử dụng ghi ở mục 6. Không dùng nguồn tài liệu bên ngoài khác.
