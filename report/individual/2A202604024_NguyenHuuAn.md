# Báo cáo cá nhân — Lab 18

Đổi tên thành MSSV_HoTen.md. Thay hướng dẫn bằng phần trình bày của bạn; không dùng AI viết thay báo cáo hoặc tạo kết quả.

## 1. Thông tin

- Họ và tên: Nguyễn Hữu An
- MSSV: 2A202604024
- Lớp: L3-Track2
- Repo bài nộp: https://github.com/AnnNguy3n/Fork-K5-L3L4-Track2-DAY18-NguyenHuuAn-2A202604024-Data-Pipelines.git
- Commit được nộp:
- Python, hệ điều hành và phiên bản dependency thực tế: python 3.12.16, pytest 8.4.2, macos 15.8.3

## 2. Tóm tắt cách làm

Mô tả luồng CDC → outbox → sink, bốn lượt đối chứng crash/replay và các checkpoint đã hoàn thành của Lab 18. Nêu giới hạn mô phỏng SQLite/Kafka/WAL cục bộ.

## 3. Kết quả và bằng chứng

Dẫn đến code `../../lab/src/template.py` và log đã tạo trong `../../lab/results`. Không thay hướng dẫn bằng số mẫu của đề nếu chưa chạy ra kết quả đó.

### M1 — Delete Visibility

Với bộ seed 10 vận đơn, kết quả batch cuối kỳ còn 9 dòng. Trong đó, `LX-HOP-001` có trạng thái `COD_COLLECTED`. Khi đối chiếu với lịch sử CDC của cùng vận đơn, em thấy đủ bốn trạng thái theo thứ tự `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`. Lần giao thất bại xảy ra giữa hai lần cập nhật, nên đến lúc batch đọc bảng, dòng này đã mang trạng thái thu COD thành công.

Vận đơn `LX-DEL-001` cũng biến mất khỏi batch. Trong CDC, sự kiện tại LSN 14 có `op="d"`, trường `before` còn giữ mã vận đơn và số tiền COD 1.500.000 đồng, còn `after` bằng `None`. Ngay sau đó là một tombstone cùng khóa với `value=None`. Nhờ trường `before`, em xác định được dòng nào đã bị xóa và dữ liệu của nó trước khi xóa.

Lệnh kiểm tra `python lab/tools/test_lab.py lab/tests/autograder -k m1 -v` cho kết quả `2 passed, 8 deselected`. Lượt kiểm tra dùng bản làm việc trước khi commit CP1. [Mã nguồn](../../lab/src/template.py) · [Log kiểm thử M1](../../lab/results/pytest-m1.txt)

### M2 — Transactional Outbox

Với vận đơn `LX-OBX-01`, sau khi commit, bảng `cod_shipments` có một dòng và bảng `outbox_events` có một sự kiện mang `aggregateid="LX-OBX-01"`. Ở ca thứ hai, `fail_after_order=True` gây lỗi ngay sau khi ghi vận đơn `LX-OBX-FAIL`. Cả hai bảng đều rỗng sau lỗi. Hai lần ghi nằm trong cùng một transaction nên SQLite hủy cả dòng vận đơn vừa thêm. Nhờ vậy hệ thống tránh được trường hợp đã lưu vận đơn nhưng thiếu sự kiện tương ứng.

Vận đơn `LX-KEY-99` có ba sự kiện theo thứ tự `CREATED → IN_TRANSIT → COD_COLLECTED`. Dù topic `logix.outbox.event.Shipment` có sáu partition, cả ba sự kiện đều vào cùng một partition vì dùng chung mã vận đơn làm key. Mỗi sự kiện vẫn có mã riêng. Trong hàm định tuyến, trường `id` của bản ghi outbox được đưa vào header `event_id`, còn trường `type` được đưa vào header `event_type`.

Lệnh `.venv/bin/python lab/tools/test_lab.py lab/tests/autograder -k m2 -v` cho kết quả `3 passed, 7 deselected`. Lượt kiểm tra dùng bản làm việc dựa trên commit CP1 `339ab64`, trước khi commit các thay đổi M2. [Mã nguồn](../../lab/src/template.py) · [Log kiểm thử M2](../../lab/results/pytest-m2.txt)

### M3 — Crash-and-Replay Proof

Ở hai lượt có crash, consumer dừng ngay sau khi sink ghi xong thông điệp thứ tư. Lúc đó consumer chưa commit offset của batch. Khi chạy lại, consumer đọc lại cả bốn thông điệp đầu, trong khi dữ liệu của lần ghi trước vẫn còn trong sink.

| Lượt chạy | Số dòng | Tổng COD (đồng) | SHA-256 (8 ký tự đầu) |
|---|---:|---:|---|
| Merge, chạy liền mạch (golden) | 5 | 2.650.000 | `f5f29671` |
| Merge, crash rồi replay | 5 | 2.650.000 | `f5f29671` |
| Append, chạy liền mạch | 12 | 7.850.000 | `36500a95` |
| Append, crash rồi replay | 16 | 10.900.000 | `dee53df5` |

Hai lượt merge trùng nhau cả số dòng, tổng COD và toàn bộ SHA-256. Với `LX-2001`, cả sự kiện tạo vận đơn ở LSN 101 và lần cập nhật ở LSN 104 đều ghi vào cùng một dòng. Khi consumer đọc lại LSN 101, sink đã có phiên bản mới hơn nên giữ nguyên dòng đó. Vì vậy, việc đọc lại sự kiện cũ vẫn cho cùng trạng thái cuối như lượt golden.

Với append, em dùng lượt chạy liền mạch làm mốc để tính riêng phần tăng do replay. Ngay ở lượt này đã có 12 dòng vì mỗi lần tạo hoặc cập nhật đều thêm một dòng, còn sự kiện xóa không gỡ các dòng đã ghi. Khi replay, bốn thông điệp đầu được ghi thêm một lần với số tiền lần lượt là 500.000, 850.000, 1.200.000 và 500.000 đồng. Bốn khoản này cộng lại bằng 3.050.000 đồng, đúng bằng chênh lệch giữa hai lượt append.

Lệnh `.venv/bin/python lab/tools/test_lab.py lab/tests/autograder -k m3 -v` cho kết quả `2 passed, 8 deselected`. Số liệu trong bảng lấy từ `run_crash_and_replay_proof(crash_after_n=4)` trên bản làm việc dựa trên commit CP2 `92774a4`. [Mã nguồn](../../lab/src/template.py) · [Log kiểm thử M3 và SHA-256 đầy đủ của bốn lượt](../../lab/results/pytest-m3.txt)

### M4 — Replication Slot Hygiene

Khi connector tạm dừng, slot `logix_cod_slot` vẫn giữ vị trí đã xác nhận ở LSN 0. Trong lúc đó, 12 lần ghi vào bảng `audit_noise` vẫn sinh WAL dù bảng này nằm ngoài publication. Sau 12 lần ghi, em thấy lag của slot đạt 50.918 byte, vượt ngưỡng 32.768 byte nên cảnh báo bật.

Sau khi connector chạy lại và gửi heartbeat, lag của slot về 0 byte vì slot đã xác nhận đến bản ghi WAL mới nhất. Ở bước cuối, sau khi xóa slot và gọi `reclaim_wal()`, tổng dung lượng WAL còn giữ cũng về 0 byte. Hai phép đo có ý nghĩa khác nhau. Phép đo sau heartbeat cho biết connector đã bắt kịp nguồn, còn phép đo sau thu hồi cho biết bảng WAL của mô phỏng đã trống.

Lệnh `.venv/bin/python lab/tools/test_lab.py lab/tests/autograder -k m4 -v` cho kết quả `1 passed, 9 deselected`. Các số đo trên lấy từ `run_slot_hygiene_drill()` với tham số mặc định trên bản làm việc dựa trên commit CP3 `703ed02`. [Mã nguồn](../../lab/src/template.py) · [Log kiểm thử và số đo M4](../../lab/results/pytest-m4.txt)

### M5 — Schema Evolution BACKWARD

Em thử lần lượt bốn schema trên cùng subject `logix.public.cod_shipments-value`. Registry ghi nhận v1 là phiên bản đầu tiên. Sang v2, trường mới `cod_fee_vnd` có giá trị mặc định là 0 đồng. Một vận đơn ghi theo v1 chưa có trường phí này, nhưng consumer dùng v2 vẫn có thể đọc vận đơn và lấy 0 làm phí mặc định. Vì vậy registry chấp nhận v2.

Ở v3, trường mới `customs_clearance_code` là bắt buộc. Bản ghi cũ thiếu mã này và schema cũng không cung cấp giá trị mặc định nên registry từ chối v3. Khi em thử v4, hàm vẫn so với v2, phiên bản gần nhất đã được chấp nhận. Lần này lỗi nằm ở `cod_amount_vnd`: dữ liệu cũ lưu số tiền dưới dạng `int`, còn v4 yêu cầu `string`. Số phiên bản trong registry sau bốn lượt lần lượt là 1, 2, 2 và 2.

Lệnh `.venv/bin/python lab/tools/test_lab.py lab/tests/autograder -k m5 -v` cho kết quả `2 passed, 8 deselected` trên bản làm việc dựa trên commit CP4 `2c623b2`. [Mã nguồn](../../lab/src/template.py) · [Log kiểm thử M5 và kết quả của bốn schema](../../lab/results/pytest-m5.txt)

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Nếu đọc phần tham khảo, giải thích publication, replication slot, Outbox Event Router và dbt đối chiếu với engine của Lab 18. Không cần nộp log pytest stretch; nếu bỏ qua, ghi rõ.

## 4. Quyết định kỹ thuật

Chọn một quyết định ảnh hưởng kết quả, giải thích đầu vào/đầu ra và đánh đổi. Phân biệt khái niệm production với phần engine mô phỏng.

## 5. Khó khăn và cách xử lý

Ghi lỗi thực tế, cách tái hiện, sửa đổi và kiểm tra lại.

## 6. Tự đánh giá và sử dụng AI

Đối chiếu từng CP với docs/RUBRIC.md, nêu phần chưa đạt. Ghi công cụ AI, mục đích sử dụng và việc bạn đã tự kiểm chứng.

## 7. Tài liệu tham khảo

Liệt kê nguồn và phần tham khảo, hoặc ghi không dùng nguồn ngoài.
