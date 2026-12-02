# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Nguyễn Hữu An
- MSSV: 2A202604024
- Lớp: L3-Track2
- Repo bài nộp: https://github.com/AnnNguy3n/Fork-K5-L3L4-Track2-DAY18-NguyenHuuAn-2A202604024-Data-Pipelines.git
- Commit mã nguồn đã kiểm thử: `5be9ff5` (hoàn thành CP5).
- Python, hệ điều hành và phiên bản dependency thực tế: Python 3.12.16, pytest 8.4.2, macOS 15.8.3

## 2. Tóm tắt cách làm

Em bắt đầu bằng cách theo dõi một vận đơn qua nhiều lần đổi trạng thái rồi đối chiếu lịch sử CDC với bảng cuối kỳ. Ở phần outbox, em ghi vận đơn và sự kiện trong cùng một transaction, sau đó dùng mã vận đơn làm khóa khi gửi sự kiện lên topic.

Để kiểm tra số tiền COD sau khi consumer dừng giữa chừng, em dùng cùng một tệp sự kiện cho bốn lượt chạy ở M3. Hai lượt merge cho biết trạng thái cuối có khôi phục đúng hay không. Hai lượt append giúp em tính được bao nhiêu tiền bị cộng thêm riêng do đọc lại sự kiện. M4 và M5 lần lượt kiểm tra lượng WAL bị giữ khi connector dừng và khả năng đọc dữ liệu cũ khi schema thay đổi. Em thực hiện các phép thử bằng engine SQLite và broker cục bộ của lab. Các số đo WAL trong báo cáo là số đo của mô phỏng.

## 3. Kết quả và bằng chứng

Bộ kiểm thử M1–M5 đạt 10/10 test. Lượt kiểm tra các trường hợp biên và file khóa đạt 18/18 test. [Log core](../../lab/results/pytest-core.txt) · [Log edge và FROZEN](../../lab/results/pytest-edge.txt)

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

Phạm vi thực hành của báo cáo là M1–M5 trên engine cục bộ. Em chưa có kết quả thực nghiệm trên Docker/dbt để đối chiếu.

## 4. Quyết định kỹ thuật

Em chọn ghi xong cả batch rồi mới commit offset kế tiếp của từng partition. Nếu đánh dấu một thông điệp là đã đọc trước khi ghi sink, consumer có thể dừng đúng giữa hai thao tác và bỏ sót vận đơn khi chạy lại. Với thứ tự em dùng, phần đã ghi có thể được đọc lần nữa. Vì bảng đối soát cần số tiền hiện tại của từng vận đơn, em chọn merge theo mã vận đơn và dùng LSN để nhận biết bản cập nhật cũ. Đổi lại, bảng này chỉ giữ trạng thái cuối. Muốn xem các lần giao thất bại trước đó, em phải tra lịch sử CDC.

## 5. Khó khăn và cách xử lý

Điểm khó ở M3 là xác định vì sao bảng append sau crash có tới 16 dòng trong khi bảng golden chỉ có 5. Nếu lấy 16 trừ 5, em sẽ tính cả các lần cập nhật vốn đã sinh thêm dòng trong append. Em tách phép so sánh thành hai bước. Trước hết, cùng chạy liền mạch, append có 12 dòng còn merge có 5. Sau đó, giữ nguyên append và cho consumer dừng ở thông điệp thứ tư, số dòng tăng từ 12 lên 16. Khi cộng lại tiền của đúng bốn thông điệp đầu, em thu được 3.050.000 đồng, khớp với phần tăng từ 7.850.000 lên 10.900.000 đồng. [Số liệu bốn lượt chạy](../../lab/results/pytest-m3.txt)

## 6. Tự đánh giá và sử dụng AI

Đối chiếu với rubric, em đã quan sát được lịch sử cập nhật và xóa ở M1, kiểm tra cả commit lẫn rollback ở M2, và tách được ảnh hưởng của replay ở M3. Ở M4, em phân biệt được lag của slot với lượng WAL còn giữ sau khi thu hồi. Ở M5, em xác định được trường gây lỗi trong từng schema bị từ chối. Giới hạn của bài là các kết quả này mới được kiểm tra trên dữ liệu và engine của lab. [Tiêu chí chấm](../../docs/RUBRIC.md)

Em dùng Codex để rà soát repo, kiểm tra những mục còn thiếu và hỗ trợ biên tập báo cáo từ phần ghi chép M1–M5. Khi kiểm tra kết quả M3, em đối chiếu số dòng, tổng COD và checksum của cả bốn lượt với log. Các mục trên có liên kết tới kết quả pytest tương ứng.

## 7. Tài liệu tham khảo

- Quy trình và tiêu chí kiểm tra từng milestone. [Hướng dẫn thực hành](../../docs/student_guide.md) · [Checkpoints](../../docs/CHECKPOINTS.md)
- Cách mô phỏng WAL, partition, offset và hai kiểu sink. [Engine của Lab 18](../../lab/src/pipeline_engine.py)
- Dữ liệu dùng để đối chiếu số tiền COD và các thay đổi schema. [Sự kiện COD](../../lab/raw-data/logix_cod_events.jsonl) · [Các phiên bản schema](../../lab/raw-data/schema_versions.json)
