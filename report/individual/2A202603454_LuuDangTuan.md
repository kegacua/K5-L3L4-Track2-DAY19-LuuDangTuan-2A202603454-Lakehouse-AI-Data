# Báo cáo cá nhân — Lab 19

## 1. Thông tin

- Họ và tên — Luu Dang Tuan
- MSSV — 2A202603454
- Nhóm học — K5 · L3/L4 · Track2
- Repo — `K5-L3L4-Track2-DAY19-LuuDangTuan-2A202603454-Lakehouse-AI-Data`
- Commit triển khai — `2faf302`. Báo cáo, log và manifest có ở commit kế tiếp.
- Môi trường — Windows PowerShell, Python 3.11.0, NumPy 2.0.2, pytest 8.4.2 trong `.venv`.

## 2. Cách làm

Mỗi drill dựng bảng trong một warehouse cục bộ. M1 ghi snapshot và cấu hình lượt chạy vào manifest, rồi dùng bản đọc lại từ đĩa để tái dựng dữ liệu lịch sử. M2 kiểm quyền ghi qua hai đường truy cập. M3 theo dõi riêng khả năng đọc chunk, khả năng đọc snapshot và sự tồn tại của file. M4 tái sử dụng vector theo khóa nội dung và cấu hình. M5 kiểm tra số file đọc từ kế hoạch lọc theo partition. S1 kiểm tra hai snapshot nằm trước và sau khi nâng phiên bản định dạng.

## 3. Kết quả và bằng chứng

| Mục | Quan sát từ lần chạy | Bằng chứng |
|---|---|---|
| M1 | Snapshot `1001` đọc được phí COD **1.5%** và 8 hash. Latest `1002` trả phí **2.0%**. Con trỏ hiện tại vẫn là `1002` sau lần đọc lịch sử. | [Code](../../lab/src/template.py#L35), [manifest](../../lab/results/run_manifest.json) |
| M2 | Reader mở metadata trực tiếp đọc được **8 dòng** và báo `PermissionError` khi ghi. Append qua catalog đưa bảng lên **9 dòng** và tạo snapshot mới. | [Code](../../lab/src/template.py#L87) |
| M3 | Sau logical delete, latest ẩn `CHUNK-RECALL-01`, snapshot cũ vẫn đọc được chunk và file vẫn tồn tại. Sau expire, truy cập snapshot cũ qua catalog báo `KeyError`, file vẫn tồn tại. Cleanup gỡ **1 file orphan**, là file chứa chunk thu hồi. | [Code](../../lab/src/template.py#L120) |
| M4 | Embedder được gọi **8 → 2 → 8** lần trong ba lượt v1/64d, v2/64d và v2/128d. Kết quả giữ **18 vector**, gồm 10 vector 64d và 8 vector 128d. | [Code](../../lab/src/template.py#L154) |
| M5 | Lọc `HN` và `HN-CG` kiểm **4 file** trong plan, đọc **1 file**, bỏ qua **3 file**, trả đúng `CHUNK-COD-01A` và `CHUNK-COD-01B`. | [Code](../../lab/src/template.py#L214) |
| S1 | Snapshot v2 `1001` có **8 dòng**, snapshot v3 `1002` có **7 dòng**. Dòng biến mất là `CHUNK-SLA-04B`. Sidecar JSON chứa row ID `8` của dòng đó. Các dòng còn lại giữ nguyên `_row_id`. | [Code](../../lab/src/template.py#L237) |

### Lệnh tự kiểm và log

```powershell
.\.venv\Scripts\python.exe lab/tools/check_frozen.py
.\.venv\Scripts\python.exe lab/src/template.py
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -q -m "not stretch"
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -q -m stretch
```

- Kiểm tra FROZEN khớp **17/17** file trong bản phát hành.
- M1–M5 đạt **8/8** test chính. [Log core](../../lab/results/pytest-core.txt)
- Kiểm tra biên và FROZEN đạt **20/20** test. [Log edge](../../lab/results/pytest-edge.txt)
- S1 đạt **2/2** test. [Log stretch](../../lab/results/pytest-stretch.txt)
- Bộ kiểm tra tài liệu và phạm vi lab đạt **5/5** test.

## 4. Quyết định kỹ thuật

M1 ghim tên bảng, snapshot, model, số chiều, phiên bản prompt và phiên bản index trong cùng một manifest. Lượt đọc lại dùng đúng tên bảng và ID trong file. Nhờ vậy có thể truy lại đầu vào cũ dù catalog đã trỏ sang snapshot v2.

M3 ghi chunk thu hồi thành một file riêng. Sau khi expire snapshot cuối còn tham chiếu file đó, file trở thành orphan và cleanup có thể gỡ cả file. Trình tự giúp xác định từng mốc bằng đầu ra API và `Path.exists()`.

M4 dùng khóa `(chunk_hash, model_id, dimension)`. Hai chunk có cùng nội dung và cấu hình dùng chung vector. Đổi model hoặc số chiều tạo khóa mới. Việc giữ vector cũ giúp chuyển đổi cấu hình theo từng lượt và cần thêm dung lượng lưu trữ. Kiểm tra bổ sung xác nhận trùng nội dung trong một lượt chỉ gọi embedder một lần, chạy lặp không gọi thêm và đổi model tạo thêm đúng một vector cho cùng hash.

M5 ghi một file cho mỗi cặp depot và vùng, để manifest có đủ thông tin lọc theo bucket và tiền tố. Scan áp dụng lại bộ lọc chính xác lên các hàng đọc được vì hai depot có thể rơi vào cùng bucket.

Engine lưu JSON/JSONL trên filesystem cục bộ. Sidecar JSON minh họa deletion vector và embedder xác định bằng hash minh họa số lần gọi. Các kết quả kiểm tra thuộc mô phỏng này. [Phạm vi mô phỏng](../../docs/references/README.md)

## 5. Khó khăn và cách xử lý

Python hệ thống có NumPy 1.26.4 và pytest 9.2.0, khác phiên bản đề ghim. Tạo `.venv` và cài từ `lab/config/requirements.txt`, sau đó xác minh import đúng phiên bản và chạy lại smoke, core, edge, stretch và bộ kiểm tra tài liệu trong môi trường này.

## 6. Tự đối chiếu và sử dụng AI

Kết quả hiện tại đáp ứng các mục triển khai và bằng chứng của M1–M5, tương ứng **100 điểm chính** theo rubric. S1 đáp ứng hai test stretch và kiểm tra row ID qua hai snapshot, tương ứng **5 điểm bonus**. TA xác nhận điểm chính thức. [Rubric](../../docs/RUBRIC.md)

Codex triển khai các drill, chạy bộ test được cấp, lưu log từ stdout/stderr, sao chép manifest do M1 sinh ra và soạn báo cáo từ kết quả quan sát. Kiểm chứng gồm FROZEN, các bộ pytest và một lượt đọc trực tiếp snapshot/sidecar trong warehouse tạm.

## 7. Tài liệu tham khảo

Sử dụng đề bài, hướng dẫn thực hành, API của engine được cấp và rubric trong repo. [Hướng dẫn thực hành](../../docs/student_guide.md), [engine](../../lab/src/lakehouse_engine.py), [rubric](../../docs/RUBRIC.md)
