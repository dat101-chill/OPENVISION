# OPENVISION

[English](README.md) · [Tiếng Việt](README.vi.md)

**Nguyên mẫu trợ lý AI ưu tiên chạy cục bộ, chủ động phát hiện việc cản trở bàn giao từ sự kiện và giải thích bằng dữ liệu có nguồn.**

VISION bắt đầu từ mục tiêu, hạn chót và tín hiệu được cấp quyền. Khi sự kiện mới ảnh hưởng đến mục tiêu, hệ thống ghi nhận lý do trong hộp thư cục bộ và cập nhật thẻ khi tình hình thay đổi. Kịch bản đầu tiên tập trung vào lỗi build có thể cản trở bàn giao phần mềm.

## Kịch bản minh họa

Nhóm cần nộp một bộ cài hoạt động được. Bản diễn tập bị lỗi có thể không ảnh hưởng đến việc nộp. Nếu chính bản build dùng để nộp bị lỗi khi gần hạn, VISION tạo một thẻ ghi rõ phiên bản build, hạn chót và sự kiện liên quan. Khi nguồn build xác nhận phiên bản mới đã đạt, hệ thống cập nhật chính thẻ đó. Việc gửi lại cùng một sự kiện không tạo thẻ trùng.

Với ghi chú bàn giao tiếng Việt chưa có liên kết đã xác minh, worker ngữ nghĩa có thể đề xuất một bản build hoặc đề nghị làm rõ. Đề xuất nằm trong hàng đợi xem xét cho đến khi có thể xác minh liên kết. Quy tắc trong backend quyết định việc phát cảnh báo.

| Khả năng | Trạng thái nguyên mẫu |
| --- | --- |
| Tiếp nhận sự kiện | API Rust tiếp nhận sự kiện build và mục tiêu tổng hợp theo phạm vi được cấp. SQLite lưu nguồn, phiên bản, thời điểm phát sinh, thời điểm quan sát, công việc chờ xử lý và nhật ký kiểm tra. |
| Theo dõi chủ động | Worker xử lý cả sự kiện và lịch kiểm tra trước hạn. Hộp thư cục bộ lưu sự cố mới, sự cố đã khắc phục và giữ trạng thái qua lần khởi động lại. |
| Xem xét ngữ nghĩa | Hàng đợi tùy chọn chỉ lấy bằng chứng trong phạm vi cấp quyền và kiểm tra lại dữ liệu khi lưu kết quả. Có thể chạy lại luồng stub và tiến trình giả lập bằng dữ liệu tổng hợp. |
| Mô hình cục bộ | Adapter Python cho Qwen 4B đang thử nghiệm. Luồng RPC v2 trên Windows đã chạy với tiến trình giả lập. Lần kiểm tra gần nhất với 4B thật đến bước kiểm tra tài nguyên rồi hoãn trước khi sinh kết quả. |
| Giọng nói tiếng Việt | HUD cục bộ thử nghiệm có thể mở thẻ tổng hợp bằng giọng nói khi đã thiết lập môi trường voice. Bản mô phỏng giao diện mở trực tiếp mà không cần model. |

Đây là nguyên mẫu nghiên cứu và đồ án ở giai đoạn đầu. Bản demo sử dụng dữ liệu tổng hợp và kết nối loopback. Tích hợp hệ thống thật, thông báo ra ngoài và thao tác trên ứng dụng khác thuộc lộ trình phát triển.

## Kiến trúc

```mermaid
flowchart TD
    E["Sự kiện build và mục tiêu"] --> A["API Rust · kiểm tra nguồn và quyền"]
    A --> L["SQLite · sự kiện, công việc và nhật ký"]
    L --> W["Worker · mục tiêu, hạn chót và phiên bản"]
    W -->|Liên kết đã xác minh| I["Sự cố và hộp thư cục bộ"]
    W -->|Liên kết chưa rõ| Q["Hàng đợi xem xét ngữ nghĩa"]
    Q --> R["Stub hoặc tiến trình AI cục bộ"]
    R --> V["Rust kiểm tra lại quyền và bằng chứng"]
    V --> C["Thẻ xem xét hoặc yêu cầu làm rõ"]
```

- **Quyền và dữ liệu gốc do backend quản lý.** Rust và SQLite kiểm soát ánh xạ nguồn, quyền theo dự án, hạn chót và phiên bản. Mô hình nhận ngữ cảnh giới hạn và chỉ được đề xuất ID đã có trong danh sách ứng viên.
- **Có thể tiếp tục sau khi khởi động lại.** Backend ghi sự kiện và công việc chờ xử lý trong cùng một giao dịch. Worker kiểm tra quyền giữ công việc, phiên bản và bằng chứng trước khi ghi kết quả.
- **Chạy cục bộ theo mặc định.** API demo chỉ lắng nghe trên loopback. Worker mặc định không cần suy luận. Người dùng chủ động bật tiến trình mô hình và hệ thống kiểm tra tài nguyên trước khi nạp.

## Chạy nhanh trên Windows

Dùng PowerShell với Git, Python 3.13 và Rust stable kèm bộ công cụ C++ MSVC. Cargo tải thư viện trong lần build đầu tiên. Hai bản demo dưới đây chạy được mà không cần GPU, trọng số mô hình hay tài khoản API.

```powershell
git clone https://github.com/dat101-chill/OPENVISION.git
Set-Location OPENVISION
py -3 -B core/replay.py
```

Khi thành công, replay in `REPLAY PASS`. Bản demo đưa sự kiện tổng hợp vào SQLite và dùng bộ liên kết giả lập để kiểm tra đúng một cảnh báo và một lần xác nhận khắc phục.

Để chạy backend Rust và luồng xem xét tự khởi động từ sự kiện:

```powershell
Set-Location backend
.\dev.ps1 test
.\dev.ps1 smoke
.\dev.ps1 review-smoke
.\dev.ps1 review-runtime-smoke
```

Các bài kiểm tra tích hợp khởi động dịch vụ loopback tạm thời và lưu kết quả tại `backend/data/`. Bài kiểm tra runtime dùng tiến trình giả lập để kiểm tra broker và RPC. Để chạy bộ kiểm thử Python, dùng `py -3 -B -m unittest discover -s core -p 'test_*.py'` từ thư mục gốc.

## Cấu trúc mã nguồn

| Thư mục | Nội dung |
| --- | --- |
| [backend/](backend/) | API Rust/Axum, migration SQLite, worker, kiểm tra quyền và bằng chứng, kiểm thử tích hợp |
| [core/](core/) | Replay và quy tắc tham chiếu bằng Python, adapter chạy mô hình cục bộ, thử nghiệm giọng nói |
| [training/](training/) | Kịch bản tổng hợp và mã chấm điểm, gồm [tài liệu bộ dữ liệu Astra](training/astra/DATASET_CARD.md) |
| [demos/](demos/) | Các demo trình duyệt, gồm [HUD giọng nói](demos/voice-demo/hud.html) |
| [benchmarks/](benchmarks/) | Bộ dữ liệu đầu vào cố định cho thử nghiệm xếp hạng ứng viên |

Để đóng góp, tạo [issue trên GitHub](https://github.com/dat101-chill/OPENVISION/issues) kèm kịch bản tổng hợp, kết quả quan sát và kết quả mong đợi. Với thay đổi mã nguồn, chạy bộ kiểm thử Rust hoặc Python liên quan và ghi kết quả trong pull request.

## Giấy phép

Mã nguồn OPENVISION và dữ liệu mẫu của dự án được phát hành theo [giấy phép MIT](LICENSE). Xem [các dự án và thành phần tham khảo](NOTICE.md) để biết nguồn của các thành phần tùy chọn. Trọng số mô hình và công cụ bên thứ ba được lấy riêng theo điều khoản của từng dự án.