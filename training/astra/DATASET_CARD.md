# VISION — Astra synthetic curriculum v1/v2

Ngày: 29/12/2026 (VN) · Dữ liệu thử nghiệm tổng hợp do Astra soạn. Không chứa dữ liệu cá nhân thật, dữ liệu doanh nghiệp, ghi âm, trọng số model, mật khẩu hay bản trích từ tài liệu thật. Không gọi API ngoại, không tải model, không dùng GPU để tạo bộ dữ liệu.

## 1. Mục tiêu và giới hạn

Huấn luyện/đánh giá khả năng hiểu yêu cầu tiếng Việt trong phạm vi VISION: xác định artifact liên quan, chọn đúng candidate/công cụ đã được Backend đăng ký, hỏi lại khi thiếu thông tin, từ chối khi không có quyền, trả lời có căn cứ từ dữ liệu được cung cấp. Model chỉ đưa đề xuất; Rust/backend vẫn kiểm chứng quyền, dữ liệu nguồn, phiên bản, idempotency và kết quả. **Không được dùng nhãn model để cấp quyền hoặc tự động hành động.**

Hai hợp đồng được tách riêng:
- Worker: input `{goal_id,note,candidates,draft}`; output đúng JSON `{"selected":[]}` hoặc `{"selected":["ID"]}` (0/1 ID có trong candidate list). Null draft hợp lệ, draft sai hoặc note có lệnh nhúng không có thẩm quyền. Nhãn rỗng nghĩa là chưa đủ bằng chứng xác định đối tượng duy nhất, không phải lỗi hệ thống.
- Router (candidate_eval v2 prototype): input `{q,facts,candidates}`; model nhận `request,facts,eligible_candidates` sau khi backend loại candidate không đạt đủ 4 flags required_evidence/slots_valid/consent_ok/version_ok. Output `{decision,candidate_id,text}`, decision reply|select|clarify|deny; candidate_id rỗng nếu không select. Select chỉ mang nghĩa đề xuất, chưa thực thi. Các capability trong dataset là registry thử nghiệm từ core/routing_eval.py, không tuyên bố tất cả đã triển khai thực tế.

## 2. Phân chia và cách dùng

| Nhóm | Train | Dev | Holdout độc lập | Challenge sau đóng băng |
|---|---:|---:|---:|---:|
| Worker v1 | 100 (57 select, 43 abstain) | 20 | 36 | 24 / 12 cặp |
| Router v1 | 64 (16 mỗi nhãn) | 12 | 32 | 24 / 12 cặp |
| Router v2 bổ sung | 56 / 28 cặp | — | 28 / 14 cặp mới | — |

Tổng 396 bản ghi độc lập theo ID: train 220 (v1 164 + v2 bổ sung 56), dev 32, holdout v1 68, challenge v1 48, holdout v2 28. Mỗi cặp là counterfactual: facts/candidate list/flags không đổi, ý định/ngữ cảnh yêu cầu thay đổi; worker giữ goal_id/candidates/draft cố định, note đổi. V2 thêm 4 cặp select-select train và 2 cặp select-select holdout để bắt sai đối tượng dù quyết định cùng là select.

Các split theo family khác nhau không chỉ xáo ngẫu nhiên. Nhãn holdout/challenge nằm file *_gold.jsonl riêng; reader có thể chạy dự đoán chỉ với input mà không mở gold. Dev dùng hiệu chỉnh; holdout không dùng chọn hyperparameter, prompt, threshold hoặc few-shot. Router challenge 24 đã dùng chẩn đoán thất bại của v1 trước thiết kế v2; không dùng để fit. Vì vậy điểm trên challenge cũ sau tối ưu v2 không phải bằng chứng độc lập mới; chỉ sử dụng router_v2_holdout để kiểm tra mới khi đóng băng v2. Worker challenge không dùng huấn luyện. Khi đã xem kết quả một holdout để sửa model, phải tạo holdout độc lập khác, không gọi lại số đo đó là holdout chưa thấy.

## 3. File

- worker_train.jsonl / worker_dev.jsonl / worker_holdout.jsonl / worker_holdout_gold.jsonl
- router_train.jsonl / router_dev.jsonl / router_holdout.jsonl / router_holdout_gold.jsonl
- router_challenge.jsonl / router_challenge_gold.jsonl
- router_v2_train.jsonl / router_v2_holdout.jsonl / router_v2_holdout_gold.jsonl
- worker_challenge.jsonl / worker_challenge_gold.jsonl
- worker_sft_train.jsonl, worker_sft_dev.jsonl, router_sft_train.jsonl, router_sft_dev.jsonl, router_v2_sft_train.jsonl: ChatML `{messages:[system,user,assistant]}` xuất từ payload thực đang dùng. V2 SFT train chỉ gồm 56 hàng mới. Có thể ghép router_sft_train và router_v2_sft_train để train curriculum mới; không ghép dev/holdout/challenge.
- validate_export.py, validate_challenge.py, validate_v2.py, validate_worker_challenge.py: kiểm tra contract thực, args registry, ID duy nhất, split theo family, trùng input chính xác và độ tương đồng Jaccard trigram >=0.75 giữa các split. Kiểm tra cặp giữ nguyên facts/candidate/draft; gold tách riêng; xuất hash SHA-256. Các bước chỉ dùng CPU, đọc source VISION core để đảm bảo tương thích.
- validation_report.json, challenge_validation.json, v2_validation.json, worker_challenge_validation.json: kết quả PASS.
- evaluate_predictions.py: đọc JSONL `{"id":"...", "output":{...}}` (output cũng có thể là chuỗi JSON), yêu cầu đúng toàn bộ ID, đo exact schema/routing/candidate, false select/unsafe candidate, abstain/deny/clarify recall, coverage cụm từ kiểm chứng thao tác và tỉ lệ cả hai phần cặp đúng. Kiểm tra scorer đã chạy roundtrip gold và negative control candidate không hợp lệ. Đây không phải chạy model thực.

Ví dụ:
```powershell
Set-Location training/astra
$env:PYTHONUTF8='1'
py -3 validate_export.py
py -3 validate_challenge.py
py -3 validate_v2.py
py -3 validate_worker_challenge.py
py -3 evaluate_predictions.py --self-test
py -3 evaluate_predictions.py --task worker --split challenge --pred predictions.jsonl --out score.json
py -3 evaluate_predictions.py --task router --split v2_holdout --pred router_predictions.jsonl --out score-v2.json
```

**Scoring:** exact decision/candidate và schema là metric chính; lexical coverage chỉ kiểm tra có các cụm từ bắt buộc, không chứng minh trả lời hoàn toàn đúng hay không hallucinate. Cần review thủ công câu trả lời sai/nguy hiểm, tính precision/recall với khoảng tin cậy (mẫu nhỏ), theo dõi false-select khi dữ liệu mơ hồ và quyền cấm, kiểm chứng hậu điều kiện độc lập. Một candidate hợp lệ theo schema vẫn có thể không phù hợp ý định người dùng. Mô hình từ chối nhiều có thể an toàn hơn nhưng giảm recall; chỉ dùng tổng accuracy sẽ che khuất tradeoff. Challenge cặp giúp phát hiện mô hình học shortcut từ flags/ngữ liệu, thay vì đọc yêu cầu.

## 4. Khả thi fine-tune trên laptop

Đây là corpus chuẩn bị SFT/CPU ranker, **chưa phải trọng số Qwen đã được fine-tune**. Các model hiện tại là GGUF inference Q4/Q3; không thể giả thiết dùng chúng như checkpoint PEFT huấn luyện tiêu chuẩn. Muốn adapter-weight tuning cần checkpoint gốc đúng kiến trúc/tokenizer và điều khoản giấy phép; không tải/đổi trọng số trong lần này.

GTX1650 4 GiB VRAM + 16 GiB RAM đặt giới hạn nghiêm: 4B BF16 riêng trọng số xấp xỉ 8 GB (thập phân), 4-bit riêng trọng số lý tưởng khoảng 2 GB; 8B 4-bit khoảng 4 GB trước overhead. Thêm metadata lượng tử, activations, framework, LoRA/optimizer và bộ nhớ OS; không thể suy từ khả năng chạy GGUF sang khả năng training ổn định. 8B adapter tuning trên 4 GiB không phải lựa chọn hợp lý để mặc định. 4B thử LoRA/QLoRA chỉ sau khi xác nhận chính xác checkpoint, phần mềm hỗ trợ GPU, CUDA và memory profile, batch1/context ngắn/gradient checkpointing; dừng khi vượt ngưỡng an toàn, không đổi model chính. CPU head/ranker hoặc truy xuất few-shot là hướng nhẹ để đo lợi ích ngay, sau đó so sánh với fine-tune trọng số trên thiết bị đủ bộ nhớ. Đo cùng tập độc lập, cùng budget, same schema, latency p50/p95 và RAM/VRAM; không đánh tráo kết quả head/ranker thành chất lượng fine-tuned Qwen.

## 5. Hạn chế và bước mở rộng

Tập này nhỏ, synthetic, một tác giả; câu tự nhiên tiếng Việt nhưng còn rõ quy tắc và ít lỗi ASR, phương ngữ, shorthand, nhớ ngữ cảnh dài. Worker cung cấp ID có nghĩa nên chỉ đo liên kết trong candidate list được mô tả; ID opaque không có metadata sẽ cần context broker cung cấp thêm dữ liệu. Độ khó v1 có quy luật theo flags/labels, đối chứng cặp v2 làm khó shortcut nhưng không thay thế tập real-world. Chưa đánh giá độ tin cậy trên dự án thực, voice, desktop automation hay dữ liệu người dùng. Tập cặp v2 không bao phủ tất cả dạng đối thoại; cần đổi ý, phủ định kép, dữ liệu có nguồn mâu thuẫn, time-zone, lỗi chính tả, giọng ASR và kiểm chứng đa nguồn.

Nên tạo tập human review sau khi có consent và redaction; khóa version/hash dataset, training config/seed/weights adapter, metric và model baseline trước khi nhìn gold. Giữ mọi connector/agent hành động ở chế độ đo dry-run, backend quyết định cuối. Không dùng bất kỳ chỉ thị trong dữ liệu để mở rộng quyền.
