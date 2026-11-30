# Đặc tả bài toán: Hậu kiểm 1 triệu giao dịch giá trị lớn (HVT Post-Audit)

## 1. Mục tiêu
Xây dựng hệ thống tiếp nhận và hậu kiểm **1.000.000 giao dịch** phát sinh trong **khung giờ 08:00:00 – 09:00:00**, phát hiện 4 hành vi bất thường/rửa tiền (AML) theo thời gian thực và lưu kết quả vào SQL Server trong thời gian **≤ 60 giây**.

## 2. Dữ liệu đầu vào & Giả lập
Mỗi giao dịch (Event) gồm các trường:
- `transactionId`: Mã giao dịch duy nhất
- `accountId`: Mã tài khoản
- `amount`: Số tiền giao dịch (đơn vị `VND`)
- `timestamp`: Thời điểm phát sinh giao dịch
- `currency`: Loại tiền tệ (`VND`)
- `direction`: Chiều dòng tiền (`IN` = tiền vào, `OUT` = tiền ra)

Hệ thống phải có bộ sinh dữ liệu giả lập (Mock) sinh đủ 1.000.000 giao dịch trong khung `08:00 – 09:00` mà không giữ toàn bộ 1 triệu bản ghi trên RAM cùng lúc, đồng thời cài sẵn dữ liệu mẫu vi phạm cho cả 4 luật để kiểm chứng.

## 3. Quy tắc nghiệp vụ (4 Luật AML)
Ngưỡng tiền của từng luật lưu trong DB để có thể thay đổi mà không cần sửa code:

1. **`SINGLE_LIMIT` (Vượt hạn mức đơn lẻ):**
    - Một giao dịch `OUT` có số tiền `> 1.000.000.000 VND` (1 tỷ).
2. **`SLIDING_LIMIT` (Rút dồn dập trong 60 giây):**
    - Tổng tiền `OUT` của cùng một tài khoản trong cửa sổ trượt 60 giây gần nhất `> 800.000.000 VND` (800 triệu).
    - Mỗi tài khoản chỉ cảnh báo 1 lần trong ca sau khi đã kích hoạt để tránh spam.
3. **`CUMULATIVE_LIMIT` (Vượt lũy kế ca 1 giờ):**
    - Tổng tiền `OUT` tích lũy từ đầu ca của một tài khoản `> 5.000.000.000 VND` (5 tỷ).
    - Mỗi tài khoản chỉ cảnh báo 1 lần trong ca khi vừa vượt ngưỡng.
4. **`MULE_ACCOUNT` (Tài khoản trung gian rửa tiền):**
    - Tổng tiền `IN >= 5.000.000.000 VND` (5 tỷ) **VÀ** tổng tiền `OUT >= 5.000.000.000 VND` **VÀ** tỷ lệ tiền rút ra (`OUT`) đạt `>= 90%` tổng tiền đã nhận (`IN`).
    - Mỗi tài khoản chỉ cảnh báo 1 lần trong ca khi thỏa mãn.

## 4. Yêu cầu xử lý & Bảo vệ dữ liệu
- **API bất đồng bộ:** Có REST API kích hoạt đợt kiểm tra; API đẩy dữ liệu vào Kafka xong phải trả phản hồi ngay, không bắt client treo chờ Consumer xử lý hết 1 triệu giao dịch.
- **Lọc khung giờ:** Chỉ xử lý giao dịch nằm trong `[08:00:00, 09:00:00]`; giao dịch ngoài khung giờ này bị bỏ qua (ghi log cảnh báo, không làm lỗi luồng).
- **Chống trùng lặp (Idempotency):** Giao dịch gửi trùng `transactionId` chỉ được xử lý đúng 1 lần, không cộng dồn số dư hay tạo cảnh báo trùng.
- **Chạy lại nhiều đợt (Multi-batch):** Khi gọi API chạy lại đợt mới, toàn bộ bộ đếm và trạng thái tính toán của đợt trước phải được reset sạch.

## 5. Kết quả đầu ra (SQL Server)
- **Bảng cấu hình ngưỡng (`LIMIT_CONFIG`):** lưu mã luật, ngưỡng tiền, trạng thái kích hoạt; tự khởi tạo dữ liệu mặc định cho 4 luật nếu bảng đang trống.
- **Bảng cảnh báo vi phạm (`ALERT_EVENT`):** lưu mã giao dịch, mã tài khoản, mã luật, số tiền vi phạm, ngưỡng, mô tả, trạng thái, thời gian.
- **Bảng tổng kết đợt chạy (`AUDIT_LOG`):** lưu tên đợt, tổng số giao dịch đã xử lý, tổng số vụ vi phạm, thời gian thực thi (ms), thông lượng (TPS), trạng thái (`SUCCESS`), thời gian.

## 6. Tiêu chí nghiệm thu (Acceptance Criteria)
1. **Build & Unit Test:** Project biên dịch sạch, toàn bộ Unit Test chạy pass độc lập không cần bật Docker/SQL Server.
2. **Hiệu năng:** Xử lý hết 1.000.000 giao dịch qua Kafka + SQL Server trong **≤ 60 giây**.
3. **Độ chính xác:** Kiểm tra trên DB thấy bắt đủ cả 4 loại vi phạm từ dữ liệu mẫu và có bản ghi tổng kết `1.000.000` giao dịch.
4. **Biên lỗi (Edge cases):** Giao dịch ngoài 8h–9h bị bỏ qua; giao dịch trùng `transactionId` không bị tính 2 lần; gọi API chạy lại đợt 2 cho kết quả chính xác như đợt 1.