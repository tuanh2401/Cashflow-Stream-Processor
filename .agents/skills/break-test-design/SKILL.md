---
name: break-test-design
description: >-
  Designs adversarial break-tests (concurrency races, out-of-order streams, dirty inputs,
  infrastructure failures, and API misuse) to expose hidden bugs after happy-path unit tests pass.
  Activate after completing core implementation of a phase or before code review.
---

# Break-Test Design (Kiểm thử phá hệ thống)

Mục tiêu: Đóng vai kỹ sư QA đối kháng, chủ động tìm kịch bản làm sập, làm sai số liệu hoặc treo hệ thống mà unit test thông thường không chạm tới.

## 4 Nhóm Kịch bản Bắt buộc Kiểm tra

### 1. Concurrency & Race Conditions
- **Chốt tổng kết đa luồng:** Tạo nhiều luồng (`ExecutorService` + `CountDownLatch`) xử lý song song và **cố ý chèn độ trễ nhỏ** (`Thread.sleep`) khi ghi DB/flush buffer để ép xảy ra race condition. Kiểm chứng tổng số bản ghi, tổng số cảnh báo và việc chỉ chốt tổng kết đúng 1 lần.
- **Đọc/ghi cấu hình đồng thời:** 1 luồng liên tục gọi `reload()` hàng trăm lần trong khi 4 luồng reader liên tục đọc `getConfig(...)`. Khẳng định reader **không bao giờ** nhận `Optional.empty()`.
- **Gọi trùng API bất đồng bộ:** Gọi kích hoạt khi trạng thái đang `RUNNING` → bắt buộc trả `409 Conflict` và không tác động vào dữ liệu đợt đang chạy.

### 2. Out-of-Order & Temporal Edge Cases
- **Dữ liệu lệch thứ tự nhẹ (Out-of-order):** Gửi sự kiện có timestamp `t+40s` trước rồi mới gửi `t+20s`, sau đó gửi `t+85s`. Xác nhận phần tử cũ nhất theo thời gian sự kiện (`t+20s`) bị loại đúng hạn dù đến sau.
- **Dữ liệu quá trễ (Very late):** Gửi sự kiện có timestamp đã nằm ngoài cửa sổ so với watermark hiện tại → phải bỏ qua sạch, không làm sai tổng cửa sổ.
- **Biên khung giờ:** Kiểm tra chính xác 4 điểm `start - 1s` (loại), `start` (nhận), `end` (nhận), `end + 1s` (loại).

### 3. Dirty Inputs & Lifecycle Misuse
- **Payload bẩn trên tầng xử lý:** `null` event, `transactionId` null/rỗng, `accountId` null/trắng, `amount == null / 0 / âm`, `direction == null`. Khẳng định không ném `NullPointerException`, bỏ qua an toàn và đếm đúng.
- **Payload bẩn trên REST API:** Gửi `totalTransactions <= 0`, quá giới hạn max, chuỗi `batchName` vượt độ dài, JSON sai cú pháp → bắt buộc trả `400 Bad Request`.
- **Message tồn khi trạng thái `IDLE`:** Đẩy event vào processor khi chưa start đợt mới (`status == IDLE`) → phải bỏ qua sạch, không ghi dữ liệu mồ côi.

### 4. Infrastructure & Runtime Config Verification
- **Producer gặp lỗi Kafka:** Giả lập `CompletableFuture` fail (`completeExceptionally`) → xác nhận `flush()` ném lỗi, reset trạng thái lỗi sau đó, và luồng async chuyển batch sang `FAILED` (không treo chờ mãi).
- **DB/Reload lỗi khi khởi động batch:** Giả lập `reload()` ném exception → xác nhận trạng thái chuyển về `FAILED` (không kẹt `RUNNING`).
- **Xác minh JDBC Batch & Kafka DLT:** Viết test kiểm chứng `JdbcTemplate.batchUpdate(...)` được gọi đúng câu lệnh SQL + bind đủ tham số, và `KafkaConfig` tạo đủ topic `.DLT` + `DefaultErrorHandler`.

## Quy tắc xử lý khi Break-Test phát hiện lỗi
1. **Giữ nguyên** test đang fail làm regression test (tuyệt đối không xóa).
2. Quay lại sửa production code cho đến khi cả break-test lẫn toàn bộ test cũ đều xanh qua `.\mvnw.cmd clean test`.
