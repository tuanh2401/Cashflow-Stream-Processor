# Rule: Apache Kafka Producer & Consumer Reliability

> Áp dụng cho mọi cấu hình `spring.kafka.*`, Producer, Consumer, Topic và Error Handling.

## Bắt buộc (DO)
1. **Idempotent Producer & Bảo toàn thứ tự:**
   - Bắt buộc cấu hình `acks: all` và bật tường minh `enable.idempotence: true`.
   - Partition key phải gắn theo định danh thực thể cần giữ thứ tự (ví dụ `accountId`).
2. **Cấm Fire-and-Forget trên Producer:**
   - Không bỏ qua `CompletableFuture` trả về từ `kafkaTemplate.send(...)`.
   - Phải gắn callback `.whenComplete(...)` bất đồng bộ để ghi nhận lỗi gửi và ném lỗi rõ ràng khi `flush()` nếu có bản ghi gửi thất bại (không chặn đồng bộ từng message làm giảm thông lượng).
3. **Chống Poison Pill với `ErrorHandlingDeserializer` & DLT:**
   - Consumer bắt buộc bọc `ErrorHandlingDeserializer` cho cả key và value, ủy quyền sang delegate deserializer tương ứng.
   - Bắt buộc cấu hình `CommonErrorHandler` (`DefaultErrorHandler` + `DeadLetterPublishingRecoverer`) đẩy bản ghi lỗi sang Dead Letter Topic (`<topic>.DLT`) với serializer hỗ trợ nguyên vẹn cả `byte[]` (ví dụ `DelegatingByTypeSerializer`).
   - Khai báo tường minh `spring.json.value.default.type` và `spring.json.use.type.headers: false` để tương thích đa dịch vụ.
4. **Commit & Rebalance an toàn:**
   - Khai báo tường minh `enable-auto-commit: false` và `listener.ack-mode` (ví dụ `batch`).
   - Chọn `max-poll-records` cân đối với tốc độ ghi DB và khai báo `max.poll.interval.ms` hợp lý để tránh rebalance giả.
5. **An toàn khi khởi động lại (Restart Safety):**
   - Consumer phải kiểm tra trạng thái vòng đời (ví dụ bỏ qua + log `WARN` nếu hệ thống đang `IDLE`) để các message tồn từ lần chạy trước không làm bẩn state hoặc sinh dữ liệu mồ côi.

## Nghiêm cấm (DON'T)
- Cấm đặt `acks: 1` hoặc `acks: 0` khi cần bảo toàn thứ tự và chống mất dữ liệu.
- Cấm cấu hình trực tiếp `JsonDeserializer` làm value-deserializer mà không bọc `ErrorHandlingDeserializer`.
- Cấm gọi `.get()` đồng bộ trên từng message trong vòng lặp đẩy hàng trăm nghìn/triệu bản ghi.
