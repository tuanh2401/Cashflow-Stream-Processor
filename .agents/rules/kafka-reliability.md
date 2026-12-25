---
description: Enforce idempotent Kafka producer, DLT/ErrorHandlingDeserializer, and safe consumer offset commits
globs:
  - "src/main/java/**/messaging/**"
  - "src/main/java/**/config/KafkaConfig.java"
  - "src/main/resources/application*.yml"
  - "docker-compose.yml"
---

# Rule: Apache Kafka Producer & Consumer Reliability

> Nguồn chuẩn duy nhất cho tầng Kafka Producer/Consumer & Error Handling (`KFK-01` .. `KFK-05`).

## Quy tắc bắt buộc
- **`KFK-01` (Idempotent Producer & Bảo toàn thứ tự):** Bắt buộc đặt `acks: all` và `enable.idempotence: true` (cấm `acks: 1` hoặc `acks: 0`); partition key phải gắn theo định danh thực thể cần giữ thứ tự (ví dụ `accountId`).
- **`KFK-02` (Cấm Fire-and-Forget & Cấm `.get()` đồng bộ trên hot-path):** Không bỏ qua `CompletableFuture` của `kafkaTemplate.send(...)`; gắn `.whenComplete(...)` bất đồng bộ ghi nhận lỗi và ném exception rõ ràng tại `flush()` nếu có bản ghi thất bại.
- **`KFK-03` (Chống Poison Pill với `ErrorHandlingDeserializer` & DLT):** Bọc `ErrorHandlingDeserializer` cho cả key và value (cấm cấu hình trực tiếp `JsonDeserializer` trần); khai báo `spring.json.value.default.type` và `spring.json.use.type.headers: false`; cấu hình `DefaultErrorHandler` + `DeadLetterPublishingRecoverer` đẩy sang `<topic>.DLT` cùng serializer hỗ trợ nguyên vẹn `byte[]` (ví dụ `DelegatingByTypeSerializer`).
- **`KFK-04` (Commit & Rebalance an toàn):** Khai báo tường minh `enable-auto-commit: false`, `listener.ack-mode` (ví dụ `batch`), cân đối `max-poll-records` và `max.poll.interval.ms` để tránh false rebalance.
- **`KFK-05` (Restart Safety):** Consumer phải kiểm tra trạng thái vòng đời (bỏ qua + log `WARN` khi hệ thống đang `IDLE`/không hoạt động) để message tồn không tạo dữ liệu mồ côi.
