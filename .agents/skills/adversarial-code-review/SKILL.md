---
name: adversarial-code-review
description: >-
  Performs an independent, adversarial pre-PR code review over git diff, configuration files,
  and documentation to catch Critical and Medium defects in concurrency, DB/Kafka runtime behavior,
  security, validation, and docs hygiene. Activate before finalizing any phase or PR.
---

# Adversarial Code Review Checklist

Đọc toàn bộ `git diff` (và các file mới tạo) với tâm thế **giả định code đang có lỗi ẩn** — không tin lời khẳng định "đã xong" nếu chưa tự đối chiếu từng mục bên dưới.

## Bước 1: Thu thập phạm vi review
1. Chạy `git status` và `git diff` để xem toàn bộ thay đổi mã nguồn, cấu hình (`application.yml`, `schema.sql`, `docker-compose.yml`) và tài liệu (`README.md`, `specs/PLAN.md`).
2. Kiểm tra kết quả chạy `.\mvnw.cmd clean test`.

## Bước 2: Soi đối kháng theo 5 Trụ cột

### Trụ cột 1: Concurrency & State Lifecycle
- [ ] Có race condition nào giữa việc flush DB, cập nhật counter và chốt `tryFinalize()` không?
- [ ] Cache trên RAM khi `reload()` có cửa sổ rỗng (`clear()` rồi `put()`) không?
- [ ] Endpoint kích hoạt đợt chạy có chặn gọi trùng khi `RUNNING` (`409 Conflict`) và rollback về `FAILED` nếu lỗi giữa chừng không?
- [ ] Cấu trúc trên RAM (idempotency, sliding window, buffer) có bị giới hạn kích thước rõ ràng và xử lý được dữ liệu out-of-order không?

### Trụ cột 2: Database / JPA / SQL Server Runtime Traps
- [ ] Có JPA `@Entity` nào đang dùng `@Data` không?
- [ ] Có cấu hình `hibernate.jdbc.batch_size` bị vô hiệu hóa ngầm bởi `GenerationType.IDENTITY` không? Ghi số lượng lớn đã dùng `JdbcTemplate.batchUpdate` (hoặc `SEQUENCE`) chưa?
- [ ] Mọi phép tính/so sánh tiền tệ đã dùng `BigDecimal` + `compareTo` chưa? Hot-path có 0 truy vấn DB không?

### Trụ cột 3: Kafka Reliability
- [ ] Producer đã đặt `acks: all` + `enable.idempotence: true` chưa?
- [ ] Producer có bỏ qua `CompletableFuture` (fire-and-forget) không?
- [ ] Consumer đã bọc `ErrorHandlingDeserializer` + `DefaultErrorHandler` + DLT (`.DLT`) chưa?
- [ ] Đã khai báo `enable-auto-commit: false`, `ack-mode`, `max-poll-records`, `max.poll.interval.ms`, `spring.json.value.default.type`, `use.type.headers: false` chưa?
- [ ] Consumer có an toàn nếu nhận message tồn khi trạng thái là `IDLE` không?

### Trụ cột 4: Validation, Defensive Checks & Security
- [ ] DTO đầu vào đã có Bean Validation + `@Valid` ở Controller + `@RestControllerAdvice` chưa?
- [ ] Core Processor có kiểm tra `null`, chuỗi trắng, `amount <= 0`, `direction == null` chưa?
- [ ] `application.yml` có giữ mật khẩu thật hoặc mật khẩu fallback mặc định không?

### Trụ cột 5: Test Quality & Docs/Config Hygiene
- [ ] Test đã phủ đủ 4 nhóm (Happy Path, Boundary, Negative/Invalid, Concurrency/Failure) chưa?
- [ ] Cổng (`server.port`), tên DB, tên topic, biến môi trường giữa `README.md`, `specs/PLAN.md` và `application.yml` có khớp 100% không?
- [ ] Có còn link tuyệt đối máy cá nhân (`file:///d:/...`) trong tài liệu không?

## Bước 3: Định dạng Báo cáo Review
Xuất kết quả ngắn gọn theo mẫu:
- **Verdict:** `APPROVE` (chỉ khi 0 Critical và 0 Medium) hoặc `REQUEST CHANGES`.
- **Findings:** Liệt kê từng lỗi theo mức độ `[CRITICAL]` / `[MEDIUM]` / `[LOW]`, ghi rõ `File:Line`, nguyên nhân gốc và cách khắc phục cụ thể.
