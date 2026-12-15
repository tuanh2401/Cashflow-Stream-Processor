# AGENTS.md — Project Instructions & AI Harness Entry Point

> AI Agent PHẢI đọc toàn bộ file này, các đặc tả trong `specs/`, và toàn bộ luật cứng trong `.agents/rules/` trước khi đề xuất thiết kế hoặc viết code.

## 1. Môi trường & Công nghệ bắt buộc
- **Ngôn ngữ:** Java 21 (máy có nhiều bản JDK — luôn đảm bảo biên dịch & test bằng JDK 21).
- **Framework:** Spring Boot 4.0.x, Maven (kèm Maven Wrapper `mvnw.cmd`).
- **Message Broker:** Apache Kafka (`localhost:9092`, 4 partitions) + cung cấp `docker-compose.yml`.
- **Database:** Microsoft SQL Server (`localhost`, instance `SQL2025`, database `cashflow_v3_db`).
  - Dùng biến môi trường cho thông tin kết nối (`DB_USERNAME`, `DB_PASSWORD`); KHÔNG hardcode mật khẩu thật hay mật khẩu mặc định trong `application.yml`.

## 2. Nguyên tắc Kiến trúc Cốt lõi
- **Tách tầng rõ ràng:** API / Generator → Streaming (Kafka) → Core Processor → Rule Engine → Persistence (SQL Server).
- **Mở rộng theo OCP:** Mỗi luật nghiệp vụ là một class độc lập; thêm luật mới không sửa code điều phối chính.
- **An toàn đa luồng & Đúng thứ tự:** Các sự kiện cùng tài khoản luôn được xử lý tuần tự, không race condition khi chạy song song nhiều luồng.
- **Hot-path Zero-DB-Query:** Không truy vấn DB trong vòng lặp xử lý thông lượng cao; cấu hình ngưỡng nạp sẵn vào RAM và reload atomic.
- **Bounded Memory:** Mọi cấu trúc dữ liệu trên RAM (idempotency store, sliding window, buffer) đều phải có giới hạn kích thước rõ ràng.

## 3. Bản đồ AI Harness (`.agents/`)
- **Rules (`.agents/rules/`):** Luật cứng bắt buộc tuân thủ ở mọi bước:
  - `tdd-discipline.md` — Kỷ luật TDD (Red → Green → Refactor).
  - `spring-jpa-sqlserver.md` — Quy chuẩn JPA/Hibernate, SQL Server batching, `BigDecimal`.
  - `kafka-reliability.md` — Idempotent producer, `ErrorHandlingDeserializer`, DLT, ack-mode.
  - `concurrency-and-api.md` — Chống race condition, atomic reload, `409 Conflict`, `@Valid`, defensive checks.
  - `security-and-docs-hygiene.md` — Không lộ secret/fallback password, đồng bộ README/port, cấm link local.
- **Skills (`.agents/skills/`):** Quy trình thao tác chuyên sâu, nạp đúng lúc cần:
  - `tdd-java-workflow` — Thực thi vòng lặp TDD với JUnit 5 + Mockito + Maven.
  - `break-test-design` — Thiết kế test phá (đa luồng, out-of-order, poison pill, biên lỗi).
  - `adversarial-code-review` — Checklist soi lỗi đối kháng trên `git diff`.
- **Agents (`.agents/agents/`):** Tách vai độc lập để kiểm soát chéo:
  - `architect` — Phân tích spec, lập `specs/PLAN.md` kèm phân tích rủi ro & failure modes.
  - `tdd-developer` — Triển khai từng phase nghiêm ngặt theo TDD.
  - `break-tester` — Viết test phá hòng đánh sập code sau khi happy-path đã xanh.
  - `code-reviewer` — Review độc lập `git diff` trong context sạch, chỉ Approve khi hết lỗi Critical/Medium.

## 4. Quy trình làm việc bắt buộc (5 Bước)
1. **Plan & Risk First (Vai `architect`):** Đọc `specs/`, viết kế hoạch chi tiết vào `specs/PLAN.md` (bắt buộc có mục **Concurrency & Failure Mode Analysis**), sau đó **dừng lại chờ người dùng duyệt**.
2. **TDD theo từng Phase (Vai `tdd-developer` + Skill `tdd-java-workflow`):** Chỉ code từng phase sau khi được duyệt. Với mỗi đơn vị logic: viết test trước (**Red**) → chạy xác nhận fail → viết code tối thiểu để pass (**Green**) → tối ưu (**Refactor**).
3. **Break-Testing (Vai `break-tester` + Skill `break-test-design`):** Bổ sung test đa luồng, dữ liệu lệch thứ tự, input bẩn, lỗi hạ tầng (Kafka/DB), gọi API trùng. Nếu lòi bug → quay lại Bước 2 sửa kèm regression test.
4. **Adversarial Review (Vai `code-reviewer` + Skill `adversarial-code-review`):** Soi toàn bộ `git diff`, cấu hình `application.yml`, `README.md`, `PLAN.md`. Mọi lỗi Critical/Medium bắt buộc phải sửa triệt để trước khi chốt.
5. **Báo cáo Phase:** Sau mỗi phase, liệt kê rõ các file đã tạo/sửa, kết quả chạy test, và kết quả review.

## 5. Định nghĩa "Xong" (Definition of Done)
Chỉ được báo hoàn thành khi thỏa mãn **đồng thời** cả 4 điều kiện:
1. `.\mvnw.cmd clean test` chạy xanh 100% độc lập (không cần bật Kafka hay SQL Server).
2. Toàn bộ test bao phủ đủ 4 nhóm: Happy Path, Boundary/Edge, Negative/Invalid, và Concurrency/Failure.
3. Không còn bất kỳ lỗi **Critical** hoặc **Medium** nào từ bước `code-reviewer`.
4. `README.md`, `specs/PLAN.md` và `application.yml` đồng bộ hoàn toàn (cổng, biến môi trường, đường dẫn tương đối).
