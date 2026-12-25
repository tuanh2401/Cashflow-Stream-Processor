# AGENTS.md — Project Instructions & AI Harness Entry Point

> AI Agent PHẢI đọc file này, đặc tả trong `specs/` (thông số môi trường & kiến trúc nằm tại `specs/PLAN.md`), và các luật cứng trong `.agents/rules/` trước khi thiết kế hoặc viết code.

## 1. Stack Công nghệ & Nguyên tắc Cốt lõi
- **Stack:** Java 21 (luôn biên dịch/test bằng JDK 21), Spring Boot 4.0.x, Maven Wrapper (`mvnw.cmd`), Apache Kafka (`docker-compose.yml`), Microsoft SQL Server.
- **Thông số môi trường cụ thể** (port, DB/env vars, topics, partitions): xem bảng *Single Source of Truth* tại `specs/PLAN.md` và `src/main/resources/application.yml`.
- **Kiến trúc:** Tách tầng rõ ràng (API/Generator → Kafka → Core Processor → OCP Rule Engine → Persistence); mỗi luật nghiệp vụ là một class độc lập theo OCP.

## 2. Bản đồ AI Harness (`.agents/`)
- **Rules (`.agents/rules/` — Nguồn sự thật duy nhất, có `globs` scoping):**
  - `tdd-discipline.md` (`TDD-01..05`)
  - `spring-jpa-sqlserver.md` (`JPA-01..05`)
  - `kafka-reliability.md` (`KFK-01..05`)
  - `concurrency-and-api.md` (`CON-01..06`)
  - `security-and-docs-hygiene.md` (`SEC-01..04`)
- **Skills (`.agents/skills/`):** `tdd-java-workflow`, `break-test-design`, `adversarial-code-review`.
- **Agents (`.agents/agents/`):** `architect`, `tdd-developer`, `break-tester`, `code-reviewer`.
- **Automated Verifier:** `.\scripts\verify-harness.ps1` và JUnit `HarnessComplianceTest`.

## 3. Quy trình làm việc bắt buộc (5 Bước)
1. **Plan & Risk First (`architect`):** Đọc `specs/`, cập nhật `specs/PLAN.md` (có **Concurrency & Failure Mode Analysis**), rồi **dừng lại chờ người dùng duyệt**.
2. **TDD theo từng Phase (`tdd-developer` + `tdd-java-workflow`):** Chỉ code sau khi duyệt; thực hiện chặt `Red → Green → Refactor` (`TDD-01..05`).
3. **Break-Testing (`break-tester` + `break-test-design`):** Viết test phá độc lập; nếu lộ bug, quay lại Bước 2 sửa kèm regression test (`TDD-04`).
4. **Adversarial Review (`code-reviewer` + `adversarial-code-review`):** Soi độc lập `git diff` ở context sạch theo `CON/JPA/KFK/SEC/TDD`; sửa sạch toàn bộ lỗi Critical/Medium trước khi chốt.
5. **Báo cáo Phase:** Liệt kê file tạo/sửa, kết quả `.\mvnw.cmd clean test`, kết quả `.\scripts\verify-harness.ps1`, và verdict review.

## 4. Định nghĩa "Xong" (Definition of Done)
1. `.\mvnw.cmd clean test` xanh 100% độc lập (`TDD-05`, gồm cả `HarnessComplianceTest`).
2. `.\scripts\verify-harness.ps1` đạt 100% (`exit 0`).
3. Test phủ đủ 4 nhóm (`TDD-03`) và `code-reviewer` đạt **`APPROVE`** (**0 Critical**, **0 Medium**).
4. `README.md`, `specs/PLAN.md`, `application.yml` và `docker-compose.yml` đồng bộ hoàn toàn (`SEC-01..04`).
