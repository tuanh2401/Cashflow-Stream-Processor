---
name: adversarial-code-review
description: >-
  Performs an independent, adversarial pre-PR code review over git diff, configuration files,
  and documentation to catch Critical and Medium defects in concurrency, DB/Kafka runtime behavior,
  security, validation, and docs hygiene. Activate before finalizing any phase or PR.
---

# Adversarial Code Review Checklist

Đọc toàn bộ `git diff` (và các file mới) với tâm thế **giả định code đang có lỗi ẩn**. Mọi tiêu chuẩn chi tiết nằm tại `.agents/rules/*.md` — kiểm tra bằng cách đối chiếu trực tiếp từng **Rule ID** bên dưới.

## Bước 1: Thu thập phạm vi & Kiểm tra tự động
1. Chạy `git status`, `git diff` và đọc các file mới tạo.
2. Kiểm tra kết quả `.\mvnw.cmd clean test` (độc lập 100%, `TDD-05`) và `.\scripts\verify-harness.ps1` (hoặc `HarnessComplianceTest`).

## Bước 2: Soi đối kháng theo 5 Trụ cột (tham chiếu Rule ID)
- **Trụ cột 1 — Concurrency & State Lifecycle:** Đối chiếu `CON-01` .. `CON-06` (finalization visibility order, atomic cache reload, `409 Conflict` & rollback `FAILED`, validation/defensive checks, out-of-order window, bounded memory & LRU eviction warning).
- **Trụ cột 2 — Database / JPA / SQL Server:** Đối chiếu `JPA-01` .. `JPA-05` (no `@Data` on `@Entity`, batch insert thực thụ, `BigDecimal` + DoS guard, zero-DB-query hot-path, `open-in-view: false` & `ddl-auto: none`).
- **Trụ cột 3 — Kafka Reliability:** Đối chiếu `KFK-01` .. `KFK-05` (`acks: all` + idempotence, cấm fire-and-forget, `ErrorHandlingDeserializer` + DLT, manual commit/ack-mode, restart safety `IDLE` guard).
- **Trụ cột 4 — Security, External Config & Docs Hygiene:** Đối chiếu `SEC-01` .. `SEC-04` (env secrets, fail-fast YAML config không fallback ẩn, đồng bộ port/DB/topic giữa config và docs, đường dẫn tương đối, sạch repo).
- **Trụ cột 5 — Test Quality:** Đối chiếu `TDD-01` .. `TDD-05` (phủ đủ 4 nhóm test, có regression test cho mọi bug, không nới assertion).

## Bước 3: Định dạng Báo cáo Review
- **Verdict:** `APPROVE` (chỉ khi 0 Critical và 0 Medium) hoặc `REQUEST CHANGES`.
- **Findings:** Liệt kê từng lỗi theo mẫu `[CRITICAL|MEDIUM|LOW] File:Line (Rule ID) — Nguyên nhân gốc — Cách khắc phục`.
