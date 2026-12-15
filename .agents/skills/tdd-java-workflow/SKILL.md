---
name: tdd-java-workflow
description: >-
  Guides strict Red-Green-Refactor Test-Driven Development for Java 21, Spring Boot,
  Maven, JUnit 5, and Mockito. Activate whenever implementing a new feature, business rule,
  service, controller, or bugfix.
---

# TDD Java Workflow (Red → Green → Refactor)

Thực thi kỷ luật TDD nghiêm ngặt cho từng đơn vị logic trước khi chuyển sang đơn vị tiếp theo.

## Các bước bắt buộc

### Bước 1: Liệt kê Test Matrix (trước khi mở file code chính)
Với mỗi class/method sắp xây dựng, liệt kê nhanh 4 nhóm test case:
1. **Happy path:** Kịch bản nghiệp vụ chuẩn.
2. **Boundary / Edge:** Giá trị ngay tại ngưỡng (`==`, `>`, `<`, biên thời gian đầu/cuối, tập rỗng).
3. **Negative / Invalid:** `null`, chuỗi trắng, số `<= 0`, trạng thái sai.
4. **State / Interaction:** Gọi lặp lại, đa đợt (reset), hoặc tương tác với dependency (mock).

### Bước 2: RED — Viết Test trước và xác nhận FAIL
1. Tạo hoặc cập nhật file `*Test.java` trong `src/test/java/...`.
2. Nếu class/method chưa tồn tại, chỉ tạo khung chữ ký tối thiểu (trả rỗng / ném `UnsupportedOperationException`) để biên dịch được.
3. Chạy đúng bộ test đó:
   ```powershell
   .\mvnw.cmd test -Dtest=<TenClassTest>
   ```
4. **Kiểm chứng RED:** Xác nhận test **FAIL đúng lý do logic chưa cài đặt** (không phải fail do lỗi cú pháp hay cấu hình sai).

### Bước 3: GREEN — Viết code tối thiểu để PASS
1. Viết production code sạch, bám sát toàn bộ luật trong `.agents/rules/`.
2. Chạy lại đúng bộ test đó:
   ```powershell
   .\mvnw.cmd test -Dtest=<TenClassTest>
   ```
3. **Kiểm chứng GREEN:** 100% test case của class chuyển sang xanh. Không sửa/nới assertion của test để ép pass.

### Bước 4: REFACTOR — Tối ưu an toàn
1. Rà soát trùng lặp, đặt tên rõ nghĩa, kiểm tra nguyên tắc OCP, bounded memory, `BigDecimal`, defensive checks.
2. Chạy lại toàn bộ test suite để đảm bảo không làm hỏng module khác:
   ```powershell
   .\mvnw.cmd clean test
   ```

## Tiêu chí hoàn thành 1 vòng TDD
- Có đủ test cho 4 nhóm (hoặc ghi rõ lý do nếu một nhóm không áp dụng cho class đó).
- Toàn bộ test chạy độc lập 100% (không cần bật Docker/Kafka/SQL Server).
- `.\mvnw.cmd clean test` trả về `BUILD SUCCESS`.
