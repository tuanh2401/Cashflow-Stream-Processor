---
description: Enforce strict Red-Green-Refactor TDD discipline and 4-category standalone test coverage
globs:
  - "src/main/java/**"
  - "src/test/java/**"
---

# Rule: TDD Discipline (Test-Driven Development)

> Nguồn chuẩn duy nhất cho kỷ luật TDD (`TDD-01` .. `TDD-05`).

## Quy tắc bắt buộc
- **`TDD-01` (Red trước khi Green):** Viết Unit Test mô tả hành vi mong muốn (gồm cả biên lỗi) **trước** khi viết production code và chạy xác nhận fail đúng lý do logic chưa cài đặt. Không viết xong hết production code rồi mới viết test chiếu lệ.
- **`TDD-02` (Minimal Green & Safe Refactor):** Chỉ viết lượng code tối thiểu để toàn bộ test xanh; sau khi xanh mới tối ưu cấu trúc/DRY và chạy lại toàn bộ suite để đảm bảo không hồi quy.
- **`TDD-03` (Đủ 4 nhóm test case):** Bao phủ Happy Path, Boundary/Edge (`==`, `<`, `>`, biên đầu/cuối, rỗng), Negative/Invalid (`null`, chuỗi trắng, `<= 0`, sai định dạng, vượt trần), và Concurrency/Failure (đa luồng, out-of-order, lỗi hạ tầng).
- **`TDD-04` (Regression test cho mọi bug & Cấm làm yếu test):** Mọi lỗi phát hiện ở bước break-test hoặc code-review phải có regression test fail tái hiện lỗi trước khi sửa. Cấm xóa, comment, `@Disabled` hoặc nới assertion để ép test xanh.
- **`TDD-05` (Độc lập 100%):** Toàn bộ Unit Test & Break-Test phải chạy xanh hoàn toàn qua `.\mvnw.cmd clean test` mà không cần bật Docker, Kafka hay SQL Server.
