# Rule: TDD Discipline (Test-Driven Development)

> Áp dụng cho mọi thay đổi logic nghiệp vụ, dịch vụ xử lý, cấu hình quan trọng và sửa lỗi.

## Bắt buộc (DO)
1. **Red trước khi Green:** Luôn viết Unit Test mô tả hành vi mong muốn (bao gồm cả biên lỗi) **trước** khi viết production code. Chạy test để xác nhận fail đúng nguyên nhân (chưa có implementation hoặc hành vi chưa đúng).
2. **Code tối thiểu để pass (Green):** Chỉ viết lượng production code cần thiết để toàn bộ test xanh; tránh over-engineering.
3. **Refactor an toàn:** Tối ưu cấu trúc, đặt tên, độ phức tạp sau khi test đã xanh và chạy lại toàn bộ suite để xác nhận không hồi quy.
4. **Bao phủ đủ 4 nhóm test case:**
   - **Happy path:** Luồng nghiệp vụ chuẩn.
   - **Boundary / Edge:** Giá trị ngay tại ngưỡng (`==`, `<`, `>`, đầu/cuối khung thời gian, rỗng).
   - **Negative / Invalid:** Input `null`, chuỗi trắng, số âm/`0`, sai định dạng, vượt giới hạn validation.
   - **Concurrency & Failure:** Đa luồng đồng thời, dữ liệu lệch thứ tự (out-of-order), lỗi hạ tầng (DB/Kafka/timeout).
5. **Regression test cho mọi bug:** Khi phát hiện lỗi ở bước break-test hoặc code-review, bắt buộc viết test tái hiện lỗi (Red) trước khi sửa (Green).

## Nghiêm cấm (DON'T)
- Cấm viết xong toàn bộ production code rồi mới viết test chiếu lệ chỉ để "hợp thức hóa" code đã viết.
- Cấm xóa, comment, `@Disabled` hoặc nới lỏng assertion để ép test chạy xanh.
- Cấm để Unit Test phụ thuộc vào Docker, Kafka hay SQL Server đang bật; toàn bộ Unit Test phải chạy độc lập 100% qua `.\mvnw.cmd clean test`.
