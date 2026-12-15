# Rule: Concurrency, State Management & REST API Safety

> Áp dụng cho mọi thành phần dùng chung đa luồng, bộ nhớ đệm trên RAM, thuật toán cửa sổ thời gian và tầng REST Controller.

## Bắt buộc (DO)
1. **Thứ tự Visibility khi chốt tổng kết (Finalization Race Prevention):**
   - Khi nhiều luồng cùng xử lý và chốt kết quả đợt chạy, phải cập nhật toàn bộ dữ liệu phụ thuộc (flush DB, cộng `alertCount`, `processedCount`) **trước** khi nâng mốc hoàn tất (`totalSeenCount` / điều kiện `tryFinalize()`).
   - Mọi thao tác chốt 1 lần phải dùng cơ chế atomic (`AtomicBoolean.compareAndSet(false, true)`).
2. **Atomic Cache Reload:**
   - Khi nạp lại cấu hình trên RAM (`reload()`), phải dựng map mới cục bộ rồi thay thế nguyên tử qua tham chiếu `volatile` bất biến (`this.cache = Map.copyOf(next)`).
3. **Chặn gọi trùng tác vụ đang chạy:**
   - Endpoint kích hoạt job/batch bất đồng bộ phải kiểm tra & chuyển trạng thái sang `RUNNING` một cách **nguyên tử** (`synchronized` / CAS). Nếu đang `RUNNING`, trả về HTTP `409 Conflict` ngay lập tức.
   - Nếu bước khởi tạo sau khi khóa trạng thái `RUNNING` bị lỗi, bắt buộc chuyển trạng thái về `FAILED` để không kẹt vĩnh viễn.
4. **Validation & Defensive Checks:**
   - Mọi Request DTO phải có Jakarta Bean Validation (`@Min`, `@Max`, `@Size`, `@NotBlank`, ...) và Controller bắt buộc gắn `@Valid` kèm `@RestControllerAdvice` trả `400 Bad Request` có cấu trúc rõ ràng.
   - Tầng Core Processor bắt buộc kiểm tra phòng thủ (`null`, chuỗi rỗng, số tiền `<= 0`, `direction == null`) trước khi tính toán.
5. **Sliding Window chịu được Out-of-Order:**
   - Cấu trúc cửa sổ trượt theo thời gian phải duy trì thứ tự theo `eventTimestamp` (ví dụ min-heap `PriorityQueue` kèm watermark tài khoản) thay vì giả định dữ liệu luôn đến tăng dần tuyệt đối; bỏ qua sự kiện trễ đã quá hạn cửa sổ.
6. **Bounded Memory:**
   - Mọi tập chống trùng (idempotency store) và bộ đệm trên RAM đều phải có giới hạn kích thước tối đa cấu hình được và cơ chế eviction rõ ràng.

## Nghiêm cấm (DON'T)
- Cấm gọi `map.clear()` rồi `map.put(...)` trên cache đang được nhiều luồng đọc đồng thời.
- Cấm tăng bộ đếm kích hoạt finalize trước khi flush kết quả DB của micro-batch đó.
- Cấm thêm dependency `spring-boot-starter-validation` mà bỏ trống constraint hoặc quên `@Valid`.
