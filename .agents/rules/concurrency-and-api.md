---
description: Enforce thread-safe state lifecycle, atomic cache reload, bounded memory, and REST API validation
globs:
  - "src/main/java/**/processor/**"
  - "src/main/java/**/state/**"
  - "src/main/java/**/config/RuleConfigCache.java"
  - "src/main/java/**/api/**"
---

# Rule: Concurrency, State Management & REST API Safety

> Nguồn chuẩn duy nhất cho đồng bộ hóa đa luồng, quản lý trạng thái và REST API (`CON-01` .. `CON-06`).

## Quy tắc bắt buộc
- **`CON-01` (Strict Finalization Visibility Order):** Phải hoàn tất flush DB và cập nhật toàn bộ counter phụ thuộc (`processedCount`, `skippedCount`, `alertCount`) **trước** khi nâng mốc hoàn tất (`totalSeenCount` / `tryFinalize()`). Chốt tổng kết đúng 1 lần bằng `AtomicBoolean.compareAndSet(false, true)`.
- **`CON-02` (Atomic Cache Reload):** Khi `reload()` cấu hình trên RAM, dựng map mới cục bộ rồi swap nguyên tử qua tham chiếu `volatile` bất biến (`Collections.unmodifiableMap` / `Map.copyOf`). Nghiêm cấm `map.clear()` rồi `map.put(...)` trên cache đang được đọc song song.
- **`CON-03` (Atomic Start & Rollback on Failure):** Endpoint kích hoạt batch bất đồng bộ phải kiểm tra & chuyển `RUNNING` nguyên tử; nếu đang `RUNNING` trả ngay HTTP `409 Conflict`. Nếu bước khởi tạo sau khi khóa `RUNNING` lỗi, bắt buộc chuyển sang `FAILED` để không kẹt trạng thái.
- **`CON-04` (API Validation & Processor Defensive Checks):** Request DTO phải có Jakarta Bean Validation, Controller bắt buộc gắn `@Valid` cùng `@RestControllerAdvice` trả `400 Bad Request` có cấu trúc; tầng Core Processor kiểm tra phòng thủ (`null`, chuỗi trắng Unicode, số tiền `<= 0`, trường bắt buộc) trước khi tính toán.
- **`CON-05` (Out-of-Order Sliding Window):** Cửa sổ trượt theo thời gian phải sắp xếp theo `eventTimestamp` (min-heap `PriorityQueue` + watermark), không giả định dữ liệu đến tăng dần tuyệt đối, và loại bỏ an toàn sự kiện trễ quá hạn cửa sổ.
- **`CON-06` (Bounded Memory & Eviction Observability):** Mọi cấu trúc RAM (idempotency store, account state store, sliding window, generator) phải có trần kích thước cấu hình được từ YAML (fail-fast khi thiếu key), cơ chế eviction rõ ràng và log cảnh báo có rate-limit khi xảy ra eviction ảnh hưởng state lũy kế.
