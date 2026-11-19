Kiến trúc hệ thống (System Architecture)

Hệ thống được thiết kế theo mô hình **4 Tầng phân tách trách nhiệm (Separation of Concerns)**, tuân thủ chặt chẽ nguyên lý **SOLID (OCP, DIP)**:

![Kiến trúc 4 Tầng](img/design.png)

### Chi tiết các tầng:
1. **Layer 1: Ingestion & Streaming:**
    * `MockDataGenerator`: Sinh 1.000.000 giao dịch giả lập sát thực tế (50% IN, 50% OUT) với đầy đủ kịch bản vi phạm.
    * `KafkaTransactionProducer`: Bắn tin nhắn lên Kafka, băm `accountId` làm partition key để đảm bảo dữ liệu cùng 1 tài khoản luôn đến cùng 1 partition theo đúng thứ tự thời gian.
    * `KafkaTransactionConsumer`: Cấu hình `concurrency = 4` tương ứng với 4 Partitions, giúp 4 worker threads tiêu thụ song song với hiệu năng tối đa.
2. **Layer 2: Core Processor & In-Memory State:**
    * `CashFlowProcessor`: Trái tim xử lý logic.
    * `ConcurrentHashMap<String, AccountSummary>`: Lưu trạng thái biến động số dư trong RAM.
    * **Cửa sổ trượt 60 giây (Sliding Window):** Sử dụng `ArrayDeque` với cơ chế thêm đuôi / tỉa đầu đạt độ phức tạp thời gian **$O(1)$**.
    * An toàn đa luồng (**Thread-Safety**): Cơ chế Monitor Object (`synchronized`) bảo vệ state nội bộ của từng tài khoản, không gây Race Condition.
3. **Layer 3: Rule Engine (AML Policies):**
    * Thiết kế theo **Strategy Pattern** và **Template Method**: `LimitRule` (Interface) $\to$ `AbstractLimitRule` (Đọc cấu hình động từ database).
    * Dễ dàng mở rộng cắm thêm các rule mới mà không cần sửa đổi Core Processor (Open/Closed Principle).
4. **Layer 4: Alert & Audit:**
    * Tách biệt logic kiểm toán bằng **Spring AOP** (`@AuditAlert`).
    * Ghi nhận chi tiết vụ việc vào bảng `ALERT_EVENT` và báo cáo tổng kết ca vào bảng `AUDIT_LOG` trên SQL Server.

---

## ⏱️ 3. Luồng thực thi chi tiết (Sequence Diagram)

Dưới đây là quy trình xử lý bất đồng bộ từ lúc kích hoạt API đến khi hoàn thành hậu kiểm:

![Sequence Diagram](img/FraudSequence.png)

* **Asynchronous Decoupling:** API `/api/kafka/publish` tiếp nhận lệnh, đẩy 1M giao dịch vào Kafka và giải phóng request HTTP ngay lập tức (không bắt client treo máy chờ).
* **Idempotency Aspect:** `@CheckIdempotent` tự động kiểm tra `transactionId` trên bộ đệm để loại bỏ triệt để các giao dịch trùng lặp phát sinh do mạng.

---

## 🛡️ 4. Bộ 4 Quy tắc Kiểm soát Hạn mức (Rule Engine)

| Mã Rule | Tên Quy tắc | Ngưỡng cấu hình | Mô tả nghiệp vụ |
| :--- | :--- | :--- | :--- |
| `SINGLE_LIMIT` | Hạn mức giao dịch đơn lẻ | `> 1.000.000.000 VND` | Bắt các giao dịch rút/chuyển tiền (OUT) vượt 1 tỷ đồng trong 1 lần chuyển. |
| `SLIDING_LIMIT` | Cửa sổ trượt 60 giây | `> 800.000.000 VND / 60s` | Phát hiện hành vi tẩu tán tài sản dồn dập (tổng tiền OUT vượt 800 triệu trong vòng 60 giây gần nhất). |
| `CUMULATIVE_LIMIT` | Lũy kế ca 1 giờ | `> 5.000.000.000 VND` | Kiểm soát tổng tiền OUT của một tài khoản trong toàn bộ khung giờ 8h–9h không vượt quá 5 tỷ đồng. |
| `MULE_ACCOUNT` | Tài khoản trung gian (Rửa tiền) | Inflow $\ge$ 5 tỷ, Outflow $\ge$ 90% | Bắt bài tài khoản "con la" (Money Mule): Tiền vào cực lớn và lập tức được rút/chuyển ra sạch tài khoản trong thời gian ngắn. |

---

