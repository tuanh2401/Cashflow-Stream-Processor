# 💸 CashFlow Processor — Hệ thống Hậu kiểm Dòng tiền & Phát hiện Gian lận (AML / Fraud Detection)

Hệ thống mô phỏng kiến trúc **Event-Driven Streaming** xử lý lưu lượng lớn (**1.000.000 giao dịch/ca**) nhằm phát hiện tức thời các hành vi giao dịch bất thường và rửa tiền (Anti-Money Laundering) theo thời gian thực.

---

## 🛠️ 1. Công nghệ & Cấu trúc Dự án

* **Ngôn ngữ & Framework:** Java 21, Spring Boot 3.2.4 (Multi-module Maven), Spring AOP, Spring Data JPA.
* **Streaming & Message Broker:** Apache Kafka (KRaft mode, 4 Partitions), Spring Kafka, Kafka UI.
* **Cơ sở dữ liệu:** Microsoft SQL Server (`cashflow_db`).
* **Kiểm thử:** JUnit 5, Mockito.
* **Hạ tầng Container:** Docker & Docker Compose.

### Cấu trúc Multi-Module:
* **`base-service`**: Module lõi dùng chung chứa cấu hình Kafka (`KafkaAutoConfig`) và các Cross-cutting Concerns bằng Spring AOP (`@CheckIdempotent`, `@AuditAlert`, `@LogExecution`, `@TrackTime`).
* **`cashflow-processor`**: Module nghiệp vụ chính gồm tầng Ingestion (`MockDataGenerator`), Kafka Producer/Consumer, Core Processor (`CashFlowProcessor`), In-Memory State (`AccountSumary`), Rule Engine (4 luật AML) và Persistence (`ALERT_EVENT`, `AUDIT_LOG`, `LIMIT_CONFIG`).

---

## 🏗️ 2. Kiến trúc hệ thống (System Architecture)

Hệ thống được thiết kế theo mô hình **4 Tầng phân tách trách nhiệm (Separation of Concerns)**, tuân thủ chặt chẽ nguyên lý **SOLID (OCP, DIP)**:

![Kiến trúc 4 Tầng](img/design.png)

### Chi tiết các tầng:
1. **Layer 1: Ingestion & Streaming:**
   * `MockDataGenerator`: Sinh 1.000.000 giao dịch giả lập theo cơ chế Lazy Iterator (50% `IN`, 50% `OUT`) có cài cắm sẵn các kịch bản vi phạm.
   * `KafkaTransactionProducer`: Bắn tin nhắn lên topic `cashflow-transactions`, dùng `accountId` làm **Partition Key** để đảm bảo toàn bộ giao dịch của cùng 1 tài khoản luôn rơi vào cùng 1 Partition theo đúng thứ tự thời gian.
   * `KafkaTransactionConsumer`: Cấu hình `concurrency = 4` tương ứng với 4 Partitions, giúp 4 worker threads tiêu thụ song song với hiệu năng tối đa.
2. **Layer 2: Core Processor & In-Memory State:**
   * `CashFlowProcessor`: Bộ điều phối trung tâm (Orchestrator).
   * `ConcurrentHashMap<String, AccountSumary>`: Lưu trạng thái biến động số dư trong RAM, tránh bottleneck Disk I/O khi tính toán.
   * **Cửa sổ trượt 60 giây (Sliding Window):** Sử dụng `ArrayDeque` với cơ chế thêm đuôi / tỉa đầu đạt độ phức tạp thời gian **$O(1)$ amortized**.
   * **Thread-Safety:** Cơ chế Monitor Object (`synchronized`) bảo vệ state nội bộ của từng tài khoản, không gây Race Condition.
3. **Layer 3: Rule Engine (AML Policies):**
   * Thiết kế theo **Strategy Pattern** và **Template Method**: `LimitRule` (Interface) $\to$ `AbstractLimitRule` (Nạp cấu hình ngưỡng động từ SQL Server vào RAM lúc `@PostConstruct`).
   * Dễ dàng mở rộng cắm thêm các rule mới mà không cần sửa đổi Core Processor (Open/Closed Principle).
4. **Layer 4: Alert & Audit:**
   * Tách biệt logic log cảnh báo bằng **Spring AOP** (`@AuditAlert`).
   * Ghi nhận chi tiết vụ việc vào bảng `ALERT_EVENT` và báo cáo tổng kết ca (tổng giao dịch, tổng vi phạm, thời gian chạy, thông lượng TPS) vào bảng `AUDIT_LOG` trên SQL Server.

---

## ⏱️ 3. Luồng thực thi chi tiết (Sequence Diagram)

Dưới đây là quy trình xử lý bất đồng bộ từ lúc kích hoạt API đến khi hoàn thành hậu kiểm:

![Sequence Diagram](img/FraudSequence.png)

* **Asynchronous Decoupling:** API `/api/kafka/publish` tiếp nhận lệnh, đẩy 1M giao dịch vào Kafka và giải phóng request HTTP ngay lập tức (không bắt client treo máy chờ).
* **Idempotency Aspect:** `@CheckIdempotent` tự động kiểm tra giao dịch trùng lặp trên `ConcurrentHashMap.newKeySet()` để loại bỏ các bản ghi trùng phát sinh do retry mạng.

---

## 🛡️ 4. Bộ 4 Quy tắc Kiểm soát Hạn mức (Rule Engine)

| Mã Rule | Tên Quy tắc | Ngưỡng cấu hình | Mô tả nghiệp vụ |
| :--- | :--- | :--- | :--- |
| `SINGLE_LIMIT` | Hạn mức giao dịch đơn lẻ | `> 1.000.000.000 VND` | Bắt các giao dịch rút/chuyển tiền (`OUT`) vượt 1 tỷ đồng trong 1 lần chuyển. |
| `SLIDING_LIMIT` | Cửa sổ trượt 60 giây | `> 800.000.000 VND / 60s` | Phát hiện hành vi tẩu tán tài sản dồn dập (tổng tiền `OUT` vượt 800 triệu trong vòng 60 giây gần nhất). |
| `CUMULATIVE_LIMIT` | Lũy kế ca 1 giờ | `> 5.000.000.000 VND` | Kiểm soát tổng tiền `OUT` của một tài khoản trong toàn bộ khung giờ 8h–9h không vượt quá 5 tỷ đồng. |
| `MULE_ACCOUNT` | Tài khoản trung gian (Rửa tiền) | Inflow $\ge$ 5 tỷ, Outflow $\ge$ 90% | Bắt bài tài khoản "con la" (Money Mule): Tiền vào cực lớn và lập tức được rút/chuyển ra sạch tài khoản trong thời gian ngắn. |

---


## ✅ 5. Báo cáo Tự kiểm thử (Self-Test Summary)

Dự án đã được rà soát và kiểm thử qua các hạng mục sau:

### 5.1. Kiểm tra Build & Môi trường (JDK 21 + Maven)
* Đồng bộ `JAVA_HOME` và Maven Runner về **JDK 21** khớp với cấu hình `<java.version>21</java.version>` trong `pom.xml`, đảm bảo Lombok Annotation Processing hoạt động ổn định cả trên IDE lẫn Maven CLI.
* Lệnh `.\mvnw.cmd clean test-compile` biên dịch thành công cho cả `base-service` và `cashflow-processor` (`BUILD SUCCESS`).

### 5.2. Unit Test (JUnit 5 + Mockito — Độc lập với DB & Kafka)
* **`AccountSumaryTest`**:
  * Xác minh tính toán `totalInFlow`, `totalOutFlow`, `getNetFlow()`, `transactionCount`.
  * Xác minh thuật toán **Sliding Window 60s** (`ArrayDeque`): các giao dịch trong vòng 60s được cộng dồn chính xác, giao dịch cũ quá 60s được tỉa khỏi `slidingOutFlow60s` nhưng vẫn bảo toàn trong `totalOutFlow`.
* **`LimitRulesTest`** *(Mock `LimitConfigRepository`)*:
  * **`SingleLimitRule`**: Bắt đúng giao dịch `OUT > 1 tỷ`, bỏ qua giao dịch `IN` và giao dịch `OUT <= 1 tỷ`.
  * **`SlidingLimitRule`**: Bắt đúng hành vi rút dồn dập vượt `800 triệu / 60s` và xác minh cờ chống spam (`slidingAlertTriggered`) ngăn bắn cảnh báo lặp lại.
  * **`CumulativeLimitRule`**: Bắt đúng khi tổng rút ca vượt `5 tỷ` và xác minh cờ chống spam (`cumulativeAlertTriggered`).
  * **`MuleAccountRule`**: Xác minh đủ 3 điều kiện (Inflow $\ge 5$ tỷ, Outflow $\ge 5$ tỷ, tỷ lệ rút $\ge 90\%$), không bắt nhầm khi tỷ lệ rút chưa đạt ngưỡng.
* **`IdempotencyAspectTest`** *(Mock `ProceedingJoinPoint`)*:
  * Xác minh giao dịch mới được cho qua (`proceed()` chạy 1 lần), giao dịch trùng lặp bị chặn lại (`return null`).

### 5.3. Kiểm thử End-to-End (Docker Kafka + SQL Server)
* **Hạ tầng:** Khởi động thành công `cashflow-kafka` (4 Partitions) và `cashflow-kafka-ui` qua `docker-compose up -d`; cấu hình đủ 4 rule `ACTIVE` trong bảng `LIMIT_CONFIG` trên SQL Server (`cashflow_db`).
* **Luồng 1.000.000 giao dịch:** Kích hoạt thành công API `GET /api/kafka/publish?count=1000000`, 4 luồng Consumer xử lý song song hết 1.000.000 giao dịch, ghi nhận đúng các tài khoản vi phạm vào bảng `ALERT_EVENT` và lưu kết quả tổng kết ca vào bảng `AUDIT_LOG`.

