# Kế hoạch Thiết kế & Triển khai CashFlow — HVT Post-Audit

> **Tài liệu nguồn:** [hvt-post-audit.md](./hvt-post-audit.md) | [AGENTS.md](../AGENTS.md)
> **Trạng thái:** Hoàn tất triển khai đủ 6 Phase (port `8082`)
> **Mục tiêu SLA:** Hậu kiểm **1.000.000 giao dịch** trong khung giờ `[08:00:00, 09:00:00]`, phát hiện đủ 4 luật AML và lưu SQL Server trong **≤ 60 giây**.

---

## 1. Môi trường & Thông số Đồng bộ (Single Source of Truth)

Mọi cấu hình trong `application.yml`, `docker-compose.yml`, `README.md` và mã nguồn sẽ bám sát bảng dưới đây:

| Thành phần | Giá trị chuẩn | Biến môi trường / Ghi chú |
| --- | --- | --- |
| **Java / Build** | Java 21, Maven Wrapper (`mvnw.cmd`) | Bắt buộc biên dịch & test bằng JDK 21 |
| **Framework** | Spring Boot `4.0.x` (Spring Kafka 4.0 / Jackson 3) | `spring-boot-starter-webmvc`, `data-jpa`, `kafka`, `validation` |
| **Package gốc** | `com.cashflow` | Maven artifact: `com.cashflow:cashflow-audit` |
| **HTTP Port** | `8082` | `${SERVER_PORT:8082}` |
| **Swagger / OpenAPI** | `http://localhost:8082/swagger-ui.html` (`springdoc-openapi 3.3.0`) | Spec JSON tại `/v3/api-docs`, bật sẵn `try-it-out-enabled: true` |
| **SQL Server** | `localhost`, instance `SQL2025`, DB `cashflow_db` | `${DB_HOST:localhost}`, `${DB_INSTANCE:SQL2025}`, `${DB_NAME:cashflow_db}`, `DB_USERNAME`, `DB_PASSWORD` (**không** có default fallback password) |
| **Kafka Broker** | `localhost:9092` (KRaft mode via `docker-compose.yml`) | `${KAFKA_BOOTSTRAP_SERVERS:localhost:9092}` (internal Docker: `kafka:29092`) |
| **Kafka UI** | `http://localhost:8085` (`ghcr.io/kafbat/kafka-ui`) | Quản trị trực quan topics, 4 partitions, consumer lag & `.DLT` qua `docker-compose.yml` |
| **Kafka Topics** | `cashflow-transactions` & `cashflow-transactions.DLT` | `4` partitions, replication factor `1` (local) |
| **Consumer Group** | `cashflow-audit-group` | `concurrency = 4` (1 luồng / 1 partition) |

---

## 2. System Architecture & Data Flow

### 2.1. Kiến trúc phân tầng & Luồng dữ liệu

Hệ thống tách biệt 5 tầng độc lập: **API / Orchestration → Streaming (Kafka) → Core Processor & Bounded State → OCP Rule Engine → Persistence (SQL Server)**.

```mermaid
flowchart LR
    Client["Client / Curl"] -->|"POST /api/audit/start"| API["AuditController & GlobalExceptionHandler"]
    API -->|"Atomic RUNNING + Reload + Reset"| Orch["AuditOrchestrationService"]
    Orch -->|"202 Accepted (Async Task)"| Gen["MockTransactionGenerator (O(1) RAM)"]
    Gen -->|"key = accountId"| Prod["TransactionKafkaProducer (acks=all, idempotence)"]
    Prod -->|"4 Partitions"| Topic["Kafka: cashflow-transactions"]
    Topic -->|"Batch Listener (4 Threads)"| Cons["TransactionKafkaConsumer (ErrorHandlingDeserializer)"]
    Cons -->|"Poison Pill / Fatal Error"| DLT["Kafka: cashflow-transactions.DLT"]
    Cons -->|"List of Events"| Proc["TransactionProcessor (Zero-DB-Query Hot Path)"]
    Proc -->|"O(1) Lookup"| Cache["RuleConfigCache (Atomic Volatile Map)"]
    Proc -->|"Dedup + Account State"| State["BoundedIdempotencyStore & AccountState"]
    Proc -->|"Evaluate All Rules"| Engine["RuleEngine (OCP: List of AuditRule)"]
    Engine -->|"Alerts Micro-batch"| BatchRepo["AlertEventBatchRepository (JdbcTemplate.batchUpdate)"]
    BatchRepo -->|"Bulk Copy Insert"| DB["SQL Server: cashflow_db"]
    Proc -->|"After Flush: Update Counters -> Finalize"| BSM["BatchStateManager"]
    BSM -->|"Single Audit Summary"| AuditRepo["AuditLogRepository (JPA)"]
    AuditRepo --> DB
    Cache -.->|"Reload on Start / API"| LimitRepo["LimitConfigRepository (JPA)"]
    LimitRepo -.-> DB
```

### 2.2. Chiến lược mở rộng theo Open/Closed Principle (OCP)

- Định nghĩa interface `AuditRule`:
  ```java
  public interface AuditRule {
      RuleCode getRuleCode();
      Optional<AlertEvent> evaluate(TransactionEvent event, AccountState state, LimitConfig config);
  }
  ```
- `RuleEngine` nhận `List<AuditRule>` qua constructor injection của Spring và đọc ngưỡng từ `RuleConfigCache` trên RAM.
- 4 luật AML là 4 `@Component` độc lập, mọi phép tính tiền tệ dùng `BigDecimal` và so sánh bằng `.compareTo(...)`:
  1. **`SingleLimitRule` (`SINGLE_LIMIT`):** Chỉ xét chiều `OUT`; kích hoạt khi `amount > threshold` (`> 1.000.000.000 VND`). Cảnh báo cho **mỗi** giao dịch đơn lẻ vi phạm.
  2. **`SlidingLimitRule` (`SLIDING_LIMIT`):** Chỉ xét chiều `OUT`; nếu tài khoản chưa cảnh báo luật này trong ca và `slidingWindow60sSum > threshold` (`> 800.000.000 VND`) → đánh dấu đã cảnh báo và sinh đúng **1 cảnh báo/ca**.
  3. **`CumulativeLimitRule` (`CUMULATIVE_LIMIT`):** Chỉ xét chiều `OUT`; nếu tài khoản chưa cảnh báo luật này trong ca và `cumulativeOut > threshold` (`> 5.000.000.000 VND`) → đánh dấu đã cảnh báo và sinh đúng **1 cảnh báo/ca**.
  4. **`MuleAccountRule` (`MULE_ACCOUNT`):** Xét trên **cả `IN` và `OUT`** (đảm bảo không sót dù tiền vào/ra xen kẽ); nếu chưa cảnh báo trong ca và thỏa đồng thời:
     - `cumulativeIn >= threshold` (`>= 5.000.000.000 VND`)
     - `cumulativeOut >= threshold` (`>= 5.000.000.000 VND`)
     - `cumulativeOut >= cumulativeIn * ratioThreshold` (mặc định `0.90` đọc từ `cashflow.audit.mule-ratio-threshold`, tương đương `OUT / IN >= 90%`, dùng phép nhân `BigDecimal` để tránh lỗi làm tròn/chia thập phân vô hạn `ArithmeticException`)
     → đánh dấu đã cảnh báo và sinh đúng **1 cảnh báo/ca**.
- **Thêm luật mới:** Chỉ cần tạo class mới implement `AuditRule` và thêm bản ghi trong `LIMIT_CONFIG` — **không sửa** `RuleEngine` hay `TransactionProcessor`.

### 2.3. Bộ sinh dữ liệu giả lập (O(1) RAM Streaming)

- `MockTransactionGenerator` duyệt vòng lặp streaming `0 .. totalTransactions - 1`, đẩy trực tiếp từng `TransactionEvent` vào `Consumer<TransactionEvent>` (Kafka Producer), tuyệt đối **không** lưu `List<TransactionEvent>` 1 triệu phần tử trên RAM.
- **Dữ liệu mẫu vi phạm cài sẵn (deterministic seeded cases)** ở đầu luồng (trong khung `08:00:00 – 09:00:00`):
  - `ACC_TEST_SINGLE`: 1 giao dịch `OUT` trị giá `1.500.000.000 VND` (`08:05:00`) → kích hoạt `SINGLE_LIMIT`.
  - `ACC_TEST_SLIDING`: 3 giao dịch `OUT` × `300.000.000 VND` trong 30 giây (`08:10:00`, `08:10:15`, `08:10:30`, tổng `900M > 800M`) + 1 giao dịch `OUT` `300M` lúc `08:10:40` (kiểm chứng chỉ tạo 1 cảnh báo `SLIDING_LIMIT`).
  - `ACC_TEST_CUMULATIVE`: 10 giao dịch `OUT` × `600.000.000 VND` cách nhau 2 phút (`08:15:00` → `08:33:00`, tổng `6B > 5B`, không chạm `SINGLE`/`SLIDING`) → kích hoạt đúng 1 cảnh báo `CUMULATIVE_LIMIT`.
  - `ACC_TEST_MULE`: 10 giao dịch `IN` × `500.000.000 VND` (`5B`) và 10 giao dịch `OUT` × `500.000.000 VND` (`5B`, tỷ lệ `100% >= 90%`) cách nhau 2 phút (`08:02:00` → `08:40:00`, không vượt `> 5B` của `CUMULATIVE` và không vượt `SLIDING`) → kích hoạt thuần `MULE_ACCOUNT`.
  - Phần còn lại đến `totalTransactions`: giao dịch ngẫu nhiên giá trị nhỏ (`100.000 – 5.000.000 VND`) phân bổ trên `50.000` tài khoản trong khung `[08:00:00, 09:00:00]`.

---

## 3. Database & Performance Strategy (SQL Server)

### 3.1. Thiết kế Schema (`src/main/resources/schema.sql`)

Schema được quản lý tường minh bằng `schema.sql` dạng idempotent (`IF OBJECT_ID(...) IS NULL CREATE TABLE ...`), đặt `spring.jpa.hibernate.ddl-auto: none` và `spring.jpa.open-in-view: false`.

1. **Bảng `LIMIT_CONFIG` (Cấu hình ngưỡng động):**
   - `id BIGINT IDENTITY(1,1) PRIMARY KEY`
   - `rule_code VARCHAR(50) NOT NULL UNIQUE`
   - `threshold_amount DECIMAL(19, 2) NOT NULL`
   - `enabled BIT NOT NULL DEFAULT 1`
   - `description NVARCHAR(255) NULL`
   - `updated_at DATETIME2 NOT NULL DEFAULT SYSDATETIME()`
   - **Auto-seed:** `LimitConfigInitializer` (`ApplicationRunner`) kiểm tra lúc khởi động; nếu bảng trống thì tự động chèn 4 cấu hình mặc định (`SINGLE_LIMIT=1B`, `SLIDING_LIMIT=800M`, `CUMULATIVE_LIMIT=5B`, `MULE_ACCOUNT=5B`).

2. **Bảng `ALERT_EVENT` (Cảnh báo vi phạm):**
   - `id BIGINT IDENTITY(1,1) PRIMARY KEY`
   - `batch_name VARCHAR(100) NOT NULL`
   - `transaction_id VARCHAR(100) NOT NULL`
   - `account_id VARCHAR(100) NOT NULL`
   - `rule_code VARCHAR(50) NOT NULL`
   - `violated_amount DECIMAL(19, 2) NOT NULL`
   - `threshold_amount DECIMAL(19, 2) NOT NULL`
   - `description NVARCHAR(500) NULL`
   - `status VARCHAR(30) NOT NULL` (mặc định `OPEN`)
   - `event_timestamp DATETIME2 NOT NULL`
   - `created_at DATETIME2 NOT NULL`
   - **Indexes:**
     - `IX_ALERT_EVENT_BATCH_RULE (batch_name, rule_code)` — phục vụ truy vấn kiểm chứng theo đợt & luật.
     - `IX_ALERT_EVENT_ACCOUNT (account_id)` — tra cứu nhanh theo tài khoản.
     - `IX_ALERT_EVENT_TXN (transaction_id)` — đối chiếu theo mã giao dịch.

3. **Bảng `AUDIT_LOG` (Tổng kết đợt hậu kiểm):**
   - `id BIGINT IDENTITY(1,1) PRIMARY KEY`
   - `batch_name VARCHAR(100) NOT NULL`
   - `total_transactions BIGINT NOT NULL`
   - `total_alerts BIGINT NOT NULL`
   - `execution_time_ms BIGINT NOT NULL`
   - `tps DECIMAL(19, 2) NOT NULL`
   - `status VARCHAR(30) NOT NULL` (`SUCCESS` / `FAILED`)
   - `created_at DATETIME2 NOT NULL`
   - **Index:** `IX_AUDIT_LOG_CREATED_AT (created_at DESC)`.

### 3.2. Chiến lược Batch Insert thực thụ & Zero-DB-Query Hot Path

- **Tránh bẫy Hibernate + `IDENTITY`:** Vì `ALERT_EVENT` dùng khóa chính `IDENTITY(1,1)` và cần ghi thông lượng cao, tầng lưu cảnh báo dùng **`AlertEventBatchRepository`** với **`JdbcTemplate.batchUpdate(sql, alerts, 1000, psSetter)`** (không dùng `RETURN_GENERATED_KEYS`), kết hợp tham số **`useBulkCopyForBatchInsert=true`** trong JDBC URL SQL Server. Không cấu hình `hibernate.jdbc.batch_size` / `order_inserts` gây hiểu nhầm.
- **Lombok an toàn trên `@Entity`:** Mọi JPA Entity chỉ dùng `@Getter`, `@Setter`, `@Builder`, `@NoArgsConstructor`, `@AllArgsConstructor` — **tuyệt đối cấm `@Data`**.
- **Hot-path Zero-DB-Query:** `TransactionProcessor` đọc ngưỡng luật hoàn toàn từ `RuleConfigCache` trên RAM (`0` truy vấn DB trong vòng lặp xử lý 1 triệu giao dịch). Chỉ ghi DB theo micro-batch (cho các cảnh báo phát sinh) và ghi đúng `1` bản ghi `AUDIT_LOG` khi kết thúc đợt.
- **Connection Pool (HikariCP):** `maximum-pool-size: 10`, `minimum-idle: 4` — đủ phục vụ 4 consumer thread song song + API/config reload mà không chờ kết nối.

---

## 4. Kafka Topology & Reliability

### 4.1. Topics & Partitioning

- **Main topic:** `cashflow-transactions` — `4` partitions, `replication-factor = 1`.
- **Dead Letter Topic:** `cashflow-transactions.DLT` — `4` partitions, `replication-factor = 1`.
- **Partition Key:** `accountId` → toàn bộ giao dịch của cùng một tài khoản luôn rơi vào cùng 1 partition và được xử lý tuần tự bởi đúng 1 consumer thread (`concurrency = 4`).

### 4.2. Producer Reliability & Throughput

- `acks: all` và `enable.idempotence: true` (chống mất dữ liệu, chống trùng lặp mức broker, giữ thứ tự trong partition).
- `batch-size: 65536` (64 KB), `linger.ms: 10`, `compression-type: lz4`, `buffer-memory: 67108864` (64 MB) — đạt thông lượng đẩy 1 triệu bản ghi trong vài giây.
- **Serializer:** `DelegatingByTypeSerializer` định tuyến `byte[] -> ByteArraySerializer` và `Object -> JacksonJsonSerializer` (Spring Kafka 4.0 / Jackson 3), giúp cùng một cấu hình hỗ trợ cả gửi `TransactionEvent` và đẩy nguyên vẹn raw `byte[]` poison pill sang `.DLT`.
- **Cấm Fire-and-Forget:** `TransactionKafkaProducer.send(event)` không gọi `.get()` đồng bộ trên từng message, mà gắn `.whenComplete((res, ex) -> ...)` bất đồng bộ ghi nhận `failedCount` và `firstException`. Khi kết thúc luồng đẩy và gọi `flush()`, nếu `failedCount > 0` sẽ reset bộ đếm lỗi và ném `KafkaPublishException` để luồng async chuyển batch sang `FAILED`.

### 4.3. Consumer Reliability, Poison Pill & Commit Strategy

- `enable-auto-commit: false`, `listener.ack-mode: batch`, `listener.type: batch`, `listener.concurrency: 4`.
- `max-poll-records: 2000`, `max.poll.interval.ms: 300000` (5 phút — tránh false rebalance khi DB bận).
- **Chống Poison Pill:**
  - `key-deserializer`: `ErrorHandlingDeserializer` ủy quyền sang `StringDeserializer`.
  - `value-deserializer`: `ErrorHandlingDeserializer` ủy quyền sang `JacksonJsonDeserializer`.
  - Khai báo tường minh `spring.json.value.default.type: com.cashflow.domain.TransactionEvent` và `spring.json.use.type.headers: false`.
  - `CommonErrorHandler`: `DefaultErrorHandler` kết hợp `DeadLetterPublishingRecoverer` (đẩy record lỗi sang `<topic>.DLT` cùng partition) với `FixedBackOff` cấu hình qua `cashflow.kafka.retry.backoff-ms` (mặc định `1000`) và `cashflow.kafka.retry.max-attempts` (mặc định `2`). Lỗi `DeserializationException` được đẩy thẳng sang `.DLT` mà không làm kẹt consumer thread.
- **Restart Safety (`IDLE` Guard):** Khi ứng dụng khởi động lại mà trên Kafka vẫn còn message tồn từ đợt cũ (`BatchStateManager.status != RUNNING`), `TransactionProcessor` bỏ qua sạch micro-batch đó và ghi log `WARN`, tuyệt đối không ghi dữ liệu mồ côi vào SQL Server.

---

## 5. REST API Contract

| Method & Endpoint | Request | Response | Trạng thái & Hành vi |
| --- | --- | --- | --- |
| `POST /api/audit/start` | JSON `@Valid AuditStartRequest`:<br>- `batchName` (`@NotBlank`, `@Size(max=100)`, mặc định `"HVT-AUDIT-BATCH"`)<br>- `totalTransactions` (`@Min(1)`, `@Max(5_000_000)`, mặc định `1_000_000`) | `AuditStartResponse` (`batchName`, `status`, `expectedTransactions`, `startedAt`) | - `202 Accepted`: Khóa `RUNNING` nguyên tử, reload cache, reset state, chạy producer bất đồng bộ và trả về ngay.<br>- `409 Conflict`: Đang có đợt `RUNNING`.<br>- `400 Bad Request`: Lỗi validation / JSON sai cú pháp. |
| `GET /api/audit/status` | Không | `AuditStatusResponse` (`status`, `batchName`, `expectedTransactions`, `totalSeenCount`, `processedCount`, `skippedCount`, `alertCount`, `elapsedMs`, `tps`, `startedAt`, `completedAt`, `failureReason`) | `200 OK`: Trả tiến độ realtime của đợt hiện tại/gần nhất. |
| `GET /api/audit/config` | Không | Danh sách `LimitConfigResponse` hiện tại trên RAM cache | `200 OK`: Kiểm tra nhanh cấu hình ngưỡng đang áp dụng. |
| `POST /api/audit/config/reload` | Không | Danh sách `LimitConfigResponse` mới sau khi reload | `200 OK`: Nạp lại cấu hình từ SQL Server vào RAM theo cơ chế atomic. |

- Toàn bộ lỗi validation, JSON malformed (`400`), xung đột trạng thái (`409`) và lỗi khởi tạo (`500`) được chuẩn hóa qua `@RestControllerAdvice` (`GlobalExceptionHandler`) trả về `ApiErrorResponse`.

---

## 6. Concurrency & Failure Mode Analysis (Bắt buộc)

| # | Rủi ro / Failure Mode | Hậu quả nếu không xử lý | Giải pháp thiết kế trong CashFlow | Cách kiểm chứng (Test) |
| --- | --- | --- | --- | --- |
| 1 | **Finalization Race Condition đa luồng** | 4 consumer threads chạy song song; thread A tăng `totalSeenCount` đạt mốc 1M và gọi `tryFinalize()` trong khi thread B chưa flush xong `ALERT_EVENT` hoặc chưa cộng `alertCount`/`processedCount` → `AUDIT_LOG` bị thiếu số cảnh báo hoặc ghi trùng 2 dòng. | **Strict Visibility Order:** Mỗi thread bắt buộc thực hiện tuần tự: (1) `AlertEventBatchRepository.batchInsert(alerts)` → (2) cộng `processedCount`, `skippedCount`, `alertCount` → (3) cuối cùng mới `totalSeenCount.addAndGet(seenDelta)` và gọi `tryFinalize()`. Trong `tryFinalize()` dùng `AtomicBoolean.compareAndSet(false, true)` để đảm bảo chỉ đúng 1 thread lưu `AUDIT_LOG` và chuyển sang `COMPLETED`. | Break-test đa luồng (`ExecutorService` + `CountDownLatch`) chèn `Thread.sleep` nhân tạo trong mock DB flush; khẳng định `alertCount` chính xác 100% và `AuditLogRepository.save()` gọi đúng 1 lần. |
| 2 | **Gọi trùng `/api/audit/start` lúc đang chạy** | 2 đợt chạy đè nhau, reset state giữa chừng làm hỏng toàn bộ kết quả. | `BatchStateManager.tryStartBatch(...)` kiểm tra và chuyển trạng thái sang `RUNNING` nguyên tử (`synchronized`). Nếu đang `RUNNING`, ném `BatchAlreadyRunningException` → `GlobalExceptionHandler` trả ngay HTTP **`409 Conflict`** và không đụng vào state đợt hiện tại. | Unit test concurrency gọi `tryStartBatch` song song nhiều luồng (chỉ 1 thành công) + MockMvc test trả `409 Conflict`. |
| 3 | **Lỗi khởi tạo sau khi đã khóa `RUNNING`** | Nếu `RuleConfigCache.reload()` (DB lỗi) hoặc bước khởi chạy async ném exception sau khi chuyển sang `RUNNING`, hệ thống kẹt vĩnh viễn ở trạng thái `RUNNING` (mọi lần gọi sau đều ăn `409`). | Bọc toàn bộ bước sau `tryStartBatch()` trong `try/catch`; nếu có bất kỳ exception nào ở bước sync (`reload()`, `reset()`) hoặc trong luồng async (`producer.flush()`), bắt buộc gọi `batchStateManager.markFailed(reason)` để giải phóng trạng thái `RUNNING`. | Break-test giả lập `RuleConfigCache.reload()` ném `RuntimeException` và `producer.flush()` ném lỗi → xác nhận trạng thái chuyển về `FAILED` và đợt mới có thể chạy lại. |
| 4 | **Cửa sổ rỗng (Empty Window) khi `reload()` cache** | Gọi `map.clear()` rồi `map.put(...)` khiến consumer threads đọc đồng thời nhận `Optional.empty()` và bỏ lọt vi phạm AML. | `RuleConfigCache` giữ tham chiếu `private volatile Map<RuleCode, LimitConfig> configMap`. Hàm `reload()` dựng map cục bộ mới rồi gán nguyên tử bằng bản bất biến (`Collections.unmodifiableMap(next)`). | Break-test 1 writer gọi `reload()` 500 lần liên tục song song 4 reader đọc `getConfig()` → khẳng định 0 lần nhận `Optional.empty()`. |
| 5 | **Dữ liệu lệch thứ tự (Out-of-order) & Quá trễ trong Sliding Window 60s** | Dùng `Deque` giả định timestamp tăng dần sẽ evict sai phần tử hoặc cộng sai giao dịch quá hạn khi event đến lệch thứ tự (ví dụ `t+40s` đến trước `t+20s`, sau đó đến `t+85s`). | `SlidingWindowTracker` dùng min-heap `PriorityQueue<WindowEntry>` sắp theo `eventTimestamp` kết hợp `watermark` (timestamp lớn nhất đã thấy của tài khoản). Event có `timestamp < watermark - 60s` bị bỏ qua (quá trễ). Evict liên tục đầu heap khi `peek().timestamp < watermark - 60s`. | Break-test gửi chuỗi `t+40s → t+20s → t+85s` xác nhận `t+20s` bị loại đúng hạn; gửi event quá trễ `< watermark - 60s` xác nhận bị bỏ qua sạch. |
| 6 | **Dữ liệu ngoài khung giờ `[08:00:00, 09:00:00]` & Input bẩn** | Giao dịch lúc `07:59:59` hoặc `09:00:01` lọt vào tính toán; payload thiếu field/`amount <= 0` gây `NullPointerException` làm sập consumer. | Kiểm tra phòng thủ đầu `TransactionProcessor`: lọc `null`, `transactionId`/`accountId` rỗng/trắng, `amount == null || <= 0`, `direction == null`, `timestamp == null`, và kiểm tra biên bao gồm `[08:00:00, 09:00:00]`. Bản ghi không hợp lệ bị bỏ qua an toàn, ghi log `WARN`, tăng `skippedCount`. | Boundary & Negative test đủ 4 điểm biên `07:59:59`, `08:00:00`, `09:00:00`, `09:00:01` và toàn bộ trường hợp payload bẩn. |
| 7 | **Trùng lặp `transactionId` & Kafka Redelivery** | Giao dịch gửi trùng bị cộng dồn số dư, sinh cảnh báo trùng, hoặc kích hoạt `tryFinalize()` sớm khi Kafka redeliver. | `BoundedIdempotencyStore` kiểm tra `markIfNew(transactionId)` nguyên tử trước khi tính toán. Giao dịch trùng tăng `skippedCount`, **không** cộng dồn state, **không** sinh alert, và **không** cộng vào `totalSeenCount` (chống finalize sớm khi redelivery). | Unit test gửi trùng `transactionId` nhiều lần trên cùng/khác batch; kiểm chứng số dư & số alert không nhân đôi. |
| 8 | **Poison Pill trên Kafka** | Một bản ghi JSON hỏng làm `JsonDeserializer` ném exception vô tận, treo kẹt partition consumer. | Bọc `ErrorHandlingDeserializer` cho cả key và value, kết hợp `DefaultErrorHandler` + `DeadLetterPublishingRecoverer` đẩy nguyên vẹn `byte[]` sang `cashflow-transactions.DLT` qua `DelegatingByTypeSerializer`. | `KafkaConfigTest` xác nhận bean `NewTopic` `.DLT`, `DefaultErrorHandler`, `DeadLetterPublishingRecoverer`, và `DelegatingByTypeSerializer` hỗ trợ `byte[]`. |
| 9 | **Producer gửi lỗi bất đồng bộ** | Fire-and-forget khiến batch mất bản ghi mà không biết, consumer chờ mãi không đủ `expectedTransactions` nên batch treo vĩnh viễn. | `TransactionKafkaProducer` gắn `.whenComplete(...)` đếm lỗi và lưu nguyên nhân đầu tiên; `flush()` ném `KafkaPublishException` (đồng thời reset state lỗi) để luồng async chuyển batch sang `FAILED`. | Break-test mock `CompletableFuture.failedFuture(...)` → xác nhận `flush()` ném lỗi, lần gọi sau sạch state, và batch chuyển `FAILED`. |
| 10 | **Restart ứng dụng khi còn message tồn (`IDLE`)** | Consumer khởi động lại kéo các message tồn trên Kafka và ghi cảnh báo mồ côi vào DB khi chưa có đợt chạy nào. | `TransactionProcessor.processBatch()` kiểm tra `if (!batchStateManager.isRunning())` ở dòng đầu tiên → ghi `WARN` và bỏ qua toàn bộ micro-batch. | Break-test đẩy event vào processor ở trạng thái `IDLE` → 0 alert ghi DB, 0 thay đổi counter. |
| 11 | **Tràn bộ nhớ RAM (Unbounded Memory / OOM) & Trade-off của LRU Eviction** | `Set` chống trùng, `Map` trạng thái tài khoản hoặc heap cửa sổ trượt tăng vô hạn gây `OutOfMemoryError`. Ngược lại, nếu số tài khoản duy nhất trong ca vượt `max-accounts`, tài khoản bị LRU evict giữa ca sẽ bị reset tổng lũy kế (`CUMULATIVE_LIMIT` và `MULE_ACCOUNT`). | Áp trần kích thước cấu hình được cho mọi cấu trúc RAM: (1) `BoundedIdempotencyStore` dạng striped FIFO cache (`1.200.000` phần tử, 64 shards qua `ShardHashing`); (2) `BoundedAccountStateStore` dạng striped LRU cache giới hạn `max-accounts` (mặc định `500.000`) — **giả định vận hành:** số tài khoản hoạt động trong ca 1 giờ ≤ `max-accounts`, đồng thời ghi **`log.warn` có rate-limit** (`1, 10, 100, mỗi 1000`) kèm bộ đếm `getEvictionCount()` ngay khi bắt đầu xảy ra eviction để cảnh báo vận hành tăng `cashflow.audit.max-accounts`; (3) `SlidingWindowTracker` giới hạn `max-sliding-entries-per-account` (`10.000`); (4) `MockTransactionGenerator` streaming O(1) RAM. Toàn bộ được `clear()` sạch khi chạy đợt mới. | Unit & break-test kiểm chứng eviction chính xác trên `BoundedIdempotencyStore`, `BoundedAccountStateStore` (xác nhận `getEvictionCount()` & log `WARN` khi bắt đầu evict), `SlidingWindowTracker` và multi-batch reset. |

---

## 7. Phased TDD Roadmap

Mỗi Phase tuân thủ nghiêm ngặt quy trình: **TDD Developer (`Red → Green → Refactor`) → Break-Tester (viết test phá) → Code Reviewer (soi đối kháng độc lập)**. Toàn bộ Unit Test phải chạy độc lập 100% qua `.\mvnw.cmd clean test` (không cần Docker/SQL Server).

| Phase | Phạm vi triển khai | Nhóm Test viết trước (Red → Green) |
| --- | --- | --- |
| **Phase 1: Bootstrap, Schema & Persistence** | `pom.xml` (Java 21, Spring Boot 4.0.x), `mvnw.cmd`, `application.yml` (env secrets, `open-in-view: false`, `ddl-auto: none`), `schema.sql`, `docker-compose.yml` (Kafka KRaft); Domain DTO/Enums (`TransactionEvent`, `Direction`, `RuleCode`); JPA Entities (`LimitConfig`, `AlertEvent`, `AuditLog` — không dùng `@Data`); `LimitConfigRepository`, `AuditLogRepository`, `AlertEventBatchRepository` (`JdbcTemplate.batchUpdate`), `LimitConfigInitializer`. | - `AlertEventBatchRepositoryTest`: kiểm chứng SQL, bind tham số `BigDecimal`, bỏ qua list rỗng, batch size.<br>- `LimitConfigInitializerTest`: tự seed 4 luật khi bảng rỗng, không seed trùng khi đã có dữ liệu. |
| **Phase 2: Bounded State, Sliding Window & Atomic Cache** | `RuleConfigCache` (atomic volatile immutable swap), `BoundedIdempotencyStore` (striped bounded eviction), `SlidingWindowTracker` (min-heap + watermark + late-drop + max entries), `AccountState`. | - `RuleConfigCacheTest`: happy path, missing rule, concurrency 4 reader + 1 writer `reload()` 500 lần không bao giờ trả `empty`.<br>- `BoundedIdempotencyStoreTest`: trùng lặp, eviction đúng ngưỡng, đa luồng, `clear()`.<br>- `SlidingWindowTrackerTest`: happy, biên 60s, out-of-order (`t+40s → t+20s → t+85s`), event quá trễ, giới hạn kích thước. |
| **Phase 3: OCP Rule Engine & 4 AML Rules** | `AuditRule` interface, `RuleEngine`, `SingleLimitRule`, `SlidingLimitRule`, `CumulativeLimitRule`, `MuleAccountRule`. | - `SingleLimitRuleTest`, `SlidingLimitRuleTest`, `CumulativeLimitRuleTest`, `MuleAccountRuleTest`: Happy path, Boundary (`==` vs `>`, `89.99%` vs `90.00%`), Negative (`IN`/`OUT` sai chiều, null/disabled), once-per-shift cho luật 2–4.<br>- `RuleEngineTest`: chạy nhiều luật, bỏ qua luật `disabled`, mở rộng thêm luật thứ 5 (OCP). |
| **Phase 4: BatchStateManager & Core TransactionProcessor** | `BatchStateManager` (lifecycle, `409` atomic start, `markFailed`, strict finalize visibility order, single `AuditLog` write), `TransactionProcessor` (`IDLE` guard, defensive checks, lọc `[08:00:00, 09:00:00]`, dedup, per-account sync, flush alert trước khi cập nhật mốc finalize, reset đa đợt). | - `BatchStateManagerTest`: chuyển trạng thái, chặn gọi trùng đa luồng, finalize race test kèm độ trễ DB, rollback `FAILED`.<br>- `TransactionProcessorTest`: happy path, 4 điểm biên thời gian, payload bẩn (`null`/trắng/`<=0`), trùng `transactionId`, trạng thái `IDLE`, reset đợt 2, stress test đa luồng. |
| **Phase 5: Kafka Reliability & Streaming Generator** | `KafkaConfig` (main + `.DLT` 4 partitions, `DelegatingByTypeSerializer`, `ErrorHandlingDeserializer` + `JacksonJsonDeserializer`, `DefaultErrorHandler` + `DeadLetterPublishingRecoverer`), `TransactionKafkaProducer` (async callback + `flush()` error check), `TransactionKafkaConsumer` (batch listener), `MockTransactionGenerator` (O(1) RAM + 4 case mẫu). | - `KafkaConfigTest`: xác nhận 2 topic 4 partitions, `DefaultErrorHandler` + DLT recoverer, `DelegatingByTypeSerializer` hỗ trợ `byte[]`.<br>- `TransactionKafkaProducerTest`: partition key `accountId`, `CompletableFuture` fail bị bắt ở `flush()` và reset state lỗi.<br>- `TransactionKafkaConsumerTest`: chuyển tiếp batch.<br>- `MockTransactionGeneratorTest`: đủ số lượng, trong `[08:00, 09:00]`, dữ liệu mẫu kích hoạt đủ 4 luật AML. |
| **Phase 6: REST API, Validation, Orchestration & Docs** | `AuditStartRequest` (`@Valid`), `AuditStartResponse`, `AuditStatusResponse`, `ApiErrorResponse`, `AuditOrchestrationService`, `AuditController`, `GlobalExceptionHandler`, `README.md` đồng bộ cấu hình. | - `AuditControllerTest` (MockMvc): `202 Accepted`, `409 Conflict`, `400 Bad Request` (số `<=0`, vượt max, `batchName` rỗng/quá dài, JSON lỗi), `GET /status`, `POST /config/reload`.<br>- `AuditOrchestrationServiceTest`: lỗi `reload()` chuyển `FAILED`, lỗi async producer chuyển `FAILED`, chạy lặp đợt 1 & đợt 2 chính xác như nhau. |

---

## 8. Cấu trúc Thư mục Dự kiến

```text
cashflow-project/
├── docker-compose.yml
├── pom.xml
├── mvnw / mvnw.cmd
├── README.md
├── specs/
│   ├── hvt-post-audit.md
│   └── PLAN.md
└── src/
    ├── main/
    │   ├── java/com/cashflow/
    │   │   ├── CashFlowApplication.java
    │   │   ├── api/              # AuditController, GlobalExceptionHandler, dto/
    │   │   ├── config/           # KafkaConfig, AsyncConfig, RuleConfigCache, LimitConfigInitializer
    │   │   ├── domain/           # TransactionEvent, Direction, RuleCode, AlertStatus, AuditLogStatus, DomainConstraints, LimitConfig, AlertEvent, AuditLog
    │   │   ├── generator/        # MockTransactionGenerator
    │   │   ├── messaging/        # TransactionKafkaProducer, TransactionKafkaConsumer
    │   │   ├── processor/        # BatchStateManager, BatchRun, TransactionValidator, TransactionProcessor, AuditOrchestrationService, ErrorMessages
    │   │   ├── repository/       # LimitConfigRepository, AuditLogRepository, AlertEventBatchRepository
    │   │   ├── rule/             # AuditRule, RuleEngine, Single/Sliding/Cumulative/MuleAccountRule
    │   │   └── state/            # AccountState, SlidingWindowTracker, BoundedIdempotencyStore, BoundedAccountStateStore, ShardHashing
    │   └── resources/
    │       ├── application.yml
    │       └── schema.sql
    └── test/
        └── java/com/cashflow/ # Bộ Unit Test & Break-Test độc lập 100% tương ứng từng package
```

---

## 9. Tiêu chí Nghiệm thu Cuối cùng (Definition of Done)

1. `.\mvnw.cmd clean test` xanh 100% độc lập (không cần bật Kafka hay SQL Server).
2. Toàn bộ test phủ đủ 4 nhóm: Happy Path, Boundary/Edge, Negative/Invalid, Concurrency/Failure.
3. Kết quả từ `code-reviewer` đạt **`APPROVE`** (**0 Critical**, **0 Medium**).
4. `README.md`, `specs/PLAN.md`, `application.yml` và `docker-compose.yml` khớp 100% (cổng `8082`, DB `cashflow_db`, instance `SQL2025`, topic `cashflow-transactions` + `.DLT`, biến môi trường `DB_USERNAME`/`DB_PASSWORD`, không có default password fallback hay đường dẫn local).
