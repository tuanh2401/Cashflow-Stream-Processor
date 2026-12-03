# PLAN.md — Thiết kế & Lộ trình Triển khai CashFlow V2 (HVT Post-Audit)

> Tài liệu này được thiết kế dựa trên [AGENTS.md](file:///d:/thuctap/cashflow-project/AGENTS.md) và [hvt-post-audit.md](file:///d:/thuctap/cashflow-project/specs/hvt-post-audit.md).
> Mục tiêu: Xử lý **1.000.000 giao dịch** trong khung giờ `[08:00:00, 09:00:00]`, phát hiện 4 luật AML và lưu kết quả vào SQL Server trong **≤ 60 giây**.

---

## 1. Kiến trúc Hệ thống (System Architecture)

Hệ thống được thiết kế theo mô hình **Event-Driven Streaming Pipeline** tách tầng rõ ràng, tối ưu cho thông lượng cao (High-Throughput) và không truy vấn DB trong vòng lặp xử lý chính (Hot-path):

```
┌─────────────────────────┐
│   REST API Controller   │  POST /api/v1/audit/start  ──► Trả HTTP 202 Accepted ngay lập tức
└────────────┬────────────┘
             │ Async (@Async Executor)
             ▼
┌─────────────────────────┐
│ Mock Streaming Generator│  Sinh tuần tự 1.000.000 events (không giữ trên RAM)
└────────────┬────────────┘
             ▼
┌─────────────────────────┐
│ TransactionKafkaProducer│  Đẩy Kafka: key = accountId (4 partitions) | batch.size + lz4
└────────────┬────────────┘
             │ Topic: hvt-transactions (4 partitions)
             ▼
┌─────────────────────────────────────────────────────────────────────────┐
│              Kafka Batch Consumer (concurrency = 4)                     │
│  Mỗi Partition ↔ 1 Thread cố định ──► Đảm bảo thứ tự theo accountId    │
│                                                                         │
│  1. TimeWindowFilter: Lọc khung giờ [08:00:00, 09:00:00] (cấu hình)  │
│  2. IdempotencyGuard: Kiểm tra trùng transactionId (Bounded RAM)       │
│  3. RuleEngine (OCP): Chạy 4 luật AML trên RAM (RuleConfigCache)        │
│  4. AlertBatchBuffer: Gom batch ghi JPA saveAll xuống SQL Server        │
└────────────┬───────────────────────────────────────┬────────────────────┘
             │ JPA Batch Insert (Hibernate)          │ Khi hoàn tất đợt
             ▼                                       ▼
┌─────────────────────────┐             ┌─────────────────────────┐
│   SQL Server (SQL2025)  │             │   SQL Server (SQL2025)  │
│      ALERT_EVENT        │             │        AUDIT_LOG        │
└─────────────────────────┘             └─────────────────────────┘
```

### Các quyết định kiến trúc trọng tâm (Key Design Decisions)
1. **An toàn đa luồng & Thứ tự giao dịch:** Topic Kafka có **4 partitions**, Producer gắn `key = accountId`. Consumer chạy với `concurrency = 4` (1 thread/partition) và `listener.type = batch`. Toàn bộ giao dịch của cùng một `accountId` luôn vào đúng 1 partition và được xử lý tuần tự bởi đúng 1 thread → **không cần lock trên từng tài khoản, không xảy ra race condition**.
2. **Hot-path Zero-DB-Query & Chuẩn tài chính (`BigDecimal`):**
   - Bảng `LIMIT_CONFIG` được nạp sẵn vào RAM (`RuleConfigCache`) khi khởi động và làm mới khi bắt đầu đợt mới.
   - Toàn bộ kiểu tiền tệ trên DTO, `AccountState`, Rule và DB đều dùng `BigDecimal` / `DECIMAL(19,2)` theo chuẩn tài chính (luôn dùng `compareTo(...)` khi so sánh ngưỡng); `timestamp` dùng epoch milliseconds (`long`) trong `AccountState` để tối ưu tính toán cửa sổ trượt.
3. **Ghi DB với Spring Data JPA:** Dùng `JpaRepository.saveAll(...)` kết hợp cấu hình `hibernate.jdbc.batch_size=2000` và `hibernate.order_inserts=true` (và tham số driver SQL Server `useBulkCopyForBatchInsert=true`).
4. **Quản lý bộ nhớ (Bounded Memory):**
   - Bộ sinh dữ liệu Mock dùng vòng lặp streaming, không lưu danh sách 1 triệu object trong RAM.
   - `SLIDING_LIMIT` dùng `ArrayDeque` / ring-buffer và dọn các giao dịch quá 60 giây ngay khi có giao dịch mới.
   - `seenTransactionIds` có cơ chế giới hạn kích thước tối đa trên RAM (Bounded Cache/Ring-Buffer theo `max-seen-ids` cấu hình, tự động loại bỏ ID cũ nhất khi vượt ngưỡng) để không bao giờ tràn bộ nhớ.
   - `BatchStateManager.reset()` xóa sạch toàn bộ state tài khoản và tập `seenTransactionIds` mỗi khi kích hoạt đợt mới.

---

## 2. Cấu trúc Thư mục & Package

```text
cashflow-project/
├── .gitignore                                  # Chuẩn Java/Maven/IntelliJ/VSCode
├── .mvn/wrapper/
├── mvnw.cmd
├── pom.xml
├── docker-compose.yml                          # Apache Kafka (4 partitions)
├── AGENTS.md
├── PLAN.md
├── specs/
│   └── hvt-post-audit.md
└── src/
    ├── main/
    │   ├── java/com/cashflow/v2/
    │   │   ├── CashFlowV2Application.java
    │   │   ├── config/
    │   │   │   ├── AsyncConfig.java            # ThreadPool cho Producer chạy ngầm
    │   │   │   ├── KafkaConfig.java            # Topic 4 partitions, Batch ConsumerFactory
    │   │   │   └── RuleConfigCache.java        # Nạp LIMIT_CONFIG vào RAM + seed mặc định
    │   │   ├── domain/
    │   │   │   ├── model/
    │   │   │   │   ├── Direction.java          # IN, OUT
    │   │   │   │   ├── RuleCode.java           # SINGLE_LIMIT, SLIDING_LIMIT, CUMULATIVE_LIMIT, MULE_ACCOUNT
    │   │   │   │   ├── TransactionEvent.java   # Record/DTO sự kiện giao dịch
    │   │   │   │   ├── LimitConfig.java        # Cấu hình ngưỡng luật
    │   │   │   │   ├── AlertEvent.java         # Thực thể cảnh báo vi phạm
    │   │   │   │   └── AuditLog.java           # Thực thể tổng kết đợt chạy
    │   │   │   └── state/
    │   │   │       └── AccountState.java       # Trạng thái lũy kế + sliding window trên RAM
    │   │   ├── rule/
    │   │   │   ├── AmlRule.java                # Interface mở rộng theo OCP
    │   │   │   ├── RuleEngine.java             # Điều phối danh sách List<AmlRule>
    │   │   │   └── impl/
    │   │   │       ├── SingleLimitRule.java
    │   │   │       ├── SlidingLimitRule.java
    │   │   │       ├── CumulativeLimitRule.java
    │   │   │       └── MuleAccountRule.java
    │   │   ├── repository/
    │   │   │   ├── LimitConfigRepository.java
    │   │   │   ├── AlertEventRepository.java   # Spring Data JPA Repository
    │   │   │   └── AuditLogRepository.java
    │   │   ├── service/
    │   │   │   ├── BatchStateManager.java      # Quản lý state, idempotency, counters, reset()
    │   │   │   ├── TransactionProcessor.java   # Lọc khung giờ, chống trùng, gọi RuleEngine, flush DB
    │   │   │   └── MockTransactionGenerator.java # Sinh 1M giao dịch streaming + mẫu vi phạm
    │   │   ├── messaging/
    │   │   │   ├── TransactionKafkaProducer.java # Đẩy TransactionEvent vào Kafka (key = accountId)
    │   │   │   └── TransactionKafkaConsumer.java # Batch listener (concurrency = 4)
    │   │   └── api/
    │   │       ├── AuditController.java        # POST /api/v1/audit/start, GET /api/v1/audit/status
    │   │       └── dto/
    │   │           ├── AuditStartRequest.java
    │   │           └── AuditStatusResponse.java
    │   └── resources/
    │       ├── application.yml                 # Cấu hình Kafka, SQL Server (env vars)
    │       └── schema.sql                      # DDL tạo 3 bảng SQL Server
    └── test/
        └── java/com/cashflow/v2/
            ├── rule/
            │   ├── SingleLimitRuleTest.java
            │   ├── SlidingLimitRuleTest.java
            │   ├── CumulativeLimitRuleTest.java
            │   ├── MuleAccountRuleTest.java
            │   └── RuleEngineTest.java
            ├── service/
            │   ├── TransactionProcessorTest.java
            │   ├── BatchStateManagerTest.java
            │   └── MockTransactionGeneratorTest.java
            └── api/
                └── AuditControllerTest.java
```

---

## 3. Cấu trúc Bảng Cơ sở Dữ liệu (SQL Server)

Database: `cashflow_v2_db` trên instance `SQL2025`.

### 3.1. Bảng `LIMIT_CONFIG`
Lưu cấu hình ngưỡng các luật AML; tự động seed 4 dòng mặc định nếu bảng trống.

| Cột | Kiểu dữ liệu (SQL Server) | Ràng buộc | Mô tả |
|---|---|---|---|
| `id` | `BIGINT` | `IDENTITY(1,1) PRIMARY KEY` | Khóa chính |
| `rule_code` | `VARCHAR(50)` | `NOT NULL UNIQUE` | Mã luật (`SINGLE_LIMIT`, ...) |
| `threshold_amount` | `DECIMAL(19,2)` | `NOT NULL` | Ngưỡng tiền (VND) |
| `window_seconds` | `INT` | `NULL` | Cửa sổ trượt (60s cho `SLIDING_LIMIT`) |
| `ratio_percent` | `INT` | `NULL` | Tỷ lệ % (90 cho `MULE_ACCOUNT`) |
| `enabled` | `BIT` | `NOT NULL DEFAULT 1` | Bật/tắt luật |
| `description` | `NVARCHAR(255)` | `NULL` | Mô tả luật |
| `updated_at` | `DATETIME2` | `NOT NULL DEFAULT SYSUTCDATETIME()` | Thời gian cập nhật |

### 3.2. Bảng `ALERT_EVENT`
Lưu chi tiết các giao dịch/tài khoản vi phạm.

| Cột | Kiểu dữ liệu (SQL Server) | Ràng buộc | Mô tả |
|---|---|---|---|
| `id` | `BIGINT` | `IDENTITY(1,1) PRIMARY KEY` | Khóa chính |
| `batch_name` | `VARCHAR(100)` | `NOT NULL` | Tên/mã đợt chạy |
| `transaction_id` | `VARCHAR(64)` | `NOT NULL` | Mã giao dịch kích hoạt cảnh báo |
| `account_id` | `VARCHAR(64)` | `NOT NULL` | Mã tài khoản vi phạm |
| `rule_code` | `VARCHAR(50)` | `NOT NULL` | Mã luật vi phạm |
| `violated_amount` | `DECIMAL(19,2)` | `NOT NULL` | Số tiền thực tế vi phạm (VND) |
| `threshold_amount` | `DECIMAL(19,2)` | `NOT NULL` | Ngưỡng cấu hình tại thời điểm kiểm tra |
| `description` | `NVARCHAR(500)` | `NULL` | Diễn giải chi tiết vi phạm |
| `status` | `VARCHAR(30)` | `NOT NULL DEFAULT 'OPEN'` | Trạng thái cảnh báo |
| `event_timestamp` | `DATETIME2` | `NOT NULL` | Thời điểm phát sinh giao dịch |
| `created_at` | `DATETIME2` | `NOT NULL DEFAULT SYSUTCDATETIME()` | Thời điểm ghi nhận |

*Index:* `IX_ALERT_EVENT_BATCH (batch_name)`, `IX_ALERT_EVENT_ACCOUNT (account_id, rule_code)`.

### 3.3. Bảng `AUDIT_LOG`
Lưu tổng kết mỗi đợt hậu kiểm.

| Cột | Kiểu dữ liệu (SQL Server) | Ràng buộc | Mô tả |
|---|---|---|---|
| `id` | `BIGINT` | `IDENTITY(1,1) PRIMARY KEY` | Khóa chính |
| `batch_name` | `VARCHAR(100)` | `NOT NULL` | Tên/mã đợt chạy |
| `total_processed` | `BIGINT` | `NOT NULL` | Tổng số giao dịch hợp lệ đã xử lý |
| `total_alerts` | `BIGINT` | `NOT NULL` | Tổng số cảnh báo vi phạm |
| `execution_time_ms` | `BIGINT` | `NOT NULL` | Tổng thời gian thực thi (ms) |
| `tps` | `DECIMAL(12,2)` | `NOT NULL` | Thông lượng (transactions/sec) |
| `status` | `VARCHAR(30)` | `NOT NULL` | `RUNNING` / `SUCCESS` / `FAILED` |
| `created_at` | `DATETIME2` | `NOT NULL DEFAULT SYSUTCDATETIME()` | Thời điểm kết thúc |

---

## 4. Thuật toán Xử lý Giao dịch & 4 Luật AML

### 4.1. Tiền xử lý (Pre-processing Pipeline)
Với mỗi `TransactionEvent` nhận được:
1. **Lọc khung giờ (mặc định `[08:00:00, 09:00:00]`, cấu hình trong `application.yml`):**
   - Kiểm tra `LocalTime` của `event.timestamp` theo cặp cấu hình `audit.time-window.start` (mặc định `08:00:00`) và `audit.time-window.end` (mặc định `09:00:00`).
   - Nếu nằm ngoài khung giờ → ghi log cảnh báo (`WARN`) và bỏ qua (không cộng dồn số dư, không tính vào `total_processed`, không làm lỗi luồng).
2. **Chống trùng lặp (Idempotency với Bounded RAM):**
   - Kiểm tra `transactionId` qua cấu trúc giới hạn kích thước tối đa (`BoundedIdempotencyStore`, sharded theo hash với ngưỡng `audit.idempotency.max-size` cấu hình trong `application.yml`, tự động evict phần tử cũ nhất theo FIFO/LRU khi vượt giới hạn để không bao giờ tràn bộ nhớ).
   - Nếu `transactionId` đã tồn tại → bỏ qua ngay lập tức.
3. **Cập nhật trạng thái tài khoản (`AccountState`):**
   - Lấy hoặc tạo mới `AccountState` cho `accountId` (mỗi partition sở hữu một tập tài khoản riêng nhờ Kafka key = `accountId`).
   - Nếu `direction == IN`: `totalIn = totalIn.add(amount)`.
   - Nếu `direction == OUT`: `totalOut = totalOut.add(amount)`.
4. **Đánh giá qua `RuleEngine` (OCP):**
   - Duyệt danh sách `List<AmlRule>`, chỉ chạy các luật đang `enabled = true` trong `RuleConfigCache`.

### 4.2. Thuật toán 4 Luật AML (sử dụng `BigDecimal` + `compareTo`)

1. **`SINGLE_LIMIT` (Vượt hạn mức đơn lẻ):**
   - Điều kiện: `event.direction() == Direction.OUT && event.amount().compareTo(config.thresholdAmount()) > 0` (mặc định `1_000_000_000`).
   - Cảnh báo: Phát sinh `AlertEvent` cho mọi giao dịch đơn lẻ vượt ngưỡng.
   - Độ phức tạp: $O(1)$.

2. **`SLIDING_LIMIT` (Rút dồn dập trong 60 giây):**
   - Cấu trúc dữ liệu trong `AccountState`: `ArrayDeque<SlidingEntry(long timestampMs, BigDecimal amount)>` + biến duy trì `BigDecimal slidingOutSum` + cờ `boolean slidingAlerted`.
   - Thuật toán khi nhận giao dịch `OUT`:
     1. Nếu `slidingAlerted == true` → return ngay (mỗi tài khoản chỉ cảnh báo 1 lần trong ca).
     2. Thêm `(eventTimeMs, amount)` vào cuối `deque` và cộng `slidingOutSum = slidingOutSum.add(amount)`.
     3. Loại bỏ các phần tử ở đầu `deque` có `eventTimeMs - entry.timestampMs > windowSeconds * 1000L` (60.000 ms), đồng thời trừ `slidingOutSum = slidingOutSum.subtract(entry.amount)`.
     4. Nếu `slidingOutSum.compareTo(config.thresholdAmount()) > 0` (mặc định `800_000_000`): đặt `slidingAlerted = true` và trả về `AlertEvent` với `violatedAmount = slidingOutSum`.
   - Độ phức tạp: $O(1)$ khấu hao (amortized) trên mỗi giao dịch; bộ nhớ luôn bị chặn bởi cửa sổ 60s.

3. **`CUMULATIVE_LIMIT` (Vượt lũy kế ca 1 giờ):**
   - Điều kiện khi nhận giao dịch `OUT`:
     - Nếu `!state.isCumulativeAlerted() && state.getTotalOut().compareTo(config.thresholdAmount()) > 0` (mặc định `5_000_000_000`):
       - Đặt `cumulativeAlerted = true` và trả về `AlertEvent` với `violatedAmount = state.getTotalOut()`.
   - Độ phức tạp: $O(1)$.

4. **`MULE_ACCOUNT` (Tài khoản trung gian rửa tiền):**
   - Đánh giá trên **cả giao dịch `IN` và `OUT`** (vì giao dịch `IN` đến sau có thể làm `totalIn` đạt ngưỡng `>= 5 tỷ` trong khi `totalOut` đã `>= 5 tỷ`, hoặc ngược lại).
   - Điều kiện:
     - `!state.isMuleAlerted()`
     - `totalIn.compareTo(thresholdAmount) >= 0` (mặc định `5_000_000_000`)
     - `totalOut.compareTo(thresholdAmount) >= 0` (mặc định `5_000_000_000`)
     - Tỷ lệ rút/nhận `>= 90%`: kiểm tra chính xác bằng `totalOut.multiply(BigDecimal.valueOf(100)).compareTo(totalIn.multiply(BigDecimal.valueOf(ratioPercent))) >= 0`.
   - Khi thỏa mãn: đặt `muleAlerted = true` và trả về `AlertEvent` với `violatedAmount = totalOut`.
   - Độ phức tạp: $O(1)$.

---

## 5. Lộ trình Triển khai theo từng Phase

- **Phase 1: Khởi tạo Project, Hạ tầng & Cấu hình**
  - Tạo `.gitignore` chuẩn Java/Maven/IntelliJ/VSCode (ignore `target/`, `.idea/`, `.vscode/`, `*.iml`, v.v.).
  - Tạo `pom.xml` (Java 21, Spring Boot 3.2.x, Kafka, Spring Data JPA, MSSQL, JUnit 5, Mockito) và Maven Wrapper (`mvnw.cmd`).
  - Tạo `docker-compose.yml` cho Kafka (cấu hình 4 partitions).
  - Tạo `application.yml` (dùng biến môi trường cho SQL Server `SQL2025`/`cashflow_v2_db`, cấu hình khung giờ `08:00:00–09:00:00` và giới hạn `max-seen-ids`) và `schema.sql` (`DECIMAL(19,2)` cho các cột tiền tệ).

- **Phase 2: Domain Models, Cache Cấu hình & Tầng Repository**
  - Tạo các JPA Entity & domain models (`TransactionEvent`, `Direction`, `RuleCode`, `LimitConfig`, `AlertEvent`, `AuditLog`, `AccountState`).
  - Tạo `LimitConfigRepository`, `AlertEventRepository`, `AuditLogRepository` (`JpaRepository`).
  - Tạo `RuleConfigCache` (nạp `LIMIT_CONFIG` vào RAM khi khởi động, tự động seed 4 luật nếu bảng trống).

- **Phase 3: Core AML Rule Engine (4 Luật + OCP) & Unit Test**
  - Xây dựng `AmlRule`, `RuleEngine` và 4 class luật (`SingleLimitRule`, `SlidingLimitRule`, `CumulativeLimitRule`, `MuleAccountRule`).
  - Viết Unit Test đầy đủ (JUnit 5 + Mockito) cho từng luật, trường hợp biên, cửa sổ trượt 60s, cảnh báo 1 lần/ca, và tính mở rộng OCP.

- **Phase 4: Xử lý Streaming, Chống trùng lặp & Đa đợt (Multi-Batch)**
  - Xây dựng `BatchStateManager` (quản lý state theo đợt, idempotency `transactionId` giới hạn kích thước tối đa trên RAM, bộ đếm atomic, `reset()` sạch cho đợt mới).
  - Xây dựng `TransactionProcessor` (lọc khung giờ cấu hình mặc định `08:00–09:00` + log WARN nếu ngoài giờ, idempotency, gọi `RuleEngine`, buffer ghi batch `ALERT_EVENT`, ghi `AUDIT_LOG` khi hoàn tất).
  - Xây dựng `TransactionKafkaConsumer` (`@KafkaListener` batch mode, `concurrency = 4`).
  - Viết Unit Test cho lọc khung giờ, chống trùng `transactionId`, giới hạn kích thước `seenTransactionIds`, và reset multi-batch.

- **Phase 5: Bộ sinh dữ liệu Mock Streaming, Kafka Producer & REST API Bất đồng bộ**
  - Xây dựng `TransactionKafkaProducer` (package `messaging/`) gửi `TransactionEvent` vào Kafka với `key = accountId` và `AsyncConfig` cho luồng chạy ngầm.
  - Xây dựng `MockTransactionGenerator` sinh 1.000.000 giao dịch trong `[08:00:00, 09:00:00]` theo luồng (không giữ trên RAM), cài sẵn dữ liệu mẫu vi phạm cho cả 4 luật, gọi sang `TransactionKafkaProducer`.
  - Xây dựng `AuditController` (`POST /api/v1/audit/start` trả về `202 Accepted` ngay lập tức, `GET /api/v1/audit/status` xem tiến độ) và `CashFlowV2Application`.
  - Viết Unit Test cho Generator và Controller (`MockMvc`).

- **Phase 6: Kiểm thử Toàn diện & Nghiệm thu**
  - Chạy `.\mvnw.cmd clean test` đảm bảo 100% Unit Test xanh độc lập.
  - Hướng dẫn chạy tích hợp với Docker Kafka + SQL Server (`SQL2025`), kiểm chứng hiệu năng `≤ 60 giây` cho 1.000.000 giao dịch, kiểm tra đủ 4 loại vi phạm và chạy lại đợt 2.
