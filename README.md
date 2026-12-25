# CashFlow — High-Value Transaction Post-Audit Engine

Hệ thống hậu kiểm thời gian thực **1.000.000 giao dịch** trong khung giờ `08:00:00 – 09:00:00`, phát hiện 4 hành vi bất thường/rửa tiền (AML) qua Apache Kafka và lưu kết quả vào Microsoft SQL Server trong **≤ 60 giây**.

> Tài liệu tham khảo: [AGENTS.md](./AGENTS.md) | [Đặc tả bài toán](./specs/hvt-post-audit.md) | [Thiết kế kỹ thuật](./specs/PLAN.md)

---

## 1. Kiến trúc & Công nghệ

- **Ngôn ngữ & Framework:** Java 21, Spring Boot `4.0.10` (Spring Kafka 4.0 / Jackson 3), Maven Wrapper (`mvnw.cmd`).
- **HTTP Port:** `8082` (ghi đè qua biến môi trường `SERVER_PORT`).
- **Message Broker & UI:** Apache Kafka `3.9.0` (KRaft mode) + **Kafbat Kafka UI** qua [docker-compose.yml](./docker-compose.yml):
  - Broker (host): `localhost:9092` (internal Docker listener: `kafka:29092`).
  - Kafka UI: `http://localhost:8085` (xem trực quan cluster `cashflow-local`, topics, 4 partitions, consumer lag và message trên `.DLT`).
  - Topic chính: `cashflow-transactions` (`4` partitions).
  - Dead Letter Topic: `cashflow-transactions.DLT` (`4` partitions).
  - Consumer Group: `cashflow-audit-group` (`concurrency = 4`, `ack-mode = batch`, `enable-auto-commit = false`, `ErrorHandlingDeserializer` + `DefaultErrorHandler` + `DeadLetterPublishingRecoverer`).
- **Database:** Microsoft SQL Server (`localhost\SQL2025`, database `cashflow_db`):
  - Quản lý schema tường minh bằng [schema.sql](./src/main/resources/schema.sql) (`ddl-auto: none`, `open-in-view: false`).
  - Ghi hàng loạt `ALERT_EVENT` bằng `JdbcTemplate.batchUpdate(...)` (`@Transactional`, chunk `1000`) kết hợp `useBulkCopyForBatchInsert=true`.
- **4 Luật AML mở rộng theo OCP (ngưỡng nạp sẵn vào RAM qua `RuleConfigCache`, 0 truy vấn DB trên hot-path):**
  1. `SINGLE_LIMIT`: Giao dịch `OUT` đơn lẻ `> 1.000.000.000 VND`.
  2. `SLIDING_LIMIT`: Tổng `OUT` cửa sổ trượt 60s `> 800.000.000 VND` (chịu out-of-order, cảnh báo 1 lần/ca).
  3. `CUMULATIVE_LIMIT`: Tổng `OUT` lũy kế ca `> 5.000.000.000 VND` (cảnh báo 1 lần/ca).
  4. `MULE_ACCOUNT`: Tổng `IN >= 5 tỷ`, `OUT >= 5 tỷ`, và `OUT >= 90% IN` (cảnh báo 1 lần/ca).

---

## 2. Chạy bộ Unit Test, Break-Test & Kiểm tra AI Harness (Độc lập 100%)

Không cần bật Docker/Kafka hay SQL Server:

```powershell
.\mvnw.cmd clean test
.\scripts\verify-harness.ps1
```

---

## 3. Chạy ứng dụng thực tế với Kafka + SQL Server

### Bước 1: Tạo database trên SQL Server
Tạo database trống `cashflow_db` trên instance `localhost\SQL2025` (các bảng `LIMIT_CONFIG`, `ALERT_EVENT`, `AUDIT_LOG`, index và 4 cấu hình mặc định sẽ tự động được khởi tạo khi app chạy).

### Bước 2: Khởi động Apache Kafka & Kafka UI (Docker)
```powershell
docker compose up -d
```
- Mở giao diện quản trị Kafka tại: **`http://localhost:8085`** (cluster `cashflow-local` kết nối tự động tới `kafka:29092` để giám sát topics `cashflow-transactions`, `cashflow-transactions.DLT`, 4 partitions, consumer group `cashflow-audit-group` và lag).

### Bước 3: Thiết lập biến môi trường & Chạy ứng dụng (PowerShell)
> Không hardcode mật khẩu trong [application.yml](./src/main/resources/application.yml); truyền qua biến môi trường:

```powershell
$env:DB_USERNAME = "<your_sqlserver_username>"
$env:DB_PASSWORD = "<your_sqlserver_password>"
# Tùy chọn (giá trị mặc định):
# $env:DB_HOST = "localhost"
# $env:DB_INSTANCE = "SQL2025"
# $env:DB_NAME = "cashflow_db"
# $env:SERVER_PORT = "8082"
# $env:KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"

.\mvnw.cmd spring-boot:run
```

---

## 4. Sử dụng REST API & Swagger UI (Cổng `8082`)

- **Swagger UI (test trực tiếp trên trình duyệt):** `http://localhost:8082/swagger-ui.html` (chuyển hướng tới `/swagger-ui/index.html`, bật sẵn nút `Try it out`)
- **OpenAPI 3 JSON:** `http://localhost:8082/v3/api-docs`

### Kích hoạt đợt hậu kiểm 1.000.000 giao dịch (`202 Accepted`, bất đồng bộ)
```powershell
curl.exe -X POST http://localhost:8082/api/audit/start `
  -H "Content-Type: application/json" `
  -d "{\"batchName\":\"HVT-SHIFT-08H\",\"totalTransactions\":1000000}"
```
- Nếu đang có đợt `RUNNING`, API trả ngay **`409 Conflict`**.
- Nếu payload sai validation (`totalTransactions <= 0`, `> 5.000.000`, `batchName` rỗng hoặc `> 100` ký tự, JSON lỗi), API trả **`400 Bad Request`**.

### Theo dõi tiến độ & Kết quả đợt chạy
```powershell
curl.exe http://localhost:8082/api/audit/status
```

### Xem & Reload nóng cấu hình ngưỡng từ `LIMIT_CONFIG`
```powershell
curl.exe http://localhost:8082/api/audit/config
curl.exe -X POST http://localhost:8082/api/audit/config/reload
```

---

## 5. Kiểm chứng kết quả trên SQL Server (`cashflow_db`)

```sql
SELECT * FROM dbo.LIMIT_CONFIG;
SELECT * FROM dbo.AUDIT_LOG ORDER BY created_at DESC;
SELECT batch_name, rule_code, COUNT(*) AS alert_count
FROM dbo.ALERT_EVENT
GROUP BY batch_name, rule_code
ORDER BY batch_name, rule_code;
```
