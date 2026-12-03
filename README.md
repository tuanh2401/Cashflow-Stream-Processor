# CashFlow V2 — HVT Post-Audit Engine

Hệ thống tiếp nhận và hậu kiểm **1.000.000 giao dịch** trong khung giờ `08:00:00 – 09:00:00`, phát hiện 4 luật AML (`SINGLE_LIMIT`, `SLIDING_LIMIT`, `CUMULATIVE_LIMIT`, `MULE_ACCOUNT`) qua Apache Kafka (4 partitions) và lưu kết quả vào Microsoft SQL Server (`SQL2025` / `cashflow_v2_db`).

## 1. Chạy Unit Test độc lập (không cần Docker / SQL Server)
```powershell
.\mvnw.cmd clean test
```

## 2. Chạy tích hợp End-to-End (Kafka + SQL Server)

### Bước 1: Tạo database trên SQL Server (`SQL2025`)
```sql
CREATE DATABASE cashflow_v2_db;
```

### Bước 2: Khởi động Apache Kafka (4 partitions, cổng `9092`)
```powershell
docker compose up -d
```

### Bước 3: Cấu hình biến môi trường DB và chạy ứng dụng (JDK 21)
```powershell
$env:DB_USERNAME = "sa"
$env:DB_PASSWORD = "<mat-khau-sql-server>"
.\mvnw.cmd spring-boot:run
```

### Bước 4: Kích hoạt đợt kiểm tra 1.000.000 giao dịch (Swagger UI hoặc PowerShell)
- **Swagger UI:** Mở trình duyệt tại `http://localhost:8080/swagger-ui.html`, chọn `POST /api/v1/audit/start` → `Try it out` → nhập `{"batchName": "HVT-BATCH-1", "totalTransactions": 1000000}` → `Execute`, sau đó gọi `GET /api/v1/audit/status` để xem tiến độ.

Hoặc chạy bằng PowerShell:
```powershell
# Trả HTTP 202 Accepted ngay lập tức
Invoke-RestMethod -Method Post -Uri "http://localhost:8080/api/v1/audit/start" `
  -ContentType "application/json" `
  -Body '{"batchName":"HVT-BATCH-1","totalTransactions":1000000}'

# Kiểm tra tiến độ và kết quả tổng kết
Invoke-RestMethod -Method Get -Uri "http://localhost:8080/api/v1/audit/status"
```

### Bước 5: Kiểm chứng kết quả trên SQL Server (`cashflow_v2_db`)
```sql
-- 1. Kiểm tra 4 luật cấu hình
SELECT * FROM dbo.LIMIT_CONFIG;

-- 2. Kiểm tra đủ 4 loại vi phạm từ dữ liệu mẫu
SELECT rule_code, COUNT(*) AS alert_count
FROM dbo.ALERT_EVENT
WHERE batch_name = 'HVT-BATCH-1'
GROUP BY rule_code;

-- 3. Kiểm tra bản ghi tổng kết 1.000.000 giao dịch, thời gian (<= 60.000 ms) và TPS
SELECT * FROM dbo.AUDIT_LOG ORDER BY id DESC;
```

### Bước 6: Kiểm chứng chạy lại đợt 2 (Multi-Batch Reset)
Gọi lại `POST /api/v1/audit/start` với `"batchName": "HVT-BATCH-2"` và đối chiếu kết quả trên `ALERT_EVENT` + `AUDIT_LOG` khớp hoàn toàn với đợt 1.
