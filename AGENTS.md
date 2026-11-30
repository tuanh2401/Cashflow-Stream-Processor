# AGENTS.md — Quy tắc dự án CashFlow V2

> AI Agent PHẢI đọc toàn bộ file này và các file trong `specs/` trước khi đề xuất thiết kế hoặc viết code.

## 1. Môi trường & Công nghệ bắt buộc
- **Ngôn ngữ:** Java 21 (máy có nhiều bản JDK, cần đảm bảo build chạy bằng JDK 21).
- **Framework:** Spring Boot 3.2.x, Maven (kèm Maven Wrapper `mvnw.cmd`).
- **Message Broker:** Apache Kafka (`localhost:9092`, 4 partitions) + cung cấp `docker-compose.yml`.
- **Database:** Microsoft SQL Server (`localhost`, instance `SQL2025`, database `cashflow_v2_db`).
    - KHÔNG hardcode username/password thật trong file cấu hình; dùng biến môi trường (có fallback dev local).

## 2. Nguyên tắc Kiến trúc & Code Quality
- **Tách tầng rõ ràng:** Tầng nhận/sinh dữ liệu → Streaming (Kafka) → Xử lý chính → Luật kiểm tra → Lưu DB.
- **Dễ mở rộng (OCP):** Mỗi luật kiểm tra phải tách riêng để sau này thêm luật mới không phải sửa code điều phối chính.
- **An toàn đa luồng & Đúng thứ tự:** Khi Consumer chạy song song nhiều luồng, các giao dịch của cùng một tài khoản phải luôn được xử lý đúng thứ tự và không bị race condition.
- **Hiệu năng (Hot-path):** Không truy vấn DB trong vòng lặp tính toán 1 triệu giao dịch. Cấu hình ngưỡng luật phải nạp sẵn vào RAM lúc khởi động.
- **Quản lý bộ nhớ:** Không để cấu trúc dữ liệu trên RAM phình to vô hạn gây tràn bộ nhớ.

## 3. Quy trình làm việc của Agent
1. **Không code ngay:** Đọc xong `AGENTS.md` và `specs/`, phải viết kế hoạch chi tiết vào `PLAN.md` rồi dừng lại chờ tôi duyệt.
2. **Làm từng bước (Phase):** Chỉ code từng phase sau khi được duyệt; xong mỗi phase phải báo cáo các file đã tạo/sửa.
3. **Kiểm thử bắt buộc:** Mọi logic tính toán và luật nghiệp vụ đều phải có Unit Test (JUnit 5 + Mockito) chạy độc lập hoàn toàn (không cần bật Kafka hay SQL Server).
4. **Định nghĩa "Xong":** Chỉ báo hoàn thành khi `.\mvnw.cmd clean test` chạy xanh toàn bộ không lỗi.