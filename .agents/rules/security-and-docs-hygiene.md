# Rule: Security & Documentation Hygiene

> Áp dụng cho mọi file cấu hình (`application*.yml`), mã nguồn, `README.md` và tài liệu trong `specs/`.

## Bắt buộc (DO)
1. **Quản lý Secret qua biến môi trường:**
   - Mật khẩu DB, API key, token phải đọc từ biến môi trường (ví dụ `${DB_PASSWORD:}`) và **không** có giá trị mật khẩu mặc định hardcode trong `application.yml`.
2. **Đồng bộ Tài liệu & Cấu hình:**
   - Mọi cổng (`server.port`), đường dẫn API, tên database, tên topic Kafka và tên biến môi trường trong `README.md` và `specs/PLAN.md` phải khớp 100% với `application.yml` và `docker-compose.yml`.
3. **Đường dẫn tương đối trong Markdown:**
   - Mọi liên kết nội bộ giữa các file tài liệu trong repo phải dùng đường dẫn tương đối (ví dụ `[hvt-post-audit.md](./hvt-post-audit.md)`).
4. **Kiểm tra sạch repo trước khi chốt:**
   - `.gitignore` phải loại trừ `target/`, `.idea/`, `.vscode/`, `*.iml`, `*.log` và không commit file cấu hình cục bộ hay secret.

## Nghiêm cấm (DON'T)
- Cấm giữ default password fallback như `${DB_PASSWORD:YourStrong@Passw0rd}` trong `application.yml`.
- Cấm để link tuyệt đối trỏ về ổ đĩa máy cá nhân (`file:///d:/...`, `C:\Users\...`) trong bất kỳ file nào của repo.
- Cấm để lệch cổng giữa `application.yml` (ví dụ `8082`) và hướng dẫn curl/Swagger trong `README.md` (ví dụ `8080`).
