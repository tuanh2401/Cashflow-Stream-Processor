---
description: Enforce environment-based secrets, fail-fast external config, doc/config sync, and clean repo hygiene
globs:
  - "src/main/java/**"
  - "src/main/resources/application*.yml"
  - "pom.xml"
  - "docker-compose.yml"
  - "README.md"
  - "AGENTS.md"
  - "specs/**/*.md"
  - ".agents/**/*.md"
  - ".gitignore"
---

# Rule: Security, Externalized Config & Documentation Hygiene

> Nguồn chuẩn duy nhất cho bảo mật, cấu hình ngoài hóa và đồng bộ tài liệu (`SEC-01` .. `SEC-04`).

## Quy tắc bắt buộc
- **`SEC-01` (Secret & Config ngoài hóa, Fail-Fast):** Mật khẩu DB, API key, token bắt buộc đọc qua biến môi trường (ví dụ `${DB_PASSWORD:}`) và **tuyệt đối cấm** mật khẩu thật hoặc default fallback password trong `application*.yml`. Tham số vận hành/nghiệp vụ đặt tập trung tại `application.yml`, không giữ fallback ẩn trong `@Value`.
- **`SEC-02` (Đồng bộ Tài liệu & Cấu hình):** `server.port`, endpoint REST, tên DB/env vars, topic Kafka và consumer group trong `README.md` và `specs/PLAN.md` phải khớp 100% với `application.yml` và `docker-compose.yml`.
- **`SEC-03` (Đường dẫn tương đối & Cấm rò rỉ đường dẫn máy cá nhân):** Mọi liên kết nội bộ trong tài liệu Markdown dùng đường dẫn tương đối (`./...`, `../...`). Nghiêm cấm đường dẫn tuyệt đối trỏ về ổ đĩa máy cá nhân hoặc URI tệp cục bộ trong bất kỳ file nào của repo.
- **`SEC-04` (Repo sạch & Quy ước đặt tên):** `.gitignore` phải loại trừ `target/`, `.idea/`, `.vscode/`, `*.iml`, `*.log`; không commit file IDE cục bộ, secret hay hậu tố/tiền tố phiên bản bài tập vào mã nguồn/cấu hình.
