---
description: Enforce safe JPA/Hibernate entities, true SQL Server JDBC batching, and BigDecimal financial math
globs:
  - "src/main/java/**/domain/**"
  - "src/main/java/**/repository/**"
  - "src/main/java/**/rule/**"
  - "src/main/resources/schema.sql"
  - "src/main/resources/application*.yml"
---

# Rule: Spring Data JPA, Hibernate & SQL Server

> Nguồn chuẩn duy nhất cho tầng JPA/Hibernate & SQL Server (`JPA-01` .. `JPA-05`).

## Quy tắc bắt buộc
- **`JPA-01` (Lombok an toàn trên `@Entity`):** Chỉ dùng `@Getter`, `@Setter` (kèm `@Builder`, `@NoArgsConstructor`, `@AllArgsConstructor` khi cần) trên `@Entity`. Nghiêm cấm `@Data` của Lombok trên `@Entity`.
- **`JPA-02` (Batch Insert thực thụ trên SQL Server):** Với bảng dùng `IDENTITY(1,1)` ghi thông lượng cao, bắt buộc dùng `JdbcTemplate.batchUpdate(...)` (không `RETURN_GENERATED_KEYS`) kèm `useBulkCopyForBatchInsert=true` trên JDBC URL, hoặc chuyển sang `GenerationType.SEQUENCE`. Cấm cấu hình `hibernate.jdbc.batch_size` / `order_inserts` gây hiểu nhầm khi Entity dùng `GenerationType.IDENTITY`.
- **`JPA-03` (Chuẩn dữ liệu tài chính):** Mọi giá trị tiền tệ và tỷ lệ phải dùng `BigDecimal` trong Java và `DECIMAL(19, 2)` trong SQL Server; luôn so sánh bằng `.compareTo(...)` (không dùng `.equals(...)`, cấm `float`/`double`), kèm chặn exponent/scale chống `BigDecimal` DoS.
- **`JPA-04` (Hot-path Zero-DB-Query):** Không truy vấn DB bên trong vòng lặp xử lý luồng thông lượng cao; cấu hình nghiệp vụ nạp sẵn vào RAM.
- **`JPA-05` (An toàn Session & Schema):** Luôn đặt `spring.jpa.open-in-view: false`; với schema quản lý bằng `schema.sql`, đặt `spring.jpa.hibernate.ddl-auto: none` (cấm `update` hoặc `create-drop`).
