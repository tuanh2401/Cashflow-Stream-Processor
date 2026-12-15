# Rule: Spring Data JPA, Hibernate & SQL Server

> Áp dụng cho mọi Entity, Repository, cấu hình datasource/JPA và thao tác đọc/ghi SQL Server.

## Bắt buộc (DO)
1. **Lombok an toàn cho JPA Entity:** Chỉ dùng `@Getter` và `@Setter` (kèm `@Builder`, `@NoArgsConstructor`, `@AllArgsConstructor` khi cần) trên `@Entity`. Không để Lombok sinh `equals`/`hashCode`/`toString` trên toàn bộ field của Entity.
2. **Batch Insert thực thụ trên SQL Server:**
   - Khi bảng dùng khóa chính `IDENTITY(1,1)` và cần ghi số lượng lớn (high-throughput), **bắt buộc** dùng `JdbcTemplate.batchUpdate(...)` (không kèm `RETURN_GENERATED_KEYS`) kết hợp `useBulkCopyForBatchInsert=true` trên JDBC URL, **hoặc** chuyển sang `GenerationType.SEQUENCE` với `allocationSize` phù hợp.
   - Không cấu hình `hibernate.jdbc.batch_size` / `order_inserts` một cách gây hiểu nhầm khi Entity đang dùng `GenerationType.IDENTITY` (vì Hibernate sẽ tự động vô hiệu hóa JDBC batching).
3. **Chuẩn dữ liệu tài chính:**
   - Mọi giá trị tiền tệ và tỷ lệ tài chính phải dùng `BigDecimal` trong Java và `DECIMAL(19, 2)` trong SQL Server.
   - Luôn so sánh `BigDecimal` bằng `.compareTo(...)`, không dùng `.equals(...)`.
4. **Hot-path Zero-DB-Query:** Không thực hiện truy vấn DB bên trong vòng lặp xử lý luồng dữ liệu thông lượng cao; dữ liệu cấu hình phải nạp sẵn vào RAM.
5. **Tắt `open-in-view`:** Luôn đặt `spring.jpa.open-in-view: false` để tránh giữ kết nối DB ngoài tầng transaction.

## Nghiêm cấm (DON'T)
- Cấm dùng `@Data` của Lombok trên `@Entity`.
- Cấm dùng `float` hoặc `double` cho tiền tệ.
- Cấm dùng `ddl-auto: update` hoặc `create-drop` làm mặc định cho môi trường production/schema quản lý bằng `schema.sql`.
