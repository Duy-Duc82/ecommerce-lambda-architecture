# Mô hình dữ liệu marketplace: file để vẽ sơ đồ

Star schema của Phase 10, đặc tả ở `docs/DATA_MODEL.md` mục 4 (duyệt 24/10, sửa theo D0 ngày 26/10 cho hai nguồn Tiki, Lazada và bảng rộng của Silver): 7 dimension, 1 closure table, 6 fact, tổng cộng 14 bảng và 40 quan hệ khoá ngoại. Star chỉ nằm trong lake dạng Delta; các kiểu PostgreSQL trong file chỉ để vẽ.

> `.mmd`, `.dbml`, `.puml`, `.sql` theo thiết kế D0 (`star-schema.sql` khớp registry `domain/datasets.py`, test `tests/unit/domain/test_marketplace_datasets.py` kiểm). Ảnh PNG 12 bảng cũ và `current-marts.mmd` (mô hình trước star) đã chuyển vào `docs/archive/model/`. Mô hình hiện tại là `star-schema.*` (14 bảng) và 12 mart dựng từ star, xem `docs/ARCHITECTURE.md` mục 7.

| File | Công cụ | Cách mở | Đã kiểm tra |
|---|---|---|---|
| `star-schema.puml` | PlantUML | https://www.plantuml.com/plantuml, hoặc extension "PlantUML" trong VS Code (Alt+D) | Render thành công |
| `star-schema.dbml` | dbdiagram.io | Dán vào https://dbdiagram.io/d | Parse bằng `@dbml/core` 3.14.1: 14 bảng, 40 ref (26/10) |
| `star-schema.sql` | DBeaver, pgAdmin, DataGrip | Chạy trên một database trống, rồi DBeaver → schema `dw` → View Diagram, hoặc pgAdmin → ERD Tool | Schema `dw` ở đây chỉ để vẽ sơ đồ; Postgres của hệ thống không có `dw` (star chỉ nằm trong lake). Bản 12 bảng đã chạy trên Postgres 18.3; bản 14 bảng chỉ mới kiểm bằng test registry |
| `star-schema.mmd` | Mermaid | Dán vào https://mermaid.live, hoặc xem bằng Markdown preview của VS Code/GitHub | Parse bằng `mermaid` 11.4.1 (26/10); ERD trong `DATA_MODEL.md` chép từ file này |

Muốn render ảnh PNG từ file `.puml`:

```sh
docker run --rm -v "$PWD":/data plantuml/plantuml:1.2024.7 -tpng /data/star-schema.puml
```
