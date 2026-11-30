# Hình cho báo cáo LaTeX

Mỗi `\diagramslot{<tên>}` trong `docs/report` chèn `figures/<tên>.pdf|.png|.jpg`; chưa có file thì in ô trống.
Mọi hình (trừ hai ảnh chụp dashboard) được sinh từ mã trong `src/`. Danh sách đầy đủ hình ↔ nguồn: Phụ lục "Danh mục sơ đồ và biểu đồ" (`chapters/A-phu-luc.tex`, chỉ in khi `\ShowTodostrue`).

## Dựng lại hình

```sh
cd docs/report/figures/src
npm ci                                   # @viz-js/viz, @dbml/core, simple-icons (phiên bản ghim trong package.json)
node diagrams-a.mjs                      # kiến trúc, luồng dữ liệu, speed (Graphviz)
node diagrams-b.mjs                      # pipeline, DAG, triển khai, giám sát, cửa sổ ngày
node er-dbml.mjs star-schema fact-constellation audit   # ER từ er/*.dbml (dán được vào https://dbdiagram.io/d)
node tech-stack.mjs                      # hình công nghệ theo nhóm
PLANTUML_JAR=/đường/dẫn/plantuml-1.2024.7.jar node build-uml.mjs   # uml/*.puml (Java 21, không cần Graphviz)
python charts.py                         # biểu đồ số liệu từ data/*.csv và docs/evidence (matplotlib)
python preview.py <tên>                  # xem nhanh một PDF dưới dạng PNG (pymupdf)
```

SVG trung gian nằm ở `src/svg/`; `svg2pdf.mjs` chuyển SVG sang PDF vector bằng Edge/Chrome headless (đặt biến `BROWSER` nếu trình duyệt ở chỗ khác).

## Quy ước

- Hình chỉ ghi tên khối và chiều luồng; tham số (số lượng, cấu hình, ngưỡng) nằm trong phần chữ.
- Bảng màu theo tầng ở `src/style.mjs` (cùng màu với báo cáo tuần); UML dùng `src/uml/skin.iuml`.
- Hình rộng cho tràn lề: `{\setlength{\figw}{1.2\linewidth}\diagramslot{...}}`; chiều cao tối đa `\figh` = 85% trang.
- Biểu đồ chỉ dùng số liệu có trong repo (`src/data/*.csv`, `docs/evidence/`); không có số liệu thì để ô trống.

Còn thiếu: `logo-hust` cho trang bìa.
