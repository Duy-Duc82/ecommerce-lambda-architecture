# Hướng dẫn cho trợ lý AI

- Kiến trúc chuẩn: `docs/ARCHITECTURE.md`. Đọc mục 0 (hệ thống không là gì) và mục 1 (thuật ngữ) trước khi trả lời câu hỏi về kiến trúc, mô hình dữ liệu hay cách chạy.
- Thứ tự tin cậy: code > `docs/ARCHITECTURE.md` > `docs/adr/` > tài liệu khác. Tài liệu có ngày trong tên, `docs/evidence/` và `docs/archive/` là ảnh chụp cũ.
- Registry là nguồn sự thật cho danh sách: nguồn ở `src/ecomdata/domain/sources.py`, dataset Gold ở `src/ecomdata/domain/datasets.py`, stage ở `src/ecomdata/orchestration/tasks.py`. Không chép cứng số lượng vào tài liệu mà không kiểm.
- Dự án Kaggle cũ (view/cart/purchase, `fact_behavior_event`, `ecommerce_events`) đã chết; đừng mô tả nó như hiện tại.
- Test chạy trên GitHub Actions; test Spark ở máy rất nặng CPU.
