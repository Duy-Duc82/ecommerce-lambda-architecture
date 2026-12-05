# ADR-0010: Bài toán phân tích chính là thị trường theo danh mục và yếu tố bán chạy

- **Ngày:** 2026-12-05
- **Trạng thái:** đề xuất (chờ giáo viên hướng dẫn duyệt). Khi được chấp nhận, ADR này thay vai trò "bài toán chính và duy nhất" của ADR-0009.

## Bối cảnh

Ngày 05/12 giáo viên hướng dẫn hỏi phần data analytics sẽ làm gì. Bài toán của ADR-0009 (khuyến mãi có thật không) gặp ba khó khăn: không có nhãn đúng/sai; crawl ẩn danh không thấy coupon theo tài khoản; và tỷ lệ gắn cờ ngày 14/11 là 60 % (ngưỡng 1–10 %). Kết luận "khuyến mãi ảo" vì thế dễ bị phản bác.

Giá trị riêng của pipeline là **chuỗi thời gian hằng ngày** của cả danh mục Tiki: giá, bộ đếm, thứ hạng hiển thị, người bán, thương hiệu, ngành hàng. Trang Tiki chỉ cho thấy trạng thái hôm nay. Các trường cần cho phân tích thị trường đã có trong Silver: `sold_count` (67,5 % dòng có giá trị), `review_count`, `rating_value`, `ranking_position`, `is_advertisement`, `seller_type`, cờ giao hàng.

## Quyết định

1. **Bài toán chính: phân tích thị trường theo danh mục.** Ngành nào lớn, ai dẫn đầu, phân khúc giá nào bán nhiều, sản phẩm nào đang lên. Người dùng là thương hiệu và người bán.
2. **Bài toán phụ: yếu tố bán chạy.** Giá, đánh giá, giao nhanh, cửa hàng chính hãng, quảng cáo liên quan thế nào tới tốc độ bán và thứ hạng hiển thị.
3. **ADR-0009 giữ nguyên trong code**, nhưng chỉ còn là một mục "chất lượng khuyến mãi theo ngành" trong dashboard.
4. **Ngôn từ về bộ đếm.** Nguyên tắc "thay đổi của bộ đếm không phải là một đơn hàng" vẫn đứng. Phần tăng của `sold_count` giữa hai lần quan sát hợp lệ (cách nhau ≤ 48 giờ, `counter-rules.v1`) được gọi là **số bán ước tính**. Nhân với giá thì gọi là **doanh số ước tính** (GMV ước tính), luôn kèm chữ "ước tính", không bao giờ gọi là doanh thu hay đơn hàng. Nhiều biến thể và người bán dùng chung một bộ đếm; dòng không có `sold_count` không được tính là 0.
5. **Dataset dự kiến**, thêm vào `domain/datasets.py` và dựng từ star:
   - `fact_listing_sales_daily`: offer × ngày; số bán ước tính, giá trung bình, doanh số ước tính.
   - `agg_category_market_daily`: danh mục × ngày; doanh số ước tính, số offer bán được, giá trung vị, tỷ lệ giảm giá.
   - `agg_brand_share_weekly`, `agg_seller_share_weekly`: thị phần trong danh mục.
   - `fact_listing_rank_daily`: offer × trang danh mục × ngày; thứ hạng, quảng cáo hay không.
   - `fact_price_event_effect`: mỗi lần đổi giá; số bán ước tính 7 ngày trước và sau.

## Hệ quả

- Cần thu thập liên tục ít nhất 2 tuần. Việc chạy dài hạn trên stack `mp-refactor` bắt đầu từ 05–06/12, nên có cả đợt sale 12/12.
- Trước khi dựng mart phải kiểm tra phần tăng của `sold_count` trên dữ liệu thật: tỷ lệ offer có tăng, có giá trị âm hay nhảy bất thường không.
- Bài toán phụ chỉ nói về tương quan, không nói về nhân quả. Thuật toán xếp hạng của Tiki không công khai.
- Dự báo nhu cầu vẫn để lại (như ADR-0009) cho đến khi đủ lịch sử.
