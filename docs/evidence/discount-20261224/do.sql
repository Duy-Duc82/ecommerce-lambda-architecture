-- Trạng thái đánh giá khuyến mãi theo ngày (discount-rules.v2), chỉ đọc mart trong cache.
select observed_date,credibility_status,count(*),max(reference_sample_size) mau_lon_nhat,max(discount_rule_version) luat
from cache.marketplace_discount_credibility_daily where observed_date>='2026-11-07' group by 1,2 order by 1,2;
