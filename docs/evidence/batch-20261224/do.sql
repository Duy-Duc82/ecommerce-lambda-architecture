-- Mart của lượt mp-20261224T1400Z (as_of 21:00 ngày 24/12, giờ VN). Chỉ đọc.
\echo '-- lượt chạy'
select run_id,status,quality_status,silver_rows,gold_rows,started_at,completed_at from audit.marketplace_batch_run where run_id='mp-20261224T1400Z';
\echo '-- theo ngày'
select observed_date,sum(listed_offer_count) listed,sum(estimated_offer_count) est,sum(selling_offer_count) selling,sum(estimated_units) units,round(sum(estimated_gmv)/1e6,1) gmv from cache.marketplace_category_market_daily where observed_date>='2026-12-19' and marketplace='tiki' group by 1 order by 1;
\echo '-- tổng'
select count(distinct offer_id) sp,count(distinct offer_id) filter(where estimated_units>0) sp_ban,sum(estimated_units) units,round(sum(estimated_gmv)/1e6,1) gmv from cache.marketplace_listing_sales_daily where observed_date>='2026-12-19' and marketplace='tiki';
\echo '-- theo ngành'
select coalesce(category_l1_name,'?') nganh,count(distinct offer_id) sp,round(avg((sales_status='ESTIMATED')::int),3) ti_le,sum(estimated_units) units,round(sum(estimated_gmv)/1e6,1) gmv from cache.marketplace_listing_sales_daily where observed_date>='2026-12-19' and marketplace='tiki' group by 1 order by 5 desc nulls last limit 14;
\echo '-- thương hiệu dẫn đầu mỗi ngành'
select * from (select category_l1_name,brand,round(sum(estimated_gmv)/1e6,1) gmv,row_number() over(partition by category_l1_name order by sum(estimated_gmv) desc nulls last) r from cache.marketplace_listing_sales_daily where observed_date>='2026-12-19' and marketplace='tiki' and brand is not null group by 1,2) x where r<=2 and gmv>50 order by 1,4;
\echo '-- người bán'
select seller_name,round(sum(estimated_gmv)/1e6,1) gmv from cache.marketplace_listing_sales_daily where observed_date>='2026-12-19' and marketplace='tiki' group by 1 order by 2 desc nulls last limit 4;
\echo '-- sản phẩm bán nhiều'
select left(product_title,60),category_l1_name,sum(estimated_units) u,round(sum(estimated_gmv)/1e6,1) gmv from cache.marketplace_listing_sales_daily where observed_date>='2026-12-19' and marketplace='tiki' group by 1,2 order by 3 desc nulls last limit 10;
\echo '-- ngày-ngành (gmv)'
\echo '-- khuyến mãi'
select observed_date,credibility_status,count(*),max(reference_sample_size) mau from cache.marketplace_discount_credibility_daily where observed_date>='2026-12-19' and marketplace='tiki' group by 1,2 order by 1,2;
\echo '-- luật chất lượng của lượt'
\d audit.marketplace_quality_result
