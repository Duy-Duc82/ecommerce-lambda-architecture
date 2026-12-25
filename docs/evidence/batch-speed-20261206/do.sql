-- Số đo tháng 12/2026 trên phiên bản không có Redis; chỉ đọc audit.* và cache.* của stack chính.
\pset footer off
select now() at time zone 'Asia/Ho_Chi_Minh' do_luc_vn, (select run_id from audit.marketplace_batch_run where status='PROMOTED' order by completed_at desc limit 1) luot_dang_phuc_vu;
\echo '-- các lượt batch từ 01/12'
select run_id,status,quality_status,silver_rows,gold_rows,round(extract(epoch from completed_at-started_at)/60,1) phut from audit.marketplace_batch_run where as_of>='2026-12-01' order by as_of;
\echo '-- thời lượng lượt PROMOTED theo ngày as_of (UTC)'
select as_of::date,count(*),min(round(extract(epoch from completed_at-started_at)/60,1)),percentile_cont(0.5) within group(order by extract(epoch from completed_at-started_at)/60) trung_vi,max(round(extract(epoch from completed_at-started_at)/60,1)) from audit.marketplace_batch_run where status='PROMOTED' and as_of>='2026-12-01' group by 1 order by 1;
\echo '-- thị trường theo ngày'
select observed_date,sum(estimated_units) don_vi,round(sum(estimated_gmv)/1e6,1) gmv_trieu,sum(estimated_offer_count) est,sum(listed_offer_count) listed from cache.marketplace_category_market_daily where observed_date>='2026-12-01' group by 1 order by 1;
\echo '-- theo ngành cấp 1, 06-07/12'
select category_l1_name,sum(estimated_units) don_vi,round(sum(estimated_gmv)/1e6,1) gmv_trieu,sum(estimated_offer_count) est,sum(listed_offer_count) listed from cache.marketplace_category_market_daily where observed_date in('2026-12-06','2026-12-07') group by 1 order by 3 desc limit 15;
