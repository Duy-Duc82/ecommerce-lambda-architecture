\pset footer off
\echo '-- tầng speed theo giờ UTC, chỉ micro-batch có dữ liệu và có độ trễ'
select date_trunc('hour',started_at at time zone 'UTC') gio_utc,count(*) lo,sum(input_rows) dong,sum(change_rows) thay_doi,round((percentile_cont(0.5) within group(order by latency_p50_ms)/1000)::numeric,1) p50_tv,round((percentile_cont(0.5) within group(order by latency_p95_ms)/1000)::numeric,1) p95_tv,round(max(latency_p95_ms)/1000.0,1) p95_max from audit.marketplace_speed_batch where status='SUCCEEDED' and latency_p95_ms is not null and started_at>='2026-12-05' group by 1 order by 1;
\echo '-- 06/12 09:00 tới 07/12 11:00 UTC'
select count(*) lo,sum(input_rows) dong,sum(applied_rows) ap_dung,sum(duplicate_rows) trung,sum(late_rows) muon,sum(invalid_rows) loi,sum(change_rows) thay_doi,percentile_cont(0.5) within group(order by latency_p50_ms) p50_tv,percentile_cont(0.5) within group(order by latency_p95_ms) p95_tv,percentile_cont(0.95) within group(order by latency_p95_ms) p95_p95,max(latency_p95_ms) p95_max from audit.marketplace_speed_batch where status='SUCCEEDED' and latency_p95_ms is not null and started_at>='2026-12-06 09:00+00' and started_at<'2026-12-07 11:00+00';
\echo '-- trạng thái micro-batch theo tháng'
select date_trunc('month',started_at)::date,query_name,status,count(*) from audit.marketplace_speed_batch group by 1,2,3 order by 1,2,3;
