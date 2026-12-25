-- Đo đợt thu thập liên tục (compose project cloudcrawl), chỉ đọc bảng audit.
\pset footer off
SELECT to_char(now() AT TIME ZONE 'Asia/Ho_Chi_Minh','YYYY-MM-DD HH24:MI') AS do_luc_vn;
\echo '-- theo ngày (giờ Việt Nam) và nguồn'
SELECT (a.started_at AT TIME ZONE 'Asia/Ho_Chi_Minh')::date ngay, replace(f.marketplace_id,'marketplace-','') nguon, count(*) lan_thu,
 count(*) FILTER (WHERE a.status='SUCCEEDED') thanh_cong, sum(parsed_count) dong_san_pham,
 round(sum(raw_bytes)/1e6) raw_mb_chua_nen,
 percentile_disc(0.5) WITHIN GROUP (ORDER BY latency_ms) p50_ms, percentile_disc(0.95) WITHIN GROUP (ORDER BY latency_ms) p95_ms
FROM (SELECT * FROM audit.crawl_request_attempt WHERE started_at < TIMESTAMPTZ '2026-12-24 14:00:00+00') a JOIN audit.crawl_frontier f USING (task_id) GROUP BY 1,2 ORDER BY 1,2;
\echo '-- lỗi theo loại'
SELECT replace(f.marketplace_id,'marketplace-','') nguon, error_kind, count(*) FROM (SELECT * FROM audit.crawl_request_attempt WHERE started_at < TIMESTAMPTZ '2026-12-24 14:00:00+00') a JOIN audit.crawl_frontier f USING (task_id) WHERE a.status<>'SUCCEEDED' GROUP BY 1,2 ORDER BY 1,3 DESC;
\echo '-- khoảng trống > 30 phút giữa hai lần thử Tiki'
WITH t AS (SELECT a.started_at s, lag(a.started_at) OVER (ORDER BY a.started_at) p FROM (SELECT * FROM audit.crawl_request_attempt WHERE started_at < TIMESTAMPTZ '2026-12-24 14:00:00+00') a JOIN audit.crawl_frontier f USING (task_id) WHERE f.marketplace_id='marketplace-tiki')
SELECT to_char(p AT TIME ZONE 'Asia/Ho_Chi_Minh','MM-DD HH24:MI') tu, to_char(s AT TIME ZONE 'Asia/Ho_Chi_Minh','MM-DD HH24:MI') den, date_trunc('minute',s-p) keo_dai FROM t WHERE s-p > interval '30 min' ORDER BY s;
\echo '-- số trang danh mục khác nhau và lịch lặp lại (SWEEP)'
SELECT replace(f.marketplace_id,'marketplace-','') nguon, f.tier, count(DISTINCT f.target) muc_tieu, count(*) lan_thanh_cong FROM (SELECT * FROM audit.crawl_request_attempt WHERE started_at < TIMESTAMPTZ '2026-12-24 14:00:00+00') a JOIN audit.crawl_frontier f USING (task_id) WHERE a.status='SUCCEEDED' GROUP BY 1,2 ORDER BY 1,2;
\echo '-- phạm vi thời gian'
SELECT replace(f.marketplace_id,'marketplace-','') nguon, min(a.started_at AT TIME ZONE 'Asia/Ho_Chi_Minh') dau, max(a.completed_at AT TIME ZONE 'Asia/Ho_Chi_Minh') cuoi FROM (SELECT * FROM audit.crawl_request_attempt WHERE started_at < TIMESTAMPTZ '2026-12-24 14:00:00+00') a JOIN audit.crawl_frontier f USING (task_id) GROUP BY 1;
\echo '-- giãn cách giữa hai lần thử Tiki liên tiếp (giây)'
WITH t AS (SELECT extract(epoch FROM a.started_at - lag(a.started_at) OVER (ORDER BY a.started_at)) g FROM (SELECT * FROM audit.crawl_request_attempt WHERE started_at < TIMESTAMPTZ '2026-12-24 14:00:00+00') a JOIN audit.crawl_frontier f USING (task_id) WHERE f.marketplace_id='marketplace-tiki')
SELECT count(g) n, round(min(g)::numeric,2) nho_nhat, round((percentile_cont(0.01) WITHIN GROUP (ORDER BY g))::numeric,2) p01, round((percentile_cont(0.5) WITHIN GROUP (ORDER BY g))::numeric,2) p50, count(*) FILTER (WHERE g<2) duoi_2s FROM t;
\echo '-- khoảng cách giữa hai lần thu thành công cùng một trang ACTIVE (phút)'
WITH t AS (SELECT extract(epoch FROM a.completed_at - lag(a.completed_at) OVER (PARTITION BY f.target ORDER BY a.completed_at))/60 g FROM (SELECT * FROM audit.crawl_request_attempt WHERE started_at < TIMESTAMPTZ '2026-12-24 14:00:00+00') a JOIN audit.crawl_frontier f USING (task_id) WHERE a.status='SUCCEEDED' AND f.marketplace_id='marketplace-tiki' AND f.tier='ACTIVE')
SELECT count(g) n, round((percentile_cont(0.5) WITHIN GROUP (ORDER BY g))::numeric,1) p50, count(*) FILTER (WHERE g<=66) trong_110pct FROM t;
\echo '-- thời gian máy thực sự thu: tổng các khoảng <= 30 phút giữa hai lần thử, chia cho cả đợt'
WITH t AS (SELECT a.started_at s, lag(a.started_at) OVER (ORDER BY a.started_at) p FROM (SELECT * FROM audit.crawl_request_attempt WHERE started_at < TIMESTAMPTZ '2026-12-24 14:00:00+00') a JOIN audit.crawl_frontier f USING (task_id) WHERE f.marketplace_id='marketplace-tiki')
SELECT round((extract(epoch FROM max(s)-min(s))/3600)::numeric,1) gio_ca_dot, round((sum(extract(epoch FROM s-p)) FILTER (WHERE s-p<=interval '30 min')/3600)::numeric,1) gio_co_thu, round((100*sum(extract(epoch FROM s-p)) FILTER (WHERE s-p<=interval '30 min')/extract(epoch FROM max(s)-min(s)))::numeric,1) pct FROM t;
\echo '-- http status'
SELECT f.marketplace_id, http_status, count(*) FROM (SELECT * FROM audit.crawl_request_attempt WHERE started_at < TIMESTAMPTZ '2026-12-24 14:00:00+00') a JOIN audit.crawl_frontier f USING (task_id) GROUP BY 1,2 ORDER BY 1,3 DESC;
