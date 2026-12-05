# Kiến trúc hệ thống (tài liệu chuẩn)

> **Đây là nguồn chuẩn duy nhất về kiến trúc.** Khi hai nơi nói khác nhau, thứ tự tin cậy là: **code** > tài liệu này > `docs/adr/` > các tài liệu khác. `docs/evidence/` và mọi thứ trong `docs/archive/` là ảnh chụp tại thời điểm đó, không mô tả hệ thống hiện tại. Cập nhật lần cuối: 05/12/2026, theo `develop` tại `5bf46c4`.

## 0. Hệ thống là gì, không là gì

Hệ thống thu thập **trạng thái công khai của catalog và giá** trên sàn thương mại điện tử Việt Nam, giữ lịch sử theo ngày và phục vụ phân tích. Nó chạy theo kiểu **ELT**: crawler lưu nguyên vẹn dòng dữ liệu của nguồn, Spark chuẩn hoá ở phía sau (ADR-0001). Một lần crawl nuôi hai đường: **đường batch** (chính xác, chạy lại được, có phiên bản, qua cổng chất lượng) và **đường speed** (sự kiện thay đổi trong vài chục giây). Vì có hai đường này nên repo mang tên "lambda".

Những thứ **không có** trong hệ thống (thường bị nhầm do tài liệu và ghi chú cũ):

| Không có | Thực tế |
|---|---|
| Dữ liệu hành vi Kaggle (event `view`/`cart`/`purchase`, topic `ecommerce_events`, `fact_behavior_event`, `dim_user`) | Đã bỏ hẳn từ Phase 1. Đây là đề tài cũ, không còn dòng code nào |
| Đơn hàng, giỏ hàng, người dùng, thanh toán | Chỉ thấy những gì trang công khai hiển thị |
| Star schema trong PostgreSQL (schema `dw`) | Star **chỉ nằm trong lake** (`gold/marketplace/dw/`, Delta). PostgreSQL không có schema `dw` |
| Silver hay Gold dạng Parquet | Mặc định **Delta** cho mọi bảng lake (ADR-0007). Parquet chỉ là tuỳ chọn, và star không chấp nhận Parquet |
| "Silver sink" (service Kafka → Silver) | Đã xoá ở ADR-0001. Silver do stage `silver` của batch dựng từ Bronze/records |
| Crawl Shopee, Chợ Tốt, Sendo, TikTok Shop | Chỉ Tiki và Lazada được đăng ký. Shopee chỉ được phép qua Affiliate API và chưa làm (ADR-0006) |
| Dự báo bằng darts, N-BEATS, LSTM, PyOD | Không có. ML hiện có là Isolation Forest (scikit-learn) để xếp hạng khuyến mãi |
| Vòng lặp `batch-scheduler` làm bộ lập lịch chính | Airflow lập lịch (ADR-0002). Vòng lặp cũ chỉ còn ở profile `legacy-scheduler` |

## 1. Thuật ngữ chuẩn

Tài liệu, báo cáo và câu trả lời về hệ thống dùng đúng các từ dưới đây. Cột "không dùng" liệt kê những cách gọi đã gây nhầm.

| Thuật ngữ | Nghĩa | Tên trong code | Không dùng |
|---|---|---|---|
| **nguồn** (source) | Một sàn được đăng ký để crawl: `tiki`, `lazada` | `source_code`. Cùng giá trị đó còn mang tên `marketplace_code` (frontier), `marketplace` (cột Silver/mart), `SourceSpec.code` | "site" trong văn bản (chỉ còn trong đường dẫn `sources/<site>/`) |
| **target** | Một trang danh mục cần crawl, dạng `<slug>/c<id>` | `request_target` | "category" khi nói về việc crawl |
| **crawl task** | Một lần hẹn crawl một target, nằm trong frontier | `task_id`, bảng `audit.crawl_frontier` | |
| **tier** | Nhịp crawl: ACTIVE 60 phút, HOT 120, NORMAL 240, COLD 720, SWEEP 1440 | `scheduling.py` | "tầng" (từ "tầng" dành riêng cho mục 13) |
| **raw artifact** | Toàn bộ phản hồi của một lần fetch, lưu ở Bronze/raw | `raw_artifact_id`, `raw_uri` | |
| **record** | Một dòng nguồn chưa ép kiểu (dòng sản phẩm hoặc ngữ cảnh trang), envelope `marketplace-record.v1` | `SourceRecord`, `record_kind` = `listing_row` / `page_context` | "event" |
| **offer** | Một sản phẩm đang bán trên một sàn, định danh bằng id của sàn. Đây là đơn vị phân tích | `offer_id`; trong star là `offer_key` (bền) và `listing_key` (phiên bản SCD2) của `dim_product_listing` | "product" khi nói đơn vị phân tích; "item" |
| **observation** | Một lần nhìn thấy một offer tại một thời điểm, đã ép kiểu | `OfferObservation`, `marketplace-observation.v1`, `observation_id` (envelope có `event_id`) | "snapshot", "event". Tài liệu star gọi là "sighting", cùng nghĩa |
| **change** | Sự kiện speed khi trạng thái một offer khác lần trước | `marketplace-change.v1`, `change_type` | |
| **bộ đếm công khai** (public counter) | `sold_count`, `review_count`, `rating_count` mà trang hiển thị | `fact_counter_daily`, `counter_delta_daily` | "doanh số", "đơn hàng" (xem ADR-0010) |
| **Bronze / Silver / Gold** | Ba zone của lake trên MinIO (mục 5) | bucket `ecommerce-bronze/-silver/-gold` | "raw/curated", "landing" |
| **star** | 14 bảng dim/bridge/fact ở `gold/marketplace/dw/`, Delta, cập nhật bằng `MERGE` | `STAR` trong `domain/datasets.py` | "warehouse", "dw schema trong Postgres" |
| **mart** | 12 bảng phục vụ dashboard, dựng theo từng batch run, công bố vào PostgreSQL `cache.marketplace_<tên>` | `MARTS` trong `domain/datasets.py` | "Gold" khi chỉ muốn nói mart |
| **batch run** | Một lần chạy batch cho một cửa sổ, id `mp-YYYYMMDDTHHMMZ` | `run_id` | nhầm với crawl run (`crawl_run_id`) |
| **stage** | Một bước của batch run (7 stage, mục 6) | `processing/batch/stages/` | |
| **as_of** | Mốc thời gian đóng cửa sổ của một batch run | `as_of` | |
| **ngày nghiệp vụ** | Ngày lịch theo giờ Việt Nam (Asia/Ho_Chi_Minh). Mọi timestamp lưu UTC, mọi "ngày" tính theo giờ Việt Nam | `observed_date`, `date_key` | "ngày UTC" |
| **manifest / current pointer** | JSON mô tả một run / `current.json` trỏ vào run đang phục vụ | `manifest.py` | |
| **stack** | Một bộ container cô lập, khai báo bằng `env/<stack>.env` | `COMPOSE_PROJECT_NAME` = `mp-<stack>` | |
| **đường batch / đường speed** | Hai nhánh xử lý của Lambda | `processing/batch`, `processing/speed` | "batch layer/speed layer" |

## 2. Nguồn dữ liệu

| Nguồn | Trạng thái | Cách lấy | Fetcher | Phân trang | Bộ đếm tin cậy |
|---|---|---|---|---|---|
| `tiki` | **Nguồn thu thập dài hạn** | Trang HTML danh mục `https://tiki.vn/<slug>/c<id>`, đọc `<script id="__NEXT_DATA__">`. Không gọi JSON API | `http` | Chỉ trang 1 (`?page=2` lặp lại trang 1) | rating_count, review_count, sold_count |
| `lazada` | Đã đăng ký, **chỉ dùng demo** (bị chặn sau khoảng 76 trang) | Trình duyệt Playwright, bắt phản hồi XHR `?ajax=true` | `browser` | Có | review_count |

- Registry duy nhất: `SOURCES = SourceRegistry([TIKI, LAZADA])` trong `domain/sources.py` (ADR-0004).
- Discovery: Tiki đọc sitemap `https://tiki.vn/clover/sitemap_index.xml`; Lazada đọc `ingestion/sources/lazada/categories.json`. DAG `source_discovery` seed cả hai vào tier SWEEP, nhưng worker mặc định chạy `CRAWL_SOURCES=tiki`, nên task Lazada chỉ được chạy khi bật profile `crawl-browser`.
- Lịch crawl: mỗi target có một slot cố định trong chu kỳ của tier (`sha256(target) % chu kỳ`). Frontier là bảng PostgreSQL `audit.crawl_frontier`. Circuit breaker nằm ở `audit.crawl_source_state`.
- Lịch sự: tuân robots.txt, Tiki tối thiểu 2 giây/request, Lazada 5 giây và một tab trình duyệt.

## 3. Luồng dữ liệu

```mermaid
flowchart LR
    frontier[(audit.crawl_frontier<br/>PostgreSQL)] --> worker["crawl-worker<br/>fetch → extract"]
    worker --> raw[("Bronze/raw<br/>part-N.bin.gz + metadata.json")]
    worker --> rec[("Bronze/records<br/>JSONL.gz theo raw artifact")]
    worker --> caudit[("Bronze/crawl_audit<br/>JSONL.gz theo crawl run")]
    rec --> kafka{{"Kafka<br/>marketplace.records.v1"}}

    subgraph speed["Đường speed (service speed)"]
        norm["normalizer"] --> obs{{"marketplace.observations.v1<br/>(topic nội bộ)"}}
        obs --> state["truy vấn có trạng thái<br/>theo offer_id"]
    end
    kafka --> norm
    norm -. dòng lỗi .-> rdlq{{"marketplace.records.v1.dlq"}}
    state --> chg{{"marketplace.changes.v1"}}
    state --> es[(Elasticsearch)]
    state --> redis[(Redis rt:*)]
    state -. dòng INVALID .-> odlq{{"marketplace.observations.v1.dlq"}}

    subgraph batch["Đường batch (Airflow marketplace_batch, @hourly)"]
        s1["silver"] --> s2["dimensions"] --> s3["facts"] --> s4["marts"] --> s5["quality"] --> s6["publish"] --> s7["promote"]
    end
    rec --> s1
    caudit --> s3
    s1 --> sv[("Silver<br/>Delta")]
    s3 --> star[("Gold star dw/<br/>Delta MERGE")]
    s4 --> marts[("Gold marts<br/>runs/run_id=…")]
    s6 --> cache[("PostgreSQL<br/>cache.marketplace_*")]
    s7 --> cur[("gold current.json")]
    cache --> superset[Superset]
    es --> kibana[Kibana]
```

Ba nguyên tắc:

1. **Bronze là sự thật.** Crawler ghi Bronze/raw và Bronze/records **trước** khi publish lên Kafka. Mọi bảng phía sau dựng lại được từ Bronze (lệnh reprocess với `--rebuild`).
2. **Batch là bản đúng, speed là bản nhanh.** Cả hai dùng chung normalizer theo nguồn (`processing/normalize/sources/<site>.py`), chung thứ tự (`domain/ordering.py`) và chung luật thay đổi (`domain/change_rules.py`).
3. **Audit: bản lưu trong lake, bản vận hành trong PostgreSQL** (ADR-0008). Batch đọc crawl audit trong lake.

## 4. Hợp đồng dữ liệu và topic Kafka

| Hợp đồng (schema) | Mô tả |
|---|---|
| `marketplace-record.v1` | Envelope ELT, 18 trường cố định: `schema_version, record_id, source_code, marketplace_id, record_kind, record_index, raw_artifact_id, raw_uri, body_sha256, crawl_run_id, adapter_version, extractor_version, request_target, request_page, fetched_at, http_status, payload, dropped_fields`. `payload` là JSON nguồn, đã bỏ trường PII |
| `marketplace-observation.v1` | Observation đã ép kiểu (do normalizer của speed sinh ra) |
| `marketplace-change.v1` | Change của speed: NEW_OFFER, PRICE_CHANGED, LARGE_PRICE_DROP, RATING_CHANGED, COUNTER_CHANGED, AVAILABILITY_CHANGED, OFFER_STALE |
| `marketplace-observation-dlq.v1` | Bản ghi lỗi |
| `marketplace-crawl-audit.v1` | Crawl audit trong lake |

| Topic | Ghi | Đọc |
|---|---|---|
| `marketplace.records.v1` | crawl-worker (chỉ `listing_row`, key `<source_code>\|<request_target>`) | speed normalizer |
| `marketplace.records.v1.dlq` | speed normalizer (dòng bị từ chối) | chưa có |
| `marketplace.observations.v1` | speed normalizer (topic nội bộ của speed) | speed, truy vấn có trạng thái |
| `marketplace.observations.v1.dlq` | speed (dòng INVALID) | es-projector |
| `marketplace.changes.v1` | speed | chưa có (kết quả xem qua Elasticsearch/Kibana) |

Chú ý cách viết: topic dùng dấu chấm và số nhiều (`marketplace.changes.v1`), schema dùng gạch ngang và số ít (`marketplace-change.v1`), index Elasticsearch dùng gạch ngang và số nhiều (`marketplace-changes-v1`). Ba tên này cùng nói về change.

## 5. Lake (MinIO qua S3A)

| Zone | Đường dẫn | Định dạng |
|---|---|---|
| Bronze/raw | `s3a://ecommerce-bronze/marketplace/raw/marketplace=<code>/observed_date=<ngày UTC>/hour=<HH>/crawl_run_id=<id>/raw_artifact_id=<id>/{part-N.bin.gz, metadata.json}` | gzip (v1 `body.bin` vẫn đọc được) |
| Bronze/records | `…/marketplace/records/source=<code>/observed_date=<ngày UTC>/hour=<HH>/raw_artifact_id=<id>.jsonl.gz` | JSONL gzip |
| Bronze/crawl_audit | `…/marketplace/crawl_audit/observed_date=/hour=/crawl_run_id=<id>.jsonl.gz` | JSONL gzip |
| Silver | `s3a://ecommerce-silver/marketplace/{offer_observations_v2, <source>_listing_wide, page_context, quarantine}`, partition `source_code, observed_date` (ngày Việt Nam); tóm tắt run ở `_runs/run_id=<run>/` | Delta |
| Gold star | `s3a://ecommerce-gold/marketplace/dw/<bảng>` | Delta, `MERGE`, không ghi đè |
| Gold marts | `…/marketplace/runs/run_id=<run>/<mart>` | Delta, theo từng run |
| Manifest | `…/marketplace/manifests/run_id=<run>/manifest.json` | JSON |
| Pointer | `…/marketplace/current.json` (giống hệt manifest của run đã promote) | JSON |

Định dạng chọn bằng `DATA_LAKE_TABLE_FORMAT`, mặc định `delta`. Đường dẫn Bronze dùng ngày UTC, nên stage `silver` đọc thêm ngày UTC liền trước để đủ một ngày Việt Nam.

## 6. Đường batch

```
silver -> dimensions -> facts -> marts -> quality -> publish -> promote
```

| Stage | Đọc | Ghi | Trạng thái sau |
|---|---|---|---|
| `silver` | Bronze/records (đến `as_of`) | 4 bảng Silver, `_runs/<run>/silver.json` (drift, bản trùng) | `SILVER_BUILT` |
| `dimensions` | Silver (gồm cả quảng cáo) | 7 dim và 1 bridge ở `dw/` (`MERGE`) | `DIMENSIONS_BUILT` |
| `facts` | Silver, `dw/dim_product_listing`, crawl audit trong lake | 6 fact ở `dw/` (`MERGE`, partition `date_key`) | `FACTS_BUILT` |
| `marts` | **star** (`fact_offer_observation` và dim, qua `star_sightings.py`, bỏ quảng cáo), crawl audit | 12 mart ở `runs/run_id=<run>/` | `GOLD_WRITTEN` |
| `quality` | Silver, crawl audit, star, mart | `audit.marketplace_quality_result`, `_runs/<run>/quality.json`, manifest | `QUALITY_PASSED` hoặc `QUALITY_FAILED` |
| `publish` | mart, manifest | `cache.marketplace_*` (ghi `staging.mp_*` rồi `TRUNCATE` + `INSERT` trong một transaction) | `PUBLISHED` (hoặc `HELD`) |
| `promote` | manifest | `current.json` (compare-and-swap) | `PROMOTED` (hoặc `HELD`) |

- Trạng thái (`domain/batch_run.py`, ADR-0005): `CREATED → SILVER_BUILT → DIMENSIONS_BUILT → FACTS_BUILT → GOLD_WRITTEN → QUALITY_PASSED → PUBLISHED → PROMOTED`; nhánh phụ `QUALITY_FAILED` (kết thúc), `HELD`, `FAILED`. Tên cũ `RUNNING`, `SUCCEEDED` chỉ còn được ánh xạ khi đọc dữ liệu cũ.
- `publish` đứng trước `promote` để pointer không bao giờ trỏ vào run mà cache chưa ghi.
- Cổng chất lượng: `quality-rules.v3`, 22 luật (16 MANDATORY, 6 ADVISORY). Stage `quality` không bao giờ retry.
- Silver lấy theo cửa sổ ngày; star hiện **dựng lại từ toàn bộ Silver mỗi run rồi `MERGE`** (chưa incremental thật, ADR-0007).
- Một advisory lock PostgreSQL ngăn hai stage chạy cùng lúc.
- Lệnh:

```
python -m ecomdata.processing.batch run --run-id <id> --as-of <ISO> --stage <tên>|--all \
    [--resume] [--allow-backfill] [--quality-only] [--force] [--silver-since YYYY-MM-DD] [--rebuild] [--skip-postgres]
```

## 7. Mô hình dữ liệu (Gold)

Registry duy nhất là `domain/datasets.py`: 14 bảng star và 12 mart, tổng 26 dataset. Chi tiết cột, khoá và luật nằm ở `docs/DATA_MODEL.md`; sơ đồ ở `docs/model/star-schema.*`.

**Star** (`gold/marketplace/dw/`, khoá thay thế, unknown member = `-1`):

| Bảng | Loại | Grain |
|---|---|---|
| `dim_date` | dim | một ngày |
| `dim_marketplace` | dim | một sàn |
| `dim_seller` | dim | một người bán |
| `dim_brand` | dim | một thương hiệu của một sàn |
| `dim_category` | dim | một nút trong cây danh mục của một sàn |
| `bridge_category_ancestry` | bridge | một cặp (nút, tổ tiên), gồm cả chính nó |
| `dim_product_listing` | dim SCD2 | một phiên bản thuộc tính mô tả của một offer (title, brand, category, seller) |
| `dim_listing_flags` | dim junk | một tổ hợp cờ tồn kho/trạng thái/giảm giá/đánh giá/giao hàng/khuyến mãi |
| `fact_offer_observation` | fact | một observation |
| `fact_price_snapshot_daily` | fact | một offer, một ngày, một tiền tệ |
| `fact_price_change` | fact | một observation có giá khác lần trước |
| `fact_counter_daily` | fact | một offer, một ngày, một bộ đếm công khai |
| `fact_category_page_daily` | fact | một trang danh mục, một ngày, một tiền tệ |
| `fact_crawl_attempt` | fact | một lần gọi HTTP |

**Mart** (`gold/marketplace/runs/run_id=<run>/<tên>`, công bố thành `cache.marketplace_<tên>`):

| Mart | Grain |
|---|---|
| `offer_current` | một offer, trạng thái mới nhất |
| `seller_current` | một người bán của một sàn |
| `offer_price_history_daily` | một offer, một ngày, một tiền tệ |
| `offer_change_daily` | một offer, một ngày, một tiền tệ |
| `offer_freshness` | một offer tại `as_of` |
| `category_price_daily` | một đường dẫn danh mục, một ngày, một tiền tệ |
| `source_coverage_daily` | một sàn, một ngày |
| `crawl_reliability_daily` | một sàn, một ngày request |
| `counter_delta_daily` | một offer, một ngày, một bộ đếm |
| `price_anomaly_daily` | một offer, một ngày, một tiền tệ |
| `discount_credibility_daily` | một offer, một ngày, một tiền tệ (ADR-0009) |
| `discount_daily` | một đường dẫn danh mục, một ngày, một tiền tệ |

Các fact và mart cho bài toán phân tích thị trường (ADR-0010) **chưa có**. Khi thêm, chúng phải vào `domain/datasets.py` và bảng trên.

## 8. Đường speed

Service `speed` chạy hai truy vấn Structured Streaming trong một tiến trình:

1. **normalizer**: đọc `marketplace.records.v1`, dòng hợp lệ ghi vào `marketplace.observations.v1`, dòng bị từ chối ghi vào `marketplace.records.v1.dlq`.
2. **truy vấn có trạng thái**: đọc `marketplace.observations.v1`, giữ trạng thái theo `offer_id` (`applyInPandasWithState`), ghi:
   - Kafka `marketplace.changes.v1`;
   - Elasticsearch `marketplace-changes-v1` và `marketplace-offers-current-v1`;
   - Redis `rt:changes:recent`, `rt:change:<event_id>`, `rt:offer:<offer_id>`, `rt:source:<marketplace>:last_observation`;
   - PostgreSQL `audit.marketplace_speed_batch`, `audit.marketplace_stream_progress`;
   - dòng INVALID vào `marketplace.observations.v1.dlq`.

Offer không được thấy lại sau 48 giờ sinh `OFFER_STALE`; sau 14 ngày trạng thái bị xoá. `LARGE_PRICE_DROP` khi giảm ≥ 100.000 hoặc ≥ 20 %. Luật: `speed-rules.v1`.

Service `es-projector` (profile `ops`, `demo`) chép `audit.crawl_source_state`, `audit.crawl_request_attempt`, `audit.marketplace_speed_batch` và observations DLQ sang các index vận hành `marketplace-source-health-v1`, `marketplace-crawl-attempts-v1`, `marketplace-speed-batches-v1`, `marketplace-dlq-v1`.

## 9. Serving

| Thành phần | Nội dung |
|---|---|
| PostgreSQL `data_warehouse` | Ba schema: `cache` (12 mart), `staging` (bảng tạm của publish), `audit` (frontier, crawl audit bản vận hành, batch run, quality, cache version, speed). PostgreSQL vừa là bộ đệm phục vụ vừa giữ trạng thái vận hành; nó **không** giữ star |
| Superset | 3 dashboard: lịch sử quan sát (9 mart), khuyến mãi (`discount_credibility_daily`, `discount_daily`, `offer_current`), chất lượng và công bố (`price_anomaly_daily` và bảng audit) |
| Kibana | Dashboard thay đổi thời gian thực `marketplace-realtime-changes-v1` và sức khoẻ nguồn, trên các index ở mục 8 |
| Grafana | 5 dashboard `lambda-{overview,pipeline,orchestration,logs,resources}`, dữ liệu từ Prometheus, Loki, Alloy (`docs/OBSERVABILITY.md`) |

## 10. Điều phối (Airflow 3.3)

| DAG | Lịch | Task |
|---|---|---|
| `marketplace_batch` | `@hourly` | `window_settled` (chờ 10 phút) → 7 stage, mỗi stage một container Spark (`DockerOperator`), retry 2 trừ `quality` |
| `marketplace_reprocess` | chạy tay, tham số `since`, `rebuild` | 7 stage với `--silver-since`/`--rebuild` |
| `marketplace_maintenance` | `@weekly` | `prune_raw` → `compact_delta` → `backup` → `storage_snapshot` |
| `source_discovery` | `@daily` | `discover_tiki`, `discover_lazada` (seed tier SWEEP) |

DAG nằm trong `orchestration/dags/`, lệnh và môi trường của task container trong `orchestration/tasks.py`.

## 11. Triển khai

**Service** (`compose/docker-compose.yml`; file `docker-compose.yml` ở gốc chỉ include file này):

| Profile | Service |
|---|---|
| `core` (luôn bật) | kafka, minio, redis, postgres-dw, elasticsearch |
| `crawl` | crawl-worker (`CRAWL_SOURCES`, mặc định `tiki`) |
| `crawl-browser` | crawl-worker-lazada |
| `speed` | speed |
| `batch` | batch-once |
| `orchestration` | airflow-init, airflow-api-server, airflow-scheduler, airflow-dag-processor |
| `serve` | kibana, kibana-marketplace-setup, superset, superset-init |
| `ops` | ops, es-projector |
| `smoke` | stub-source |
| `legacy-scheduler` | batch-scheduler (vòng lặp cũ) |
| file `compose/docker-compose.observability.yml` | loki, prometheus, alloy, grafana |

**Stack** (`env/base.env` + `env/ports.<stack>.env` + `env/<stack>.env`, chạy qua `scripts/mp.ps1`):

| Stack | Project / prefix | Vai trò | Postgres | MinIO console | Kibana | Superset | Airflow | Grafana |
|---|---|---|---|---|---|---|---|---|
| refactor | `mp-refactor` / `rf-` | **Stack thu thập và chạy thật hiện tại** | 5436 | 9031 | 5604 | 8086 | 8384 | 3004 |
| tiki-html | `mp-tikihtml` / `th-` | Thử toàn luồng 24/10 (đã dừng) | 5437 | 9041 | 5605 | 8085 | 8484 | 3003 |
| bench | `mp-bench` / `bench-` | Đo hiệu năng, smoke với stub | 5434 | 9011 | 5602 | 8089 | 8184 | 3005 |
| demo | `mp-demo` / `demo-` | Demo offline | 5435 | 9021 | 5603 | 8087 | 8284 | 3006 |
| live | `mp-live` / (không) | Stack cũ, **ngừng từ 06/10**, dùng cổng mặc định | 5433 | 9001 | 5601 | 8088 | 8084 | 3001 |

Cổng đầy đủ của từng stack nằm trong `env/ports.<stack>.env`; `tests/unit/ops/test_compose_isolation.py` kiểm các stack không trùng cổng.

## 12. Luật và phiên bản

| Thành phần | Phương pháp | Phiên bản |
|---|---|---|
| `discount_credibility_daily` | Luật: PRICE_ABOVE_LIST, DISCOUNT_OVER_CAP, LIST_PRICE_RAISED, CLAIM_EXCEEDS_HISTORY, NOT_BELOW_REFERENCE, STANDING_DISCOUNT; điểm ≥ 50 là SUSPECT, ≥ 20 là QUESTIONABLE. Giá tham chiếu là giá thấp nhất 30 ngày, trần 50 %. Isolation Forest (scikit-learn) chỉ xếp hạng (`ml_rank_percent`), không quyết định | `discount-rules.v2` |
| `price_anomaly_daily` | Rolling MAD (ngưỡng 3,5), IQR dự phòng, cửa sổ 14 ngày | `anomaly-rules.v1` |
| `counter_delta_daily` | Chỉ nhận chênh lệch hợp lệ của bộ đếm, khoảng cách tối đa 48 giờ | `counter-rules.v1` |
| `offer_freshness` | Cũ sau 6 giờ | `freshness-rules.v1` |
| change của speed | Mục 8 | `speed-rules.v1` |
| cổng chất lượng | 22 luật | `quality-rules.v3` |

## 13. Cấu trúc mã và luật phụ thuộc

Ở mục này, "tầng" nghĩa là lớp mã nguồn, không phải zone của lake hay tier crawl.

```mermaid
flowchart TB
    subgraph L1["Tầng 1: vận hành, trình bày"]
        ops["ops (CLI, drill, bench)"]
        serving["serving (es_projector, kibana, superset)"]
    end
    subgraph L2["Tầng 2: ứng dụng (độc lập nhau)"]
        ingestion["ingestion (crawler, frontier, Bronze)"]
        processing["processing (normalize, batch, speed)"]
    end
    infra["Tầng 3: infra (Spark, Postgres, Kafka, object store, HTTP, trình duyệt)"]
    settings["Tầng 4: settings (dataclass frozen, load_settings)"]
    domain["Tầng 5: domain (thuần: không I/O)"]
    orchestration["orchestration (DAG Airflow, tasks.py)<br/>ngoài contract tầng"]
    L1 --> L2 --> infra --> settings --> domain
    orchestration -.-> processing
    orchestration -.-> domain
```

`import-linter` kiểm 3 contract trong `pyproject.toml`, cùng `tests/architecture/`:

1. **tầng**: tầng trên import tầng dưới, không ngược lại;
2. **domain thuần**: `ecomdata.domain` không import `pyspark`, `requests`, `psycopg2`, `kafka`, `minio`, `boto3`, `playwright`, `redis`, `elasticsearch`, `ecomdata.settings`, `ecomdata.infra`;
3. **độc lập**: `ingestion` và `processing` không import lẫn nhau.

Quy ước kiểm bằng test: settings chỉ đọc ở composition root (`bootstrap.py`, `cli.py`, `service.py`, `dags/*`); literal riêng của nguồn (`"tiki"`, `tiki.vn`, ...) chỉ nằm trong `ingestion/sources/<site>/`, `processing/normalize/sources/<site>.py`, `domain/sources.py`.

| Gói | Nội dung chính |
|---|---|
| `domain/` | `sources.py` (registry), `records.py` (`marketplace-record.v1`), `observations.py`, `identity.py`, `ordering.py`, `change_rules.py`, `datasets.py` (registry Gold), `quality_rules.py`, `discount_rules.py`, `counter_semantics.py`, `topics.py`, `dlq.py`, `crawl_audit.py`, `batch_run.py`, `business_day.py` |
| `settings/` | `Settings` gồm dataclass frozen theo concern; `load_settings(env)` |
| `infra/` | `spark.py`, `postgres.py`, `kafka.py`, `object_store.py`, `http.py`, `browser.py` |
| `ingestion/` | `fetchers/`, `sources/<site>/{extractor,discovery}.py`, `pipeline.py`, `raw_store.py`, `record_store.py`, `publisher.py`, `frontier.py`, `scheduling.py`, `audit.py`, `worker.py`, `service.py`, `seed.py`, `reparse.py`, `runtime.py` |
| `processing/` | `normalize/` (`common.py`, `sources/{tiki,lazada}.py`, `wire.py`); `batch/` (`stages/`, `runner.py`, `ports.py`, `lake.py`, `dimensions.py`, `facts.py`, `star_sightings.py`, `marts.py`, `discount.py`, `anomaly.py`, `quality.py`, `manifest.py`, `repositories.py`, `dw_inspect.py`, `scheduler.py` cũ); `speed/` (`normalizer.py`, `stream.py`, `service.py`, `sinks.py`, `change_producer.py`) |
| `serving/` | `es_projector.py`, `kibana/`, `superset/` |
| `ops/` | `python -m ecomdata.ops`: migrate, seed, seed-smoke, park-smoke, smoke-wait, wait-quiet, batch-plan, validate, status, backup, restore, backups, storage-snapshot, audit-export, prune-raw, evaluate; drill ở `ecomdata.ops.drills`, bench ở `ecomdata.ops.bench` |
| `orchestration/` | `dags/`, `tasks.py` |

Mọi lệnh Python đều là `python -m ecomdata.<gói>…`. Các đường dẫn cũ `python -m ops`, `config/`, `crawler/`, `display/`, `batch_layer/` không còn tồn tại.

### Pattern

| Pattern | Chỗ dùng |
|---|---|
| Ports & Adapters | `processing/batch/ports.py` (Protocol `ObjectStore`, `AuditRepo`, `QualityRepo`, `CachePublisher`, `LakeIO`), `infra/*`; test inject `processing/batch/memory.py` |
| Strategy | `ingestion/fetchers/` (`HttpFetcher`, `BrowserFetcher`), extractor và normalizer theo nguồn |
| Registry + Factory | `domain/sources.py`, `domain/datasets.py` |
| Template Method | `ingestion/pipeline.py`: url → robots → throttle → fetch → lưu raw → kiểm HTTP → extract → dựng record → lưu record → report |
| Pipeline of Stages + State Machine | `processing/batch/stages/`, `runner.py`, `domain/batch_run.py` |
| Repository | frontier, crawl audit, batch audit, quality, cache publisher |
| Decorator | `ingestion/publisher.py` bọc executor của pipeline |
| Value Object | dataclass `frozen=True`, kiểm bằng `domain/validation.py` |
| Composition Root | mỗi entrypoint có `bootstrap.py` hoặc `cli.py` |

## 14. Thêm một nguồn mới

1. `ingestion/sources/<site>/extractor.py`: tìm mảng dòng và `page_context`; không ép kiểu, không chọn trường. `discovery.py` nếu nguồn có danh sách danh mục công khai.
2. `processing/normalize/sources/<site>.py`: `PAYLOAD_SCHEMA` đủ các trường đã thấy, `to_wide`, `to_offer_observation`.
3. Một `SourceSpec` trong `domain/sources.py` và đăng ký vào `SOURCES`.
4. Fixture nhỏ (tối đa 5 sản phẩm, không PII) trong `tests/fixtures/sources/<site>/`, test extractor, normalizer và parity.
5. `ingestion/sources/<site>/categories.json` nếu chưa có discovery. Không cần sửa `ops`, `batch`, `speed`.

## 15. Hạ tầng và file sinh tự động

| Thành phần | Vị trí |
|---|---|
| Image | `ecommerce/marketplace-python:3`, `ecommerce/spark-marketplace:4.0.1-r4`, `ecommerce/crawler-browser:1` (Playwright 1.55), `ecommerce/airflow:3.3.2-r3` |
| Phiên bản | Kafka 4.2 (KRaft), Spark 4.0 (Python 3.12), Delta Lake, MinIO, PostgreSQL 18, Elasticsearch/Kibana 8.18, Redis 8.6, Superset 4.1, Airflow 3.3 |
| Pin phiên bản | `constraints.txt` là nơi duy nhất pin chính xác; `pyproject.toml` giữ khoảng phiên bản và extras `spark`, `browser`, `ml`, `airflow`, `dev` |

| File sinh tự động | Lệnh |
|---|---|
| `observability/grafana/dashboards/*.json`, `observability/grafana/provisioning/alerting/rules.yaml` | `python observability/build_grafana_dashboard.py` |
| dashboard Kibana (`marketplace_dashboards.ndjson`) | `python observability/build_kibana_demo_dashboard.py` |
| dashboard Superset | `python observability/build_superset_batch_dashboard.py` |

## 16. Chỗ code còn lệch với tài liệu này (chưa sửa)

| Chỗ | Lệch |
|---|---|
| `scripts/init_postgres.sql`, `docker/superset/datasources.yaml` | Vẫn tạo và đăng ký bảng Kaggle cũ (`funnel_daily`, `daily_revenue`, `predictions`, `anomalies`, ...). Không code nào dùng |
| `settings`: `BatchSettings.silver_dataset` | Còn trỏ đường dẫn Silver v1 `marketplace/offer_observations`; `ops demo/drills/evaluate` vẫn đọc nó |
| `settings`: `AirflowSettings.docker_network` | Mặc định `mp-refactor_default`, compose đặt `<project>_bigdata` |
| `settings`: `silver_poll_timeout_ms`, `silver_retry_*` | Cấu hình của Silver sink đã xoá |
| `normalize/common.py` | `produced_at = observed_at`, nên "độ trễ speed" là từ lúc crawl đến lúc ghi sink, không phải từ lúc gửi Kafka |
| `env/live.env` | Seed 3 trang mỗi danh mục, Tiki chỉ có trang 1 |
| `legacy/`, các file `.pyc` mồ côi | Không được git theo dõi, có thể xoá |
| `ops/backup.py` | Không sao lưu star `gold/marketplace/dw/`, nhưng manifest ghi `dw_versions`; sau khi restore, star chỉ có lại ở run kế tiếp |
| Stage `marts` | Thiết kế ban đầu cho mart đọc fact ngày (vd. `offer_price_history_daily` từ `fact_price_snapshot_daily`); code đọc lại observation từ star (`star_sightings.py`) rồi dùng builder cũ |
| `ops evaluate`, `ops evidence`, `ops demo` | Còn gắn với `env/live.env` hoặc đường dẫn Silver v1, chưa kiểm trên `mp-refactor` |

## 17. Quyết định kiến trúc (`docs/adr/`)

| ADR | Nội dung |
|---|---|
| 0001 | ELT và envelope `marketplace-record.v1`; bỏ Silver sink |
| 0002 | Airflow thay vòng lặp scheduler |
| 0003 | Ports & Adapters và luật import |
| 0004 | Một `SourceRegistry` |
| 0005 | Batch theo stage và state machine |
| 0006 | Shopee: không crawl, chỉ Affiliate API |
| 0007 | Cửa sổ ngày, star đã chứng nhận, Delta là định dạng mặc định |
| 0008 | Crawl audit trong lake; PostgreSQL giữ trạng thái vận hành |
| 0009 | Độ tin cậy khuyến mãi (đã thay bằng ADR-0010 ở vai trò bài toán chính) |
| 0010 | Bài toán phân tích thị trường và yếu tố bán chạy (đề xuất) |
