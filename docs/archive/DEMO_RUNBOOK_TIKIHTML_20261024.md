# Runbook: stack demo `mp-tikihtml` (full stack + giám sát log)

> `mp-tikihtml` là stack thử toàn luồng ngày 24/10 và hiện đã dừng. Stack thu thập và chạy thật hiện tại là `mp-refactor` (xem [ARCHITECTURE.md §11](ARCHITECTURE.md#11-triển-khai)).

Stack dùng cho buổi demo với giáo viên: crawl HTML Tiki, Kafka, Bronze, đường speed (Spark Structured Streaming), đường batch (Spark, chạy tay), Elasticsearch/Kibana, Postgres/Superset, Alloy/Prometheus/Loki/Grafana (thiết kế: `docs/OBSERVABILITY.md`). Số đo của lượt chạy 8 giờ ngày 24/10: `docs/evidence/fullstack-run-20261024/bao-cao-chay-thu.html` trên nhánh `data/source-hunt-20261011`.

## Địa chỉ

Cổng lấy từ `env/ports.tiki-html.env`.

| Dịch vụ | URL | Đăng nhập |
|---|---|---|
| Kibana, đường speed | http://localhost:5605, gồm các dashboard "Demo — dữ liệu chảy liên tục qua pipeline", "Marketplace — realtime changes", "Marketplace — source health and freshness" | — |
| Superset, đường batch (mart) | http://localhost:8085/superset/dashboard/marketplace-batch-gold/ | admin / admin |
| Grafana: tổng quan, pipeline, tài nguyên, Airflow, log | http://localhost:3003 (trang chủ là `lambda-overview`) | admin / `GRAFANA_ADMIN_PASSWORD` trong `env/base.env` (cũng xem được ở chế độ khách) |
| Prometheus, Alloy | http://localhost:9093, http://localhost:12353 | — |
| MinIO Console, dữ liệu gốc | http://localhost:9041 | minioadmin / minioadmin |

## Bật, dừng, kiểm tra

Chạy từ thư mục gốc của repo (Git Bash). Lệnh dùng `env/base.env` + `env/ports.tiki-html.env` + `env/tiki-html.env` + `compose/docker-compose.observability.yml` (qua `scripts/run-fullstack.sh`):

```sh
sh scripts/run-fullstack.sh up -d loki prometheus alloy grafana   # giám sát trước
sh scripts/run-fullstack.sh up -d                                  # toàn bộ stack
sh scripts/run-fullstack.sh ps
sh observability/healthcheck.sh env/tiki-html.env           # in dòng PROBLEM nếu có vấn đề (stack khác: env/<stack>.env)
docker compose -p mp-tikihtml --profile "*" stop           # dừng, dữ liệu trong volume vẫn giữ
docker compose -p mp-tikihtml --profile "*" start          # bật lại đúng các container cũ
```

Chỉ lần đầu tạo stack mới cần migrate và seed danh mục:

```sh
sh scripts/run-fullstack.sh run --rm ops python -m ecomdata.ops migrate
sh scripts/run-fullstack.sh run --rm ops python -m ecomdata.ops seed --source tiki --tier ACTIVE \
  $(python -c "import json; print(' '.join('--category '+c for c in json.load(open('env/tiki_html_categories.json'))))")
```

## Cấu hình riêng của demo

`scripts/run-fullstack.sh` chỉ dùng cho demo, không thay đổi mặc định của repo:

- Profile `crawl`, `speed`, `batch`, `ops`, `serve` và file giám sát. Không bật `orchestration` (Airflow) hay `legacy-scheduler`, nên **batch không tự chạy**. Muốn có batch run thì chạy tay một lần, ví dụ `.\scripts\mp.ps1 -EnvFile env/tiki-html.env batch -AsOf <ISO>`.
- `CRAWL_REQUEST_DELAY_SECONDS=3.5`: crawl khoảng 10 trang/phút, đều theo thời gian.
- Trigger của đường speed là mặc định `MARKETPLACE_STREAM_TRIGGER=30 seconds` (script không đổi giá trị này).
- `SPARK_DRIVER_MEMORY=3g` (trong `env/base.env`, đọc bởi `infra/spark.py`): với heap mặc định 1 GB, batch bị OOM ngày 24/10. Bản vá `stream.override.yml` đã gộp vào cấu hình chính.
- 300 target: 60 danh mục trong `env/tiki_html_categories.json` và 240 danh mục chọn ngẫu nhiên từ sitemap (đã seed sẵn trong frontier của volume).

## Dựng lại dashboard

Cần Python có `requests` và `sqlalchemy`, ví dụ `pip install requests sqlalchemy psycopg2-binary`:

```sh
python observability/build_grafana_dashboard.py          # sinh lại 5 dashboard Grafana và luật cảnh báo
python observability/build_kibana_demo_dashboard.py http://localhost:5605
python observability/build_superset_batch_dashboard.py http://localhost:8085
python observability/run_report_metrics.py out.json      # đo số liệu cho báo cáo (sửa cửa sổ T0/T1 trong file)
```

## Lưu ý

- Stack demo có project và cổng riêng (`mp-tikihtml`); các stack khác (`env/<stack>.env`) không được dùng chung project hay cổng với nó.
- Full stack cần khoảng 14 GB RAM cho Docker. Trên Windows, đặt giới hạn trong `%UserProfile%\.wslconfig` (ví dụ `memory=14GB`, `swap=8GB`, `autoMemoryReclaim=gradual`) và đóng các ứng dụng nặng trước khi demo.
