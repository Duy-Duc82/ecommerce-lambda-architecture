// Sơ đồ kiến trúc, luồng dữ liệu (nhóm A) của báo cáo, vẽ bằng Graphviz (viz-js).
// Spec: docs/system/01-tong-quan.md §1.2, §1.4; 02-luong-du-lieu.md §2.1, §H9;
//       03-xu-ly-trong-tang.md §3.4; 04-pipeline.md §4.5.
// Chạy: cd docs/report/figures/src && npm i && node diagrams-a.mjs [tên hình ...]
//   -> svg/<tên>.svg và ../<tên>.pdf (PDF in bằng Edge/Chrome headless, xem svg2pdf.mjs)
// Quy ước: hình chỉ ghi tên khối và chiều luồng; số lượng, tham số nằm trong phần chữ.
// Bố cục: các hình nhiều node vẽ trên → dưới (thay vì trái → phải như spec) để vừa khổ A4 dọc
// mà chữ vẫn đọc được; nhánh speed bên trái, nhánh batch bên phải.
import { C, HEAD, n, cluster, e, BOLD, DASH, t, renderDot } from "./style.mjs";

const figs = {};
const RED = 'color="#c62828", fontcolor="#c62828"';
const ORANGE = 'color="#e65100", fontcolor="#e65100"';
const MUTED = 'color="#78909c"';

// ---------------------------------------------------------------- Hình 1.0: tổng quan giải pháp (chương 1)
figs["fig-1-0-tong-quan-giai-phap"] = `digraph G { rankdir=TB; ${HEAD}
  graph [nodesep=0.45, ranksep=0.38, compound=true];
  node [fontsize=15];
  ${n("src", "Sàn TMĐT (Tiki, Lazada)", "ext", "src")}
  ${n("crawl", "Thu thập", "proc", "crawl")}
  ${n("bronze", "Bronze (dữ liệu gốc)", "store", "lake", ", penwidth=2.4")}
  ${cluster("batch", "Batch layer", "batch", [
    n("spark", "Spark<BR/>Silver → Gold", "proc", "batch"),
    n("gate", "Cổng chất lượng", "dec", "gate"),
    n("pg", "PostgreSQL", "store", "serve"),
    n("superset", "Superset", "ext", "serve")])}
  ${cluster("speed", "Speed layer", "speed", [
    n("kafka", "Kafka", "topic", "kafka"),
    n("stream", "Spark Structured<BR/>Streaming", "proc", "speed"),
    n("rt", "Elasticsearch · Redis", "store", "serve"),
    n("kibana", "Kibana", "ext", "serve")])}
  ${n("user", "Người dùng", "ext", "plain")}
  ${n("ops", "Airflow (điều phối)<BR/>Grafana (giám sát)", "ext", "orch")}
  ${e("src", "crawl", BOLD)} ${e("crawl", "bronze", BOLD)}
  ${e("bronze", "kafka", BOLD)} ${e("kafka", "stream")} ${e("stream", "rt")} ${e("rt", "kibana")}
  ${e("bronze", "spark", BOLD)} ${e("spark", "gate")} ${e("gate", "pg")} ${e("pg", "superset")}
  ${e("kibana", "user")} ${e("superset", "user")}
  ${e("ops", "crawl", `${DASH}, ${MUTED}`)}
  ${e("ops", "spark", `${DASH}, ${MUTED}, lhead=cluster_batch`)}
  { rank=same; crawl; ops; }
  crawl -> ops [style=invis];
  { rank=same; kafka; spark; }
  { rank=same; kibana; superset; }
}`;

// ---------------------------------------------------------------- Hình 1.1: toàn cảnh Lambda
figs["fig-1-1-toan-canh-lambda"] = `digraph G { rankdir=TB; ${HEAD}
  graph [nodesep=0.3, ranksep=0.36, ordering=out];
  ${cluster("src", "Nguồn ngoài", "src", [
    n("tiki", "Tiki", "ext", "src"),
    n("laz", "Lazada", "ext", "src")])}
  ${n("airflow", "Airflow", "ext", "orch")}
  ${cluster("crawl", "Thu thập", "crawl", [
    n("frontier", `PostgreSQL<BR/>${t("audit.crawl_frontier")}`, "store", "crawl"),
    n("worker", "crawl-worker<BR/>Fetcher → Extractor", "proc", "crawl")])}
  ${cluster("bronze", "Bronze (MinIO) – nguồn sự thật", "lake", [
    n("raw", "raw", "store", "lake"),
    n("records", "records", "store", "lake", ", penwidth=2.8"),
    n("caudit", "crawl_audit", "store", "lake")])}
  ${cluster("batch", "Batch layer (mỗi giờ)", "batch", [
    n("silver", "Silver (Delta)", "store", "lake"),
    n("dw", `Gold ${t("dw")}&nbsp;(star)`, "store", "lake"),
    n("runs", "Gold runs (mart)", "store", "lake"),
    n("gate", "quality gate", "dec", "gate"),
    n("ptr", t("current.json"), "store", "lake")])}
  ${cluster("speed", "Speed layer", "speed", [
    n("k1", t("records.v1"), "topic", "kafka"),
    n("norm", "normalizer", "proc", "speed"),
    n("k2", t("observations.v1"), "topic", "kafka"),
    n("state", "stateful query", "proc", "speed"),
    n("k3", t("changes.v1"), "topic", "kafka")])}
  ${cluster("serve", "Phục vụ", "serve", [
    n("es", "Elasticsearch", "store", "serve"),
    n("redis", "Redis", "store", "serve"),
    n("pg", `PostgreSQL ${t("cache.*")}`, "store", "serve"),
    n("kibana", "Kibana", "ext", "serve"),
    n("superset", "Superset", "ext", "serve"),
    "{ rank=same; es; redis; pg; } { rank=same; kibana; superset; }"])}
  ${n("graf", "Alloy · Prometheus<BR/>Loki · Grafana", "ext", "obs")}
  ${e("tiki", "worker")} ${e("laz", "worker")}
  ${e("frontier", "worker", `${DASH}, label="lease"`)}
  ${e("worker", "raw", BOLD)} ${e("worker", "records", BOLD)} ${e("worker", "caudit")}
  ${e("records", "silver", BOLD)} ${e("caudit", "dw")} ${e("silver", "dw", BOLD)}
  ${e("records", "k1", BOLD)} ${e("k1", "norm")} ${e("norm", "k2")} ${e("k2", "state")} ${e("state", "k3")}
  ${e("state", "es")} ${e("state", "redis")} ${e("es", "kibana")}
  ${e("dw", "runs", BOLD)} ${e("runs", "gate", BOLD)}
  ${e("gate", "pg", `${BOLD}, label="PASS"`)} ${e("gate", "ptr", 'label="promote"')}
  ${e("pg", "superset")}
  ${e("airflow", "frontier", `${DASH}, label="seed"`)}
  ${e("airflow", "silver", `${DASH}, label="lập lịch", constraint=false`)}
  ${e("graf", "pg", `${DASH}, label="đọc audit", constraint=false`)}
  { rank=same; tiki; laz; airflow; }
  { rank=same; frontier; worker; }
  { rank=same; raw; records; caudit; }
  { rank=same; k1; silver; }
  { rank=same; k3; ptr; }
  { rank=same; kibana; superset; graf; }
  tiki -> laz -> airflow [style=invis];
  worker -> frontier [style=invis];
  raw -> records -> caudit [style=invis];
  k1 -> silver [style=invis];
  es -> redis -> pg [style=invis];
  kibana -> superset -> graf [style=invis];
}`;

// ---------------------------------------------------------------- Hình 1.2: tầng module
const mod = (name, desc, w = "") => `<TD${w ? ` WIDTH="${w}"` : ""} BGCOLOR="white" BORDER="1" COLOR="#90a4ae" CELLPADDING="7"><B>${t(name)}</B><BR/><FONT POINT-SIZE="12" COLOR="#455a64">${desc}</FONT></TD>`;
const layerNode = (id, title, ly, cells) => `${id} [shape=plain, label=<
  <TABLE BORDER="1.6" CELLBORDER="0" CELLSPACING="6" CELLPADDING="4" STYLE="rounded" WIDTH="540" COLOR="${C[ly][0]}" BGCOLOR="${C[ly][1]}">
    <TR><TD COLSPAN="${cells.length}" ALIGN="LEFT"><FONT COLOR="${C[ly][0]}"><B>${title}</B></FONT></TD></TR>
    <TR>${cells.join("")}</TR></TABLE>>];`;
const SEP = `<TD BGCOLOR="#ffebee" BORDER="1" COLOR="#c62828" STYLE="dashed" CELLPADDING="5"><FONT POINT-SIZE="12" COLOR="#c62828"><B>không import<BR/>lẫn nhau</B></FONT></TD>`;
figs["fig-1-2-tang-module"] = `digraph G { rankdir=TB; ${HEAD}
  graph [ranksep=0.32];
  ${layerNode("l1", "Tầng 1 · điều phối, vận hành, trình bày", "orch", [
    mod("orchestration", "DAG Airflow, tasks"), mod("ops", "CLI vận hành, backup,<BR/>drill, bench"), mod("serving", "es_projector,<BR/>Kibana, Superset")])}
  ${layerNode("l2", "Tầng 2 · ứng dụng", "crawl", [
    mod("ingestion", "fetcher, extractor, pipeline,<BR/>frontier, worker"), SEP, mod("processing", "normalize · batch · speed")])}
  ${layerNode("l3", "Tầng 3 · adapter hạ tầng", "batch", [
    mod("infra", "Spark, PostgreSQL, Kafka, object store, HTTP, Playwright", "516")])}
  ${layerNode("l4", "Tầng 4 · cấu hình", "batch", [
    mod("settings", "dataclass bất biến, load_settings()", "516")])}
  ${layerNode("l5", "Tầng 5 · miền nghiệp vụ (thuần, không I/O)", "lake", [
    mod("domain", "sources, records, observations, change_rules, quality_rules,<BR/>discount_rules, datasets, batch_run", "516")])}
  ${e("l1", "l2", 'label="  import"')} ${e("l2", "l3", 'label="  import"')}
  ${e("l3", "l4", 'label="  import"')} ${e("l4", "l5", 'label="  import"')}
}`;

// ---------------------------------------------------------------- Hình 2.1: luồng dữ liệu H1–H9
// Thu thập và Bronze ở trên, speed bên trái, batch bên phải; trong làn batch mỗi stage đứng cạnh kho nó ghi.
const H = (s) => `label=<<B> ${s}</B>>, fontcolor="#0d47a1"`;
figs["fig-2-1-luong-du-lieu"] = `digraph G { rankdir=TB; ${HEAD}
  graph [nodesep=0.25, ranksep=0.34];
  ${cluster("mid", "Thu thập và Bronze", "lake", [
    n("page", "Trang danh mục Tiki", "ext", "src"),
    n("frontier", t("audit.crawl_frontier"), "store", "crawl"),
    n("worker", "crawl-worker", "proc", "crawl"),
    n("raw", "Bronze/raw", "store", "lake"),
    n("records", "Bronze/records", "store", "lake", ", penwidth=2.8"),
    n("caudit", "Bronze/crawl_audit", "store", "lake"),
    "{ rank=same; page; frontier; } { rank=same; raw; records; caudit; }"])}
  ${cluster("speed", "Speed", "speed", [
    n("k1", t("records.v1"), "topic", "kafka"),
    n("norm", "normalizer query", "proc", "speed"),
    n("dlq1", t("records.v1.dlq"), "topic", "kafka"),
    n("k2", t("observations.v1"), "topic", "kafka"),
    n("state", "stateful query", "proc", "speed"),
    n("dlq2", t("observations.v1.dlq"), "topic", "kafka"),
    n("k3", t("changes.v1"), "topic", "kafka"),
    n("es", "Elasticsearch", "store", "serve"),
    n("redis", "Redis", "store", "serve"),
    n("kibana", "Kibana", "ext", "serve"),
    "{ rank=same; norm; dlq1; } { rank=same; state; dlq2; } { rank=same; k3; es; redis; }"])}
  ${cluster("batch", "Batch (mỗi giờ, theo run_id)", "batch", [
    n("s_silver", "stage silver", "proc", "batch"),
    n("silver", "Silver (Delta)", "store", "lake"),
    n("s_dimfact", "stage dimensions · facts", "proc", "batch"),
    n("dw", `Gold ${t("dw")}`, "store", "lake"),
    n("s_marts", "stage marts", "proc", "batch"),
    n("runs", "Gold runs (mart)", "store", "lake"),
    n("s_quality", "stage quality", "dec", "gate"),
    n("manifest", t("manifest.json"), "store", "lake"),
    n("s_publish", "stage publish", "proc", "batch"),
    n("cache", `PostgreSQL ${t("cache.*")}`, "store", "serve"),
    n("s_promote", "stage promote", "proc", "batch"),
    n("ptr", t("current.json"), "store", "lake"),
    n("superset", "Superset", "ext", "serve"),
    "{ rank=same; s_silver; silver; } { rank=same; s_dimfact; dw; } { rank=same; s_marts; runs; }",
    "{ rank=same; s_quality; manifest; } { rank=same; s_publish; cache; } { rank=same; s_promote; ptr; }"])}
  ${e("frontier", "worker", `${DASH}, label="lease"`)}
  ${e("page", "worker", H("H1"))}
  ${e("worker", "raw", `${BOLD}, ${H("H1")}`)} ${e("worker", "records", `${BOLD}, ${H("H2")}`)} ${e("worker", "caudit")}
  ${e("records", "k1", `${BOLD}, ${H("H3")}`)}
  ${e("k1", "norm", H("H4"))} ${e("norm", "dlq1")} ${e("norm", "k2")}
  ${e("k2", "state", H("H5"))} ${e("state", "dlq2")} ${e("state", "k3")} ${e("state", "es")} ${e("state", "redis")}
  ${e("es", "kibana")}
  ${e("records", "s_silver", `${BOLD}, ${H("H6")}`)}
  ${e("s_silver", "silver")}
  ${e("silver", "s_dimfact", `${BOLD}, ${H("H7")}`)} ${e("caudit", "s_dimfact")}
  ${e("s_dimfact", "dw")}
  ${e("dw", "s_marts", `${BOLD}, ${H("H8")}`)} ${e("s_marts", "runs")}
  ${e("runs", "s_quality", `${BOLD}, ${H("H9")}`)} ${e("s_quality", "manifest")}
  ${e("s_quality", "s_publish", 'label=" PASS"')} ${e("s_publish", "cache")}
  ${e("s_publish", "s_promote")} ${e("s_promote", "ptr")}
  ${e("cache", "superset")}
  { rank=same; k1; s_silver; }
}`;

// ---------------------------------------------------------------- Hình 2.4: quality, publish, promote (H9)
figs["fig-2-4-quality-publish-promote"] = `digraph G { rankdir=TB; ${HEAD}
  graph [nodesep=0.4, ranksep=0.38];
  ${n("marts", "Mart của run", "store", "lake")}
  ${n("quality", "quality", "dec", "gate")}
  ${n("restore", `RESTORE star về<BR/>${t("dw_versions")}&nbsp;của current`, "proc", "gate")}
  ${n("manifest", t("manifest.json"), "store", "lake")}
  ${n("staging", `bảng ${t("staging.*")}`, "proc", "batch")}
  ${n("tx", `một transaction:<BR/>TRUNCATE ${t("cache.*")}&nbsp;→ INSERT`, "proc", "batch")}
  ${n("cache", `PostgreSQL<BR/>${t("cache.marketplace_*")}`, "store", "serve")}
  ${n("cas", "promote:<BR/>pointer = expected?", "dec", "plain")}
  ${n("ptr", t("current.json"), "store", "lake", ", penwidth=2.4")}
  ${n("held", `HELD<BR/>${t("PROMOTION_CONFLICT")}`, "proc", "serve")}
  ${e("marts", "quality", BOLD)}
  ${e("quality", "manifest", 'label="luôn ghi"')}
  ${e("quality", "staging", `${BOLD}, label=" PASS"`)}
  ${e("quality", "restore", `label="FAIL", ${RED}`)}
  ${e("staging", "tx", BOLD)} ${e("tx", "cache")} ${e("tx", "cas", BOLD)}
  ${e("cas", "ptr", `${BOLD}, label=" đúng"`)} ${e("cas", "held", `label="sai", ${ORANGE}`)}
  { rank=same; restore; staging; manifest; }
  { rank=same; cas; cache; }
  { rank=same; ptr; held; }
  restore -> staging -> manifest [style=invis];
}`;

// ---------------------------------------------------------------- Hình 3.2: hai query của speed
const diamond = (id, label) => `${id} [label="${label}", shape=diamond, style=filled, color="${C.speed[0]}", fillcolor="white", margin="0.02,0.02"];`;
figs["fig-3-2-speed-queries"] = `digraph G { rankdir=TB; ${HEAD}
  graph [nodesep=0.3, ranksep=0.32];
  ${n("k1", t("records.v1"), "topic", "kafka")}
  ${cluster("q1", "Query normalizer (không state)", "speed", [
    n("dec", t("decode_records"), "proc", "speed"),
    n("norm", `${t("to_offer_observation")}<BR/>${t("split_quarantine")}`, "proc", "speed")])}
  ${n("drop", "bỏ", "ext", "plain")}
  ${n("dlq1", t("records.v1.dlq"), "topic", "kafka")}
  ${n("k2", t("observations.v1"), "topic", "kafka", ", penwidth=2.4")}
  ${cluster("q2", "Query có trạng thái (theo offer_id)", "speed", [
    diamond("contract", "kiểm\\nhợp đồng"),
    n("inv", "INVALID", "proc", "speed"),
    n("grp", `${t("groupBy(offer_id)")}<BR/>${t("applyInPandasWithState")}`, "proc", "speed"),
    diamond("cmp", "so với\\nOfferState"),
    n("dup", "DUPLICATE", "proc", "plain"),
    n("late", "LATE", "proc", "plain"),
    n("chg", "STATE + CHANGE", "proc", "speed"),
    n("bw", "BatchWriter<BR/>Kafka → ES → Redis → audit", "proc", "speed"),
    "{ rank=same; contract; inv; } { rank=same; dup; late; chg; }"])}
  ${n("dlq2", t("observations.v1.dlq"), "topic", "kafka")}
  ${n("k3", t("changes.v1"), "topic", "kafka")}
  ${n("es", "Elasticsearch · Redis", "store", "serve")}
  ${e("k1", "dec", BOLD)} ${e("dec", "norm", BOLD)}
  ${e("norm", "drop", 'label="quảng cáo"')} ${e("norm", "dlq1", 'label="lỗi"')} ${e("norm", "k2", `${BOLD}, label="hợp lệ"`)}
  ${e("k2", "contract", BOLD)} ${e("contract", "inv", 'label="sai"')} ${e("inv", "dlq2")}
  ${e("contract", "grp", `${BOLD}, label=" đúng"`)} ${e("grp", "cmp", BOLD)}
  ${e("cmp", "dup", 'label="cùng observation_id"')} ${e("cmp", "late", 'label="cũ hơn"')} ${e("cmp", "chg", `${BOLD}, label="mới"`)}
  ${e("chg", "bw", BOLD)} ${e("bw", "k3", BOLD)} ${e("bw", "es", BOLD)}
  { rank=same; drop; dlq1; k2; }
  { rank=same; k3; es; dlq2; }
}`;

// ---------------------------------------------------------------- Hình 4.4: speed lakehouse (Databricks)
figs["fig-4-4-speed-lakehouse"] = `digraph G { rankdir=TB; ${HEAD}
  graph [nodesep=0.3, ranksep=0.42];
  ${n("bronze", `S3 Bronze · ${t("marketplace/records")}`, "store", "lake")}
  ${n("q1", "Query 1 · Auto Loader · normalizer", "proc", "speed")}
  ${n("obs", t("gold/speed/observations"), "store", "lake", ", penwidth=2.4")}
  ${n("dlq", t("records_dlq"), "store", "lake")}
  ${n("q2", "Query 2 · cùng luật với speed local", "proc", "speed")}
  ${n("outputs", t("outputs"), "store", "lake")}
  ${n("state", t("offer_state"), "store", "lake")}
  ${n("chg", t("price_changes"), "store", "lake")}
  ${n("prog", t("stream_progress"), "store", "lake")}
  ${e("bronze", "q1", BOLD)} ${e("q1", "obs", BOLD)} ${e("q1", "dlq")}
  ${e("obs", "q2", BOLD)}
  ${e("q2", "outputs")} ${e("q2", "state")} ${e("q2", "chg")} ${e("q2", "prog")}
  { rank=same; obs; dlq; }
  { rank=same; outputs; state; chg; prog; }
}`;

const only = process.argv.slice(2);
for (const [name, dot] of Object.entries(figs)) {
  if (only.length && !only.includes(name)) continue;
  console.log(await renderDot(name, dot));
}
