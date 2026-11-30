// Sơ đồ nhóm B của báo cáo: bản đồ pipeline, DAG batch, lineage, triển khai local/hybrid, giám sát,
// DAG bảo trì, cửa sổ ngày. Nội dung theo docs/system (Hình 4.1, 4.5, 2.5, 1.3, 1.4, 4.7),
// compose/docker-compose.yml (profile) và observability/alloy/config.alloy.
// Chạy: cd docs/report/figures/src && npm i && node diagrams-b.mjs [tên ...]
// Ra: svg/<tên>.svg và ../<tên>.pdf
import { C, HEAD, n, cluster, e, BOLD, DASH, t, renderDot, saveSvg } from "./style.mjs";

const figs = {};
const CTRL = 'style=dashed, color="#78909c"';

// ---------------------------------------------------------------- Hình 4.1: bản đồ pipeline
// Ba hàng: kích hoạt (trên) → pipeline theo làn (giữa) → kho (dưới). Mọi cạnh khai báo pipeline → kho để giữ hạng;
// cạnh "đọc" vẽ ngược chiều bằng dir=back. Lập lịch gom về một cạnh đứt tới cả làn (lhead).
figs["fig-4-1-ban-do-pipeline"] = () => {
  const p = (id, code, name, ly) => n(id, `<B>${code}</B><BR/>${name}`, "proc", ly, ", fontsize=13, margin=\"0.06,0.04\"");
  const w = (a, b, x = "") => e(a, b, `tailport=s, headport=n${x ? ", " + x : ""}`); // pipeline ghi kho
  const r = (a, b, x = "") => e(a, b, `dir=back, tailport=s, headport=n${x ? ", " + x : ""}`); // pipeline đọc kho
  const trig = (id, label, ly) => n(id, label, "ext", ly, ", penwidth=2.2");
  return `digraph G { rankdir=TB; ${HEAD}
  graph [nodesep=0.08, ranksep=0.5, compound=true];
  ${trig("cont", "chạy<BR/>liên tục", "plain")}
  ${trig("af", "Airflow", "orch")}
  ${trig("dbj", "Databricks<BR/>Jobs", "cloud")}
  ${cluster("lspeed", "speed", "speed", [p("p3", "P3", "speed", "speed"), p("p9", "P9", "es-projector", "serve")])}
  ${cluster("lcrawl", "thu thập", "crawl", [p("p1", "P1", "thu thập", "crawl"), p("p2", "P2", "discovery", "crawl")])}
  ${cluster("lbatch", "batch local", "batch", [p("p5", "P5", "batch", "batch"), p("p6", "P6", "reprocess", "batch"), p("p8", "P8", "bảo trì", "orch")])}
  ${cluster("ldbx", "Databricks", "cloud", [p("p7", "P7", "batch", "batch"), p("p4", "P4", "speed", "speed")])}
  ${n("esr", "ES · Redis", "store", "serve")}
  ${n("kafka", "Kafka", "topic", "kafka")}
  ${n("pg", "cache.*<BR/>audit.*", "store", "serve")}
  ${n("fr", "frontier", "store", "crawl")}
  ${n("bronze", "Bronze", "store", "lake", ", penwidth=2.4")}
  ${n("gold", "Silver<BR/>dw · runs", "store", "lake")}
  ${n("s3", "S3 lake", "store", "cloud")}
  ${e("cont", "p3", `${CTRL}, lhead=cluster_lspeed`)} ${e("cont", "p1", CTRL)}
  ${e("af", "p2", CTRL)} ${e("af", "p6", `${CTRL}, lhead=cluster_lbatch`)}
  ${e("dbj", "p7", `${CTRL}, lhead=cluster_ldbx`)}
  ${r("p1", "fr")} ${w("p2", "fr")}
  ${w("p1", "bronze", BOLD)} ${w("p1", "kafka", BOLD)} ${w("p1", "pg")}
  ${r("p3", "kafka", BOLD)} ${w("p3", "esr", BOLD)} ${w("p3", "pg")}
  ${r("p9", "pg")} ${w("p9", "esr")}
  ${r("p5", "bronze", BOLD)} ${r("p6", "bronze")} ${w("p8", "bronze")}
  ${w("p5", "gold", BOLD)} ${w("p6", "gold")} ${w("p8", "gold", DASH)}
  ${w("p5", "pg", BOLD)} ${w("p6", "pg")}
  ${w("p7", "s3", "dir=both")} ${w("p4", "s3", "dir=both")}
  ${e("bronze", "s3", `${DASH}, label="mirror"`)}
  { rank=same; cont; af; dbj; }  cont -> af -> dbj [style=invis];
  { rank=same; p3; p9; p1; p2; p5; p6; p8; p7; p4; }
  p3 -> p9 -> p1 -> p2 -> p5 -> p6 -> p8 -> p7 -> p4 [style=invis];
  { rank=same; esr; kafka; pg; fr; gold; bronze; s3; }
  esr -> kafka -> pg -> fr -> gold -> bronze -> s3 [style=invis];
}`;
};

// ---------------------------------------------------------------- Hình 4.5: DAG marketplace_batch
figs["fig-4-5-dag-marketplace-batch"] = () => {
  const tasks = [["sensor", "window_settled", "orch"], ["s1", "silver", "batch"], ["s2", "dimensions", "batch"],
    ["s3", "facts", "batch"], ["s4", "marts", "batch"], ["s5", "quality", "gate"],
    ["s6", "publish", "batch"], ["s7", "promote", "batch"]];
  return `digraph G { rankdir=LR; ${HEAD}
  graph [nodesep=0.3, ranksep=0.32];
  ${cluster("dag", "DAG marketplace_batch", "orch", [
    ...tasks.map(([id, l, ly]) => n(id, l, "proc", ly, ly === "gate" ? ", penwidth=2.6" : "")),
    ...tasks.slice(1).map(([id], i) => e(tasks[i][0], id)),
  ])}
}`;
};

// ---------------------------------------------------------------- Hình 2.5: truy ngược lineage
const store2 = (id, title, keys, ly) =>
  `${id} [shape=cylinder, style=filled, color="${C[ly][0]}", fillcolor="${C[ly][1]}", margin="0.18,0.1", label=<<B>${title}</B><BR/>${keys.map(t).join("<BR/>")}>];`;
figs["fig-2-5-truy-nguoc-lineage"] = () => `digraph G { rankdir=TB; ${HEAD}
  graph [nodesep=0.6, ranksep=0.42];
  ${store2("cache", "PostgreSQL cache", ["marketplace_offer_current"], "serve")}
  ${store2("fact", "Gold · star", ["fact_offer_observation"], "lake")}
  ${store2("silver", "Silver", ["offer_observations_v2"], "lake")}
  ${store2("rec", "Bronze · records", ["*.jsonl.gz"], "lake")}
  ${store2("raw", "Bronze · raw", ["metadata.json", "part-N.bin.gz"], "lake")}
  ${store2("audit", "PostgreSQL audit", ["crawl_request_attempt"], "crawl")}
  ${e("cache", "fact", `${BOLD}, label=<  ${t("observation_id")}>`)}
  ${e("fact", "silver", `${BOLD}, label=<  ${t("observation_id")}>`)}
  ${e("silver", "rec", `${BOLD}, label=<  ${t("record_id")}>`)}
  ${e("rec", "raw", `${BOLD}, label=<  ${t("raw_artifact_id")}>`)}
  ${e("fact", "audit", `label=<${t("crawl_run_id")}>`)}
  ${e("raw", "rec", `${DASH}, label="reparse  ", constraint=false`)}
  { rank=same; fact; audit; }
}`;

// ---------------------------------------------------------------- Hình 1.3: triển khai local
figs["fig-1-3-trien-khai-local"] = () => `digraph G { rankdir=TB; ${HEAD}
  graph [nodesep=0.3, ranksep=0.6, compound=true];
  ${cluster("crawl", "crawl · crawl-browser", "crawl", [
    n("cw", "crawl-worker", "proc", "crawl"), n("cwl", "crawl-worker-lazada", "proc", "crawl")])}
  ${cluster("speed", "speed", "speed", [n("sp", "speed", "proc", "speed")])}
  ${cluster("core", "Lõi (luôn chạy)", "lake", [
    n("minio", "MinIO", "store", "lake"), n("kafka", "Kafka", "store", "lake"),
    n("pg", "postgres-dw", "store", "lake"), n("redis", "Redis", "store", "lake"),
    n("es", "Elasticsearch", "store", "lake"),
    "{ rank=same; minio; kafka; pg; redis; es; }", "minio -> kafka -> pg -> redis -> es [style=invis];"], "penwidth=2.4;")}
  ${cluster("batch", "batch · orchestration", "batch", [
    n("bo", "batch-once", "proc", "batch"),
    n("af", "Airflow<BR/>scheduler · api-server<BR/>dag-processor", "proc", "orch")])}
  ${cluster("serve", "serve · ops", "serve", [
    n("sup", "Superset", "proc", "serve"), n("esp", "es-projector", "proc", "serve"), n("kib", "Kibana", "proc", "serve")])}
  ${cluster("obs", "compose observability", "obs", [
    n("obsn", "Alloy · Prometheus<BR/>Loki · Grafana", "proc", "obs")])}
  ${["cw", "cwl"].map((w) => [e(w, "minio"), e(w, "kafka"), e(w, "pg")].join(" ")).join(" ")}
  ${e("sp", "kafka")} ${e("sp", "pg")} ${e("sp", "redis")} ${e("sp", "es")}
  ${e("minio", "bo", "dir=back")} ${e("pg", "bo", "dir=back")}
  ${e("bo", "af", `${DASH}, dir=back, label="  DockerOperator"`)}
  ${e("pg", "sup", "dir=back")} ${e("pg", "esp", "dir=back")} ${e("redis", "esp", "dir=back")}
  ${e("es", "esp", "dir=back")} ${e("es", "kib", "dir=back")}
  ${e("es", "obsn", `${CTRL}, dir=back, ltail=cluster_core, label="scrape"`)}
}`;

// ---------------------------------------------------------------- Hình 1.4: triển khai hybrid
figs["fig-1-4-trien-khai-hybrid"] = () => `digraph G { rankdir=LR; ${HEAD}
  graph [nodesep=0.35, ranksep=0.7];
  ${cluster("local", "Máy local (Docker)", "orch", [
    n("crawler", "crawler<BR/>frontier", "proc", "crawl"),
    n("minio", "MinIO<BR/>Bronze", "store", "lake"),
    n("kafka", "Kafka<BR/>speed Kafka", "store", "kafka"),
    n("pg", `PostgreSQL<BR/>${t("cache.*")}`, "store", "serve"),
    n("bi", "Superset<BR/>Kibana", "ext", "serve"),
    "{ rank=same; minio; kafka; pg; }", "{ rank=same; crawler; bi; }"])}
  ${cluster("s3", "AWS S3", "cloud", [
    n("sb", "Bronze", "store", "lake", ", penwidth=2.2"),
    n("ss", "Silver", "store", "lake"),
    n("sg", "Gold", "store", "lake"),
    "{ rank=same; sb; ss; sg; }", "sg -> sb -> ss [style=invis];"])}
  ${cluster("dbx", "Databricks", "cloud", [
    n("jb", "job batch", "proc", "batch"),
    n("js", "job speed<BR/>lakehouse", "proc", "speed")])}
  ${e("crawler", "minio", BOLD)} ${e("crawler", "kafka")}
  ${e("minio", "sb", `${BOLD}, label="mc mirror"`)}
  ${e("sb", "jb", BOLD)} ${e("sb", "js")}
  ${e("ss", "jb", `${BOLD}, dir=back`)} ${e("sg", "jb", `${BOLD}, dir=back`)} ${e("sg", "js", "dir=back")}
  ${e("pg", "sg", `${DASH}, dir=back, color="#c62828", fontcolor="#c62828", label="chưa tự động"`)}
  ${e("bi", "pg", "dir=back")}
  pg -> kafka -> minio [style=invis]; bi -> crawler [style=invis];
}`;

// ---------------------------------------------------------------- Hình 11.1: giám sát
figs["fig-11-1-giam-sat"] = () => `digraph G { rankdir=LR; ${HEAD}
  graph [nodesep=0.2, ranksep=0.6];
  ${cluster("infra", "Hạ tầng", "orch", [
    n("cad", "cAdvisor · host", "ext", "plain"),
    n("exp", "Kafka · Redis ·<BR/>Elasticsearch · MinIO", "ext", "plain"),
    n("probe", "HTTP probe", "ext", "plain"),
    n("dlog", "log container", "ext", "plain")])}
  ${cluster("air", "Airflow", "orch", [
    n("statsd", "StatsD", "ext", "plain"),
    n("adb", "metadata DB", "store", "orch"),
    n("alog", "log task", "ext", "plain")])}
  ${cluster("pipe", "Pipeline", "crawl", [
    n("sql", `PostgreSQL ${t("audit.*")}`, "store", "crawl")])}
  ${n("alloy", "Grafana Alloy", "proc", "obs", ", penwidth=2.4")}
  ${n("prom", "Prometheus", "store", "obs")}
  ${n("loki", "Loki", "store", "obs")}
  ${n("graf", "Grafana", "ext", "obs", ", penwidth=2.2")}
  ${n("dash", "dashboard", "note", "obs")}
  ${n("alert", "cảnh báo", "note", "gate")}
  ${["cad", "exp", "probe", "statsd", "adb", "sql"].map((s) => e(s, "alloy")).join(" ")}
  ${e("dlog", "alloy", DASH)} ${e("alog", "alloy", DASH)}
  ${e("alloy", "prom", `${BOLD}, label="metrics"`)} ${e("alloy", "loki", `${BOLD}, style=dashed, label="log"`)}
  ${e("prom", "graf")} ${e("loki", "graf")} ${e("graf", "dash")} ${e("graf", "alert")}
}`;

// ---------------------------------------------------------------- Hình 4.7: DAG bảo trì
figs["fig-4-7-dag-bao-tri"] = () => `digraph G { rankdir=TB; ${HEAD}
  graph [nodesep=0.3, ranksep=0.55];
  ${cluster("dag", "DAG marketplace_maintenance", "orch", [
    n("prune", "prune_raw", "proc", "orch"),
    n("backup", "backup", "proc", "orch", ", penwidth=2.4"),
    n("snap", "storage_snapshot", "proc", "orch"),
    e("prune", "backup"), e("backup", "snap"), "{ rank=same; prune; backup; snap; }"])}
  ${cluster("bk", "Bản sao lưu", "lake", [
    n("g", "Gold<BR/>manifests · current.json<BR/>run được trỏ tới", "store", "lake"),
    n("bs", "Bronze · Silver", "store", "lake"),
    n("pgd", "pg_dump<BR/>audit · cache", "store", "serve"),
    n("sha", "SHA-256<BR/>từng file", "note", "plain")], "labelloc=b;")}
  ${e("backup", "g", `${BOLD}, label="1"`)} ${e("backup", "bs", `${BOLD}, label="2"`)}
  ${e("backup", "pgd")} ${e("backup", "sha")}
  { rank=same; g; bs; pgd; sha; }
}`;

// ---------------------------------------------------------------- Hình 6.1: cửa sổ ngày (SVG tay)
figs["fig-6-1-cua-so-ngay"] = () => {
  const W = 900, F = "Helvetica, Arial, sans-serif";
  const COL = { ok: C.batch, lost: C.gate, redo: C.lake, idle: C.plain };
  const days = ["N-3", "N-2", "N-1", "N"];
  const bw = 64, bh = 40, gap = 6;
  let s = "";
  const text = (x, y, str, o = {}) =>
    `<text x="${x}" y="${y}" font-family="${F}" font-size="${o.size ?? 15}" fill="${o.fill ?? "#212121"}" text-anchor="${o.anchor ?? "middle"}" font-weight="${o.bold ? "bold" : "normal"}">${str}</text>`;
  // một dải partition ngày; kinds[i] in ok|lost|redo
  const strip = (x, y, title, kinds) => {
    let g = text(x + (4 * bw + 3 * gap) / 2, y - 10, title, { size: 14, fill: "#455a64" });
    days.forEach((d, i) => {
      const k = kinds[i], [line, fill] = COL[k], bx = x + i * (bw + gap);
      g += `<rect x="${bx}" y="${y}" width="${bw}" height="${bh}" rx="6" fill="${fill}" stroke="${line}" stroke-width="${k === "redo" || k === "lost" ? 2.4 : 1.6}"${k === "lost" ? ' stroke-dasharray="6 4"' : ""}/>`;
      g += text(bx + bw / 2, y + 26, k === "lost" ? `${d} ✕` : d, { fill: k === "lost" ? COL.lost[0] : "#212121", bold: k !== "ok" });
    });
    return g;
  };
  const arrow = (x1, y, x2, label) =>
    `<line x1="${x1}" y1="${y}" x2="${x2 - 10}" y2="${y}" stroke="#37474f" stroke-width="2"/>` +
    `<path d="M${x2} ${y} l-12 -6 v12 z" fill="#37474f"/>` + text((x1 + x2) / 2, y - 10, label, { size: 14 });
  const sw = 4 * bw + 3 * gap;
  const x0 = 220, x1 = x0 + sw + 120;
  const rows = [
    { y: 70, title: "Cách ghi cũ", sub: "cắt tại as_of, ghi đè", after: ["redo", "redo", "redo", "lost"], note: "partition mới bị mất" },
    { y: 205, title: "Cửa sổ ngày", sub: "chỉ thay partition sở hữu", after: ["ok", "redo", "redo", "ok"], note: "partition mới giữ nguyên" },
  ];
  rows.forEach((r, i) => {
    const [line, fill] = i === 0 ? C.gate : C.batch;
    s += `<rect x="12" y="${r.y - 34}" width="${W - 24}" height="${bh + 80}" rx="10" fill="${i === 0 ? "#fffafa" : "#fbfffb"}" stroke="${line}" stroke-width="1.6" stroke-dasharray="7 4"/>`;
    s += text(28, r.y + 14, r.title, { anchor: "start", bold: true, size: 17, fill: line });
    s += text(28, r.y + 36, r.sub, { anchor: "start", size: 13, fill: "#455a64" });
    s += strip(x0, r.y, "sau run mới", ["ok", "ok", "ok", "ok"]);
    s += arrow(x0 + sw + 14, r.y + bh / 2, x1 - 14, "run cũ chạy sau");
    s += strip(x1, r.y, "sau run cũ", r.after);
    if (i === 0) {
      const cx = x1 + 3 * (bw + gap) - gap / 2;
      s += `<line x1="${cx}" y1="${r.y - 4}" x2="${cx}" y2="${r.y + bh + 6}" stroke="${C.gate[0]}" stroke-width="2.2" stroke-dasharray="4 3"/>`;
      s += text(cx, r.y + bh + 22, "as_of", { size: 13, fill: C.gate[0], bold: true });
    }
    s += text(28, r.y + 56, r.note, { anchor: "start", size: 13, fill: line, bold: true });
  });
  // chú giải
  const ly = 322;
  [["ok", "partition không đổi"], ["redo", "partition được thay"], ["lost", "partition bị mất"]].forEach(([k, l], i) => {
    const lx = 220 + i * 220, [line, fill] = COL[k];
    s += `<rect x="${lx}" y="${ly}" width="26" height="18" rx="4" fill="${fill}" stroke="${line}" stroke-width="1.8"${k === "lost" ? ' stroke-dasharray="5 3"' : ""}/>`;
    s += text(lx + 34, ly + 14, l, { anchor: "start", size: 14 });
  });
  const H = 352;
  return { svg: `<svg xmlns="http://www.w3.org/2000/svg" width="${W}" height="${H}" viewBox="0 0 ${W} ${H}"><rect width="${W}" height="${H}" fill="white"/>${s}</svg>` };
};

const only = process.argv.slice(2);
for (const [name, make] of Object.entries(figs)) {
  if (only.length && !only.includes(name)) continue;
  const r = make();
  console.log(typeof r === "string" ? await renderDot(name, r) : saveSvg(name, r.svg));
}
