// Hình fig-3-0-cong-nghe: các công nghệ của hệ thống, xếp theo tầng như các mục của Chương 3 (không ghi phiên bản;
// phiên bản nằm ở Bảng tab:tech).
// Logo: npm simple-icons@13.21.0 (màu thương hiệu). Công cụ không có trong simple-icons (requests, Playwright, Loki,
// Grafana Alloy) dùng ô chữ viết tắt; Delta Lake vẽ bằng ký hiệu tam giác (giống icons/delta.png của báo cáo tuần).
// Chạy (trong docs/report/figures/src):
//   npm i @viz-js/viz@3.11.0 simple-icons@13.21.0   (một lần)
//   node tech-stack.mjs   -> svg/fig-3-0-cong-nghe.svg và ../fig-3-0-cong-nghe.pdf
import * as si from "simple-icons";
import { C, saveSvg } from "./style.mjs";

const icon = (key) => ({ kind: "si", ...si[key] });
const mono = (text, hex) => ({ kind: "mono", text, hex });
const DELTA = { kind: "delta", hex: "00ADD4" };

// [tầng, màu (style.mjs C), [[tên, logo]]]
const L = {
  crawl: ["Thu thập", "crawl", [["requests", mono("rq", "3776AB")], ["Playwright", mono("PW", "2EAD33")]]],
  kafka: ["Truyền tin", "kafka", [["Apache Kafka", icon("siApachekafka")]]],
  proc: ["Xử lý", "batch", [["Apache Spark", icon("siApachespark")], ["Structured\nStreaming", icon("siApachespark")]]],
  store: ["Lưu trữ", "lake", [["MinIO", icon("siMinio")], ["Delta Lake", DELTA], ["PostgreSQL", icon("siPostgresql")]]],
  ml: ["Học máy", "speed", [["scikit-learn", icon("siScikitlearn")]]],
  serve: ["Phục vụ", "serve", [["Elasticsearch", icon("siElasticsearch")], ["Kibana", icon("siKibana")], ["Redis", icon("siRedis")], ["Apache Superset", icon("siApachesuperset")]]],
  orch: ["Điều phối", "orch", [["Apache Airflow", icon("siApacheairflow")]]],
  obs: ["Giám sát", "obs", [["Grafana Alloy", mono("Al", "F46800")], ["Prometheus", icon("siPrometheus")], ["Loki", mono("Lk", "F2A900")], ["Grafana", icon("siGrafana")]]],
  base: ["Ngôn ngữ và triển khai", "src", [["Python", icon("siPython")], ["Docker Compose", icon("siDocker")]]],
};
// Các hàng của hình (trên -> dưới); hàng cuối là nền chung cho mọi tầng.
const ROWS = [["crawl", "kafka", "proc"], ["store", "ml"], ["serve", "orch"], ["obs"], ["base"]];

const TW = 118, TH = 84, PADX = 10, HEAD = 30, GAP = 14, LOGO = 38, M = 8;
const esc = (s) => s.replace(/&/g, "&amp;").replace(/</g, "&lt;");
const FONT = 'font-family="Helvetica,Arial,sans-serif"';

function logo(l, cx, y) {
  const x = cx - LOGO / 2;
  if (l.kind === "si") return `<g transform="translate(${x},${y}) scale(${LOGO / 24})"><path d="${l.path}" fill="#${l.hex}"/></g>`;
  if (l.kind === "delta") return `<path d="M${cx},${y + 2} L${x + LOGO},${y + LOGO - 3} L${x},${y + LOGO - 3} Z" fill="none" stroke="#${l.hex}" stroke-width="7" stroke-linejoin="miter"/>`;
  return `<rect x="${x}" y="${y}" width="${LOGO}" height="${LOGO}" rx="8" fill="#${l.hex}"/>` +
    `<text x="${cx}" y="${y + LOGO / 2 + 6}" ${FONT} font-size="17" font-weight="bold" fill="white" text-anchor="middle">${esc(l.text)}</text>`;
}
function tile(name, l, cx, y) {
  const lines = name.split("\n");
  const ty = y + LOGO + 22 - (lines.length - 1) * 7;
  return logo(l, cx, y + 8) + lines.map((s, i) =>
    `<text x="${cx}" y="${ty + i * 15}" ${FONT} font-size="13" fill="#212121" text-anchor="middle">${esc(s)}</text>`).join("");
}

const natural = (row) => row.reduce((w, k) => w + L[k][2].length * TW + 2 * PADX, 0) + GAP * (row.length - 1);
const W = Math.max(...ROWS.map(natural));
let y = M, out = "";
for (const row of ROWS) {
  const extra = (W - natural(row)) / row.reduce((n, k) => n + L[k][2].length, 0); // chia đều phần dư cho các ô
  let x = M;
  for (const k of row) {
    const [title, layer, tools] = L[k];
    const [line, fill] = C[layer];
    const w = tools.length * (TW + extra) + 2 * PADX;
    out += `<rect x="${x}" y="${y}" width="${w}" height="${HEAD + TH + 6}" rx="8" fill="${fill}" stroke="${line}" stroke-width="1.6"/>` +
      `<text x="${x + 12}" y="${y + 21}" ${FONT} font-size="16" font-weight="bold" fill="${line}">${esc(title)}</text>`;
    tools.forEach(([name, l], i) => {
      const cx = x + PADX + (TW + extra) * (i + 0.5);
      out += `<rect x="${cx - TW / 2 + 4}" y="${y + HEAD}" width="${TW - 8}" height="${TH - 4}" rx="6" fill="white" stroke="#cfd8dc" stroke-width="1"/>`;
      out += tile(name, l, cx, y + HEAD);
    });
    x += w + GAP;
  }
  y += HEAD + TH + 6 + GAP;
}
const H = y - GAP + M;
const svg = `<svg xmlns="http://www.w3.org/2000/svg" width="${W + 2 * M}pt" height="${H}pt" viewBox="0 0 ${W + 2 * M} ${H}">` +
  `<rect width="100%" height="100%" fill="white"/>${out}</svg>`;
console.log(saveSvg("fig-3-0-cong-nghe", svg));
