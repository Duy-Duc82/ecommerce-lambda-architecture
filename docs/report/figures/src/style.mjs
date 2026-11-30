// Kiểu vẽ chung cho các sơ đồ Graphviz của báo cáo (cùng bảng màu với báo cáo tuần).
// Quy ước: hình chỉ ghi tên khối và chiều luồng; tham số (số lượng, cấu hình) nằm trong phần chữ.
import { instance } from "@viz-js/viz";
import { writeFileSync, mkdirSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { svgToPdf } from "./svg2pdf.mjs";

export const HERE = dirname(fileURLToPath(import.meta.url));
export const SVG_DIR = join(HERE, "svg");

// Màu theo tầng: [viền/chữ đậm, nền nhạt]
export const C = {
  src: ["#455a64", "#eceff1"], crawl: ["#00838f", "#e0f7fa"], lake: ["#1565c0", "#e3f2fd"],
  kafka: ["#c62828", "#ffebee"], speed: ["#6a1b9a", "#f3e5f5"], batch: ["#2e7d32", "#e8f5e9"],
  serve: ["#e65100", "#fff3e0"], orch: ["#37474f", "#eceff1"], obs: ["#5d4037", "#efebe9"],
  gate: ["#c62828", "#ffebee"], cloud: ["#ff6f00", "#fff8e1"], plain: ["#757575", "#ffffff"],
};
export const SHAPE = { store: "cylinder", topic: "hexagon", proc: "box", ext: "box", dec: "diamond", note: "note" };

export const HEAD = `
  graph [fontname="Helvetica", fontsize=15, bgcolor="white", pad=0.2, nodesep=0.3, ranksep=0.45, newrank=true];
  node  [fontname="Helvetica", fontsize=14, penwidth=1.6, margin="0.12,0.06", fontcolor="#212121"];
  edge  [fontname="Helvetica", fontsize=13, color="#37474f", fontcolor="#212121", penwidth=1.6, arrowsize=0.8];`;

export const lab = (s) => (s.includes("<") ? `<${s}>` : `"${s}"`);
export function n(id, label, kind, layer, extra = "") {
  const [line, fill] = C[layer];
  const style = kind === "proc" ? "rounded,filled" : "filled";
  return `${id} [label=${lab(label)}, shape=${SHAPE[kind]}, style="${style}", color="${line}", fillcolor="${fill}"${extra}];`;
}
export function cluster(id, title, layer, body, extra = "") {
  const [line] = C[layer];
  return `subgraph cluster_${id} { label=<<B>${title}</B>>; fontcolor="${line}"; color="${line}"; style="rounded,dashed"; penwidth=1.8; margin=10; ${extra}
    ${body.join("\n    ")}
  }`;
}
export const e = (a, b, attrs = "") => `${a} -> ${b}${attrs ? ` [${attrs}]` : ""};`;
export const BOLD = 'penwidth=2.6, color="#263238"';
export const DASH = "style=dashed";
export const t = (s) => `<FONT FACE="Courier" POINT-SIZE="13"><B>${s}</B></FONT>`;

let viz;
// Ghi svg/<name>.svg rồi ../<name>.pdf (figures/ của báo cáo).
export async function renderDot(name, dot, engine = "dot") {
  viz ??= await instance();
  mkdirSync(SVG_DIR, { recursive: true });
  const svgPath = join(SVG_DIR, `${name}.svg`);
  writeFileSync(svgPath, viz.renderString(dot, { format: "svg", engine }));
  return svgToPdf(svgPath);
}
export function saveSvg(name, svg) {
  mkdirSync(SVG_DIR, { recursive: true });
  const svgPath = join(SVG_DIR, `${name}.svg`);
  writeFileSync(svgPath, svg);
  return svgToPdf(svgPath);
}
