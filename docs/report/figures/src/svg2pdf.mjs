// Đổi SVG -> PDF vector bằng Edge/Chrome headless (in một trang HTML có @page đúng cỡ SVG).
// Chạy: node svg2pdf.mjs <file.svg> [...]   -> ghi ../<tên>.pdf (thư mục figures/ của báo cáo)
import { readFileSync, writeFileSync, mkdtempSync, existsSync, statSync } from "node:fs";
import { execFileSync } from "node:child_process";
import { basename, resolve, join, dirname } from "node:path";
import { tmpdir } from "node:os";
import { fileURLToPath } from "node:url";

const HERE = dirname(fileURLToPath(import.meta.url));
const browser = [
  process.env.BROWSER,
  "C:/Program Files (x86)/Microsoft/Edge/Application/msedge.exe",
  "C:/Program Files/Google/Chrome/Application/chrome.exe",
  "/usr/bin/chromium", "/usr/bin/google-chrome",
].filter(Boolean).find((p) => existsSync(p));
if (!browser) throw new Error("Cần Edge hoặc Chrome (đặt biến BROWSER)");
const tmp = mkdtempSync(join(tmpdir(), "svg2pdf-"));

export function svgToPdf(f) {
  const svg = readFileSync(f, "utf8").replace(/<\?xml[^>]*>/, "").replace(/<!DOCTYPE[^>]*>/, "");
  const num = (v) => parseFloat(String(v));
  const px = (v) => (String(v).endsWith("pt") ? num(v) * 4 / 3 : num(v));
  const tag = svg.match(/<svg[^>]*>/)[0];
  const w0 = tag.match(/\bwidth="([^"]+)"/)?.[1], h0 = tag.match(/\bheight="([^"]+)"/)?.[1];
  let w, h;
  if (w0 && h0 && !w0.endsWith("%")) { w = px(w0); h = px(h0); }
  else { const vb = tag.match(/viewBox="([^"]+)"/)[1].trim().split(/[ ,]+/).map(Number); w = vb[2]; h = vb[3]; }
  w = Math.ceil(w) + 1; h = Math.ceil(h) + 1;
  const html = `<!doctype html><meta charset="utf-8"><style>
@page{size:${w}px ${h}px;margin:0}html,body{margin:0;padding:0;overflow:hidden}
body>svg{display:block;width:${w - 1}px;height:${h - 1}px}</style>${svg}`;
  const page = join(tmp, basename(f) + ".html");
  writeFileSync(page, html);
  const out = resolve(HERE, "..", basename(f).replace(/\.svg$/, ".pdf"));
  // Hồ sơ riêng cho mỗi lần gọi: không dính vào Edge đang mở (nếu dính, tiến trình không thoát).
  // Edge đôi khi ghi xong PDF mà không thoát: hết giờ thì coi là xong nếu file mới đã có.
  const before = existsSync(out) ? statSync(out).mtimeMs : 0;
  try {
    execFileSync(browser, ["--headless", "--disable-gpu", "--no-pdf-header-footer", "--no-first-run",
      `--user-data-dir=${mkdtempSync(join(tmp, "profile-"))}`,
      `--print-to-pdf=${out}`, "file:///" + page.split("\\").join("/")], { stdio: "ignore", timeout: 60000 });
  } catch (err) {
    if (!(existsSync(out) && statSync(out).mtimeMs > before && statSync(out).size > 0)) throw err;
  }
  return out;
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  for (const f of process.argv.slice(2)) console.log(svgToPdf(f));
}
