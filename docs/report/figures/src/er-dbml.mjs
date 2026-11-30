// Vẽ sơ đồ ER từ file DBML (định dạng của https://dbdiagram.io) theo kiểu dbdiagram: header màu, mỗi cột
// một dòng, đánh dấu PK/FK, chân gà ở phía "nhiều", TableGroup thành khung nét đứt. File .dbml là nguồn sự
// thật; dán nó vào https://dbdiagram.io/d sẽ ra cùng nội dung (vị trí bảng trên dbdiagram kéo tay).
//
// Chạy (trong docs/report/figures/src):
//   npm i @viz-js/viz@3.11.0 @dbml/core@3.14.1     (một lần)
//   node er-dbml.mjs                 -> vẽ mọi hình trong FIGS
//   node er-dbml.mjs star-schema     -> chỉ vẽ hình "star-schema" (khoá trong FIGS)
// Kết quả: svg/<tên hình>.svg và ../<tên hình>.pdf (PDF qua Edge/Chrome headless, xem svg2pdf.mjs).
//
// Bố cục: bảng xếp theo cột (FIGS.columns, trái -> phải, trong cột trên -> dưới). Cột "anchor" xếp sát nhau;
// các cột khác đặt mỗi bảng ngang trọng tâm các dòng nối tới nó (giảm cạnh chéo). Vị trí được ghim, Graphviz
// (neato, splines) chỉ vẽ đường nối giữa đúng cột khoá.
// Quy ước trong DBML: màu header lấy từ [headercolor: #...]; Ref có tên bắt đầu bằng "logical" là quan hệ
// logic (DDL không có FOREIGN KEY) và được vẽ nét đứt.
import { readFileSync } from "node:fs";
import { join } from "node:path";
import dbmlCore from "@dbml/core";
import { instance } from "@viz-js/viz";
import { HERE, saveSvg } from "./style.mjs";

const { Parser } = dbmlCore;

// Mỗi hình: src = file DBML (mặc định er/<tên>.dbml); tables = tập bảng được vẽ (mặc định: tất cả);
// fields = cách lọc cột theo bảng: "pk" (chỉ khoá chính), "keys" (khoá chính + khoá ngoại), mặc định mọi cột.
// Quan hệ chỉ được vẽ khi cả hai bảng và cả hai cột đều có trên hình. groups = khung tự đặt [{label, tables}].
const STAR_DIMS = ["dim_date", "dim_marketplace", "dim_listing_flags", "dim_product_listing", "dim_seller", "dim_brand",
  "dim_category", "bridge_category_ancestry"];
const OTHER_FACTS = ["fact_price_snapshot_daily", "fact_price_change", "fact_counter_daily", "fact_category_page_daily", "fact_crawl_attempt"];
const FIGS = {
  // (a) star cổ điển: fact chi tiết nhất ở giữa, 7 dimension và bridge quanh nó.
  "star-schema": {
    out: "fig-2-3-star-schema",
    tables: ["fact_offer_observation", ...STAR_DIMS],
    groups: [
      { label: "Dimension dùng chung", tables: ["dim_date", "dim_marketplace", "dim_listing_flags"] },
      { label: "Fact", tables: ["fact_offer_observation"] },
      { label: "Dimension sản phẩm", tables: ["dim_product_listing", "dim_seller", "dim_brand", "dim_category", "bridge_category_ancestry"] },
    ],
    columns: [
      ["dim_date", "dim_marketplace", "dim_listing_flags"],
      ["fact_offer_observation"],
      ["dim_product_listing", "dim_seller", "dim_brand", "dim_category", "bridge_category_ancestry"],
    ],
    anchor: 1, colGap: 60, types: false, centerColumns: true,
  },
  // (b) chòm fact: 5 fact còn lại (chỉ khoá) quanh các dimension (chỉ khoá chính) ở cột giữa.
  "fact-constellation": {
    src: "star-schema",
    out: "fig-2-3b-fact-constellation",
    tables: [...OTHER_FACTS, ...STAR_DIMS.filter((t) => t !== "bridge_category_ancestry")],
    fields: Object.fromEntries([...OTHER_FACTS.map((t) => [t, "keys"]), ...STAR_DIMS.map((t) => [t, "pk"])]),
    groups: [
      { label: "Fact theo sản phẩm", tables: ["fact_price_snapshot_daily", "fact_price_change", "fact_counter_daily"] },
      { label: "Dimension", tables: ["dim_product_listing", "dim_seller", "dim_brand", "dim_listing_flags", "dim_date", "dim_marketplace", "dim_category"] },
      { label: "Fact theo trang", tables: ["fact_category_page_daily", "fact_crawl_attempt"] },
    ],
    columns: [
      ["fact_counter_daily", "fact_price_snapshot_daily", "fact_price_change"],
      ["dim_date", "dim_marketplace", "dim_listing_flags", "dim_product_listing", "dim_seller", "dim_brand", "dim_category"],
      ["fact_category_page_daily", "fact_crawl_attempt"],
    ],
    anchor: 0, colGap: 62, rowGap: 12, types: false,
  },
  "audit": {
    out: "fig-3-6-er-audit",
    groupLabels: { crawl: "Thu thập", batch: "Batch" },
    bands: [
      { columns: [["crawl_frontier"], ["crawl_request_attempt"], ["crawl_run", "crawl_source_state"]], anchor: 1 },
      { columns: [["marketplace_quality_result"], ["marketplace_batch_run"], ["marketplace_cache_version"]], anchor: 1 },
    ],
  },
};

const esc = (s) => String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
const PK_C = "#b8860b", FK_C = "#607d8b", LINE = "#78909c";
const COL_GAP0 = 82, ROW_GAP0 = 16, GROUP_PAD = 12, GROUP_LABEL = 24; // điểm (pt)

function load(file) {
  const db = new Parser().parse(readFileSync(file, "utf8"), "dbml");
  const tables = new Map(), refs = [], groups = [];
  for (const s of db.schemas) {
    for (const t of s.tables) tables.set(t.name, t);
    refs.push(...s.refs);
    groups.push(...s.tableGroups);
  }
  return { tables, refs, groups };
}

// Lọc bảng/cột theo cấu hình hình vẽ; trả về bảng (bản sao nhẹ), quan hệ còn hiển thị và khung nhóm.
function view({ tables, refs, groups }, cfg) {
  const keep = new Set(cfg.tables ?? tables.keys());
  const fkOf = (t) => new Set(refs.flatMap((r) => r.endpoints.filter((e) => e.tableName === t && e.relation === "*").flatMap((e) => e.fieldNames)));
  const out = new Map();
  for (const name of keep) {
    const t = tables.get(name);
    if (!t) throw new Error(`không có bảng ${name}`);
    const pk = new Set(t.fields.filter((f) => f.pk).map((f) => f.name));
    for (const ix of t.indexes) if (ix.pk) for (const c of ix.columns) pk.add(c.value);
    const mode = cfg.fields?.[name], fk = fkOf(name);
    const fields = t.fields.filter((f) => !mode || pk.has(f.name) || (mode === "keys" && fk.has(f.name)));
    out.set(name, { name, headerColor: t.headerColor, indexes: t.indexes, fields });
  }
  const shown = (e) => out.has(e.tableName) && e.fieldNames.every((f) => out.get(e.tableName).fields.some((x) => x.name === f));
  const vis = refs.filter((r) => r.endpoints.every(shown));
  const frames = cfg.groups ?? groups.map((g) => ({ label: cfg.groupLabels?.[g.name] ?? g.name, tables: g.tables.map((t) => t.name).filter((t) => out.has(t)) }))
    .filter((g) => g.tables.length);
  return { tables: out, refs: vis, groups: frames };
}

function tableLabel(t, fkCols, showTypes = true) {
  const pkCols = new Set(t.fields.filter((f) => f.pk).map((f) => f.name));
  for (const ix of t.indexes) if (ix.pk) for (const c of ix.columns) pkCols.add(c.value);
  const color = t.headerColor || "#455a64";
  const rows = t.fields.map((f, i) => {
    const bg = i % 2 ? "#ffffff" : "#f4f7fa";
    const pk = pkCols.has(f.name), fk = fkCols.has(f.name);
    const mark = [pk && `<FONT COLOR="${PK_C}">PK</FONT>`, fk && `<FONT COLOR="${FK_C}">FK</FONT>`].filter(Boolean).join(" ");
    const name = pk ? `<B>${esc(f.name)}</B>` : esc(f.name);
    const type = f.type.type_name;
    return `<TR><TD ALIGN="LEFT" BGCOLOR="${bg}" PORT="${f.name}_l"><FONT POINT-SIZE="9"><B>${mark || " "}</B></FONT></TD>` +
      (showTypes ? `<TD ALIGN="LEFT" BGCOLOR="${bg}">${name}</TD>` +
        `<TD ALIGN="RIGHT" BGCOLOR="${bg}" PORT="${f.name}_r"><FONT COLOR="#78909c" POINT-SIZE="11"><I>${esc(type)}</I></FONT></TD></TR>`
        : `<TD ALIGN="LEFT" BGCOLOR="${bg}" PORT="${f.name}_r">${name}</TD></TR>`);
  }).join("");
  return `<<TABLE BORDER="1" CELLBORDER="0" CELLSPACING="0" CELLPADDING="3" COLOR="${color}">` +
    `<TR><TD COLSPAN="${showTypes ? 3 : 2}" BGCOLOR="${color}" CELLPADDING="5"><FONT COLOR="white" POINT-SIZE="14"><B>${esc(t.name)}</B></FONT></TD></TR>${rows}</TABLE>>`;
}

const HEAD = `fontname="Helvetica", bgcolor="white", pad=0.15`;
const NODE = `node [shape=plain, fontname="Helvetica", fontsize=13];`;

export async function erSvg(file, cfg) {
  const viz = await instance();
  const { tables, refs, groups } = view(load(file), cfg);
  const COL_GAP = cfg.colGap ?? COL_GAP0, ROW_GAP = cfg.rowGap ?? ROW_GAP0;
  // Một hoặc nhiều dải ngang (bands), mỗi dải là một danh sách cột; các dải xếp chồng từ trên xuống.
  const bands = cfg.bands ?? [{ columns: cfg.columns, anchor: cfg.anchor }];
  const col = new Map();
  bands.forEach((b) => b.columns.forEach((c, i) => c.forEach((t) => col.set(t, i))));
  for (const t of tables.keys()) if (!col.has(t)) throw new Error(`${t} chưa có trong columns`);

  // Quan hệ: [bảng nhiều, cột, bảng một, cột, nét đứt?]
  const fk = new Map([...tables.keys()].map((t) => [t, new Set()]));
  const rel = refs.map((r) => {
    const many = r.endpoints.find((e) => e.relation === "*") ?? r.endpoints[1];
    const one = r.endpoints.find((e) => e !== many);
    many.fieldNames.forEach((f) => fk.get(many.tableName).add(f));
    return { mt: many.tableName, mf: many.fieldNames[0], ot: one.tableName, of: one.fieldNames[0],
      dashed: !!r.name?.startsWith("logical"), oneToOne: many.relation === "1" };
  });
  const nodes = new Map([...tables.keys()].map((t) => [t, `"${t}" [label=${tableLabel(tables.get(t), fk.get(t), cfg.types !== false)}`]));

  // Lượt 1: đo kích thước từng bảng.
  const sized = JSON.parse(viz.renderString(`digraph { ${NODE} ${[...nodes.values()].map((s) => s + "];").join("\n")} }`, { format: "json" }));
  const size = new Map(sized.objects.map((o) => [o.name, { w: +o.width * 72, h: +o.height * 72, n: tables.get(o.name).fields.length }]));

  // Vị trí (pt, y hướng xuống, tâm bảng).
  const pos = new Map();
  const rowY = (t, f) => {
    const { h, n } = size.get(t), p = pos.get(t);
    const rh = h / (n + 1.35), i = tables.get(t).fields.findIndex((x) => x.name === f);
    return p.y - h / 2 + rh * 1.35 + rh * (i + 0.5);
  };
  const nCol = Math.max(...bands.map((b) => b.columns.length));
  const colW = [...Array(nCol).keys()].map((i) => Math.max(0, ...bands.flatMap((b) => (b.columns[i] ?? []).map((t) => size.get(t).w))));
  const colX = []; let x = 0;
  colW.forEach((w, i) => { colX[i] = x + w / 2; x += w + COL_GAP; });
  const stack = (c, desired, yBase) => {    // đặt lần lượt, không chồng nhau, không cao hơn yBase
    let bottom = yBase - ROW_GAP;
    for (const t of c) {
      const h = size.get(t).h;
      const y = Math.max(desired(t) ?? -Infinity, bottom + ROW_GAP + h / 2);
      pos.set(t, { x: colX[col.get(t)], y });
      bottom = y + h / 2;
    }
  };
  let yBase = 0;
  for (const band of bands) {
    const a = band.anchor ?? 0;
    const order = [...band.columns.keys()].filter((i) => i !== a).sort((i, j) => Math.abs(i - a) - Math.abs(j - a) || i - j);
    // centerAnchor: lặp lại vài lượt, mỗi lượt dời cột anchor xuống giữa chiều cao của các cột còn lại.
    let shift = 0;
    for (let pass = 0; pass < (cfg.centerAnchor ? 3 : 1); pass++) {
    stack(band.columns[a], () => undefined, yBase + shift);
    for (const ci of order) {
      // trọng tâm các dòng (đã đặt) nối tới bảng này
      const desired = (t) => {
        const ys = rel.flatMap((r) => [
          r.ot === t && r.mt !== t && pos.has(r.mt) ? rowY(r.mt, r.mf) : null,
          r.mt === t && r.ot !== t && pos.has(r.ot) ? rowY(r.ot, r.of) : null]).filter((v) => v !== null);
        return ys.length ? ys.reduce((s, v) => s + v, 0) / ys.length : undefined;
      };
      stack(band.columns[ci], desired, yBase);
    }
    const others = order.flatMap((ci) => band.columns[ci]), mine = band.columns[a];
    const ext = (ts) => [Math.min(...ts.map((t) => pos.get(t).y - size.get(t).h / 2)), Math.max(...ts.map((t) => pos.get(t).y + size.get(t).h / 2))];
    const [o0, o1] = ext(others), [m0, m1] = ext(mine);
    shift = Math.max(0, shift + (o0 + o1) / 2 - (m0 + m1) / 2);
    }
    const tablesInBand = band.columns.flat();
    yBase = Math.max(...tablesInBand.map((t) => pos.get(t).y + size.get(t).h / 2)) + 2 * GROUP_PAD + GROUP_LABEL + 18;
  }
  // centerColumns: mỗi cột được dời để tâm theo chiều dọc trùng tâm của cả hình (bố cục star cổ điển).
  if (cfg.centerColumns) {
    const cols = bands.flatMap((b) => b.columns);
    const ext = (ts) => [Math.min(...ts.map((t) => pos.get(t).y - size.get(t).h / 2)), Math.max(...ts.map((t) => pos.get(t).y + size.get(t).h / 2))];
    const [g0, g1] = ext(cols.flat());
    for (const c of cols) { const [c0, c1] = ext(c); const d = (g0 + g1) / 2 - (c0 + c1) / 2; for (const t of c) pos.get(t).y += d; }
  }
  // dời mọi thứ để y nhỏ nhất = 0 (chừa chỗ cho nhãn nhóm)
  const top = Math.min(...[...pos].map(([t, p]) => p.y - size.get(t).h / 2)) - GROUP_PAD - GROUP_LABEL;
  const H = Math.max(...[...pos].map(([t, p]) => p.y + size.get(t).h / 2)) - top + GROUP_PAD;
  for (const p of pos.values()) p.y -= top;

  // Graphviz chỉ vẽ bảng (vị trí ghim) và các điểm ẩn ở góc khung nhóm để khung nằm trong trang.
  const frameBox = groups.map((g) => {
    const ts = g.tables;
    return {
      label: g.label,
      x0: Math.min(...ts.map((t) => pos.get(t).x - size.get(t).w / 2)) - GROUP_PAD,
      x1: Math.max(...ts.map((t) => pos.get(t).x + size.get(t).w / 2)) + GROUP_PAD,
      y0: Math.min(...ts.map((t) => pos.get(t).y - size.get(t).h / 2)) - GROUP_PAD - GROUP_LABEL,
      y1: Math.max(...ts.map((t) => pos.get(t).y + size.get(t).h / 2)) + GROUP_PAD,
    };
  });
  const LOOP = 46;  // chỗ cho cạnh vòng ra mép phải (cùng cột / tự tham chiếu)
  const xMax = Math.max(...[...pos].map(([t, p]) => p.x + size.get(t).w / 2)) + LOOP;
  const pin = (x, y) => `pos="${(x / 72).toFixed(3)},${((H - y) / 72).toFixed(3)}!"`;
  const corners = frameBox.flatMap((f, i) => [`_f${i}a [shape=point, style=invis, width=0, ${pin(f.x0, f.y0)}];`,
    `_f${i}b [shape=point, style=invis, width=0, ${pin(f.x1, f.y1)}];`]).concat(`_xr [shape=point, style=invis, width=0, ${pin(xMax, H / 2)}];`, `_ref [shape=point, style=invis, width=0, ${pin(0, 0)}];`);
  const pinned = [...nodes].map(([t, s]) => `${s}, ${pin(pos.get(t).x, pos.get(t).y)}];`);
  const dot = `digraph er { graph [${HEAD}, overlap=true];
  ${NODE}
  ${pinned.join("\n  ")}
  ${corners.join("\n  ")}
}`;
  let svg = viz.renderString(dot, { format: "svg", engine: "neato" });
  const laid = JSON.parse(viz.renderString(dot, { format: "json", engine: "neato" }));

  // Toạ độ thật trong SVG (y hướng xuống) của bảng và của từng dòng cột.
  const obj = new Map(laid.objects.map((o) => [o.name, o]));
  const box = (t) => { const o = obj.get(t); const [x, y] = o.pos.split(",").map(Number);
    return { x0: x - size.get(t).w / 2, x1: x + size.get(t).w / 2, y: -y }; };
  const rowCenter = (t, f) => {
    const op = obj.get(t)._ldraw_.find((d) => d.op === "T" && d.text === f);
    if (!op) throw new Error(`không thấy cột ${t}.${f}`);
    return -op.pt[1] - 4.3;
  };
  const [rx, ry] = obj.get("_ref").pos.split(",").map(Number);
  const fx = rx, dy = -ry;   // điểm _ref ghim tại (0, 0) của toạ độ tự tính

  // Cạnh: đường cong có tiếp tuyến ngang ở hai đầu (giống dbdiagram); chân gà phía "nhiều", gạch phía "một".
  const crow = (x, y, s) => `M${x + s * 12},${y} L${x},${y - 6} M${x + s * 12},${y} L${x},${y} M${x + s * 12},${y} L${x},${y + 6}` +
    ` M${x + s * 16},${y - 6} L${x + s * 16},${y + 6}`;
  const tee = (x, y, s) => `M${x + s * 9},${y - 6} L${x + s * 9},${y + 6}`;
  let loopK = 0;
  const paths = rel.map(({ mt, mf, ot, of, dashed, oneToOne }) => {
    const A = box(mt), B = box(ot);
    const ya = rowCenter(mt, mf), yb = rowCenter(ot, of);
    const cm = col.get(mt), co = col.get(ot);
    let d, xa, sa, xb, sb;
    if (cm === co) {          // cùng cột: vòng ra mép phải
      xa = A.x1; sa = 1; xb = B.x1; sb = 1;
      const out = Math.max(A.x1, B.x1) + 18 + 9 * (loopK++ % 3);
      d = `M${xa},${ya} C${out},${ya} ${out},${yb} ${xb},${yb}`;
    } else {
      [xa, sa] = cm < co ? [A.x1, 1] : [A.x0, -1];
      [xb, sb] = cm < co ? [B.x0, -1] : [B.x1, 1];
      const k = Math.max(40, Math.abs(xb - xa) * 0.45);
      d = `M${xa},${ya} C${xa + sa * k},${ya} ${xb + sb * k},${yb} ${xb},${yb}`;
    }
    const marks = (oneToOne ? tee(xa, ya, sa) : crow(xa, ya, sa)) + " " + tee(xb, yb, sb);
    return `<path d="${d}" fill="none" stroke="${LINE}" stroke-width="1.4"${dashed ? ' stroke-dasharray="6,4"' : ""}/>` +
      `<path d="${marks}" fill="none" stroke="${LINE}" stroke-width="1.4"/>`;
  }).join("");

  const frames = frameBox.map((f) => {
    const x0 = f.x0 + fx, y0 = f.y0 + dy;
    return `<rect x="${x0}" y="${y0}" width="${f.x1 - f.x0}" height="${f.y1 - f.y0}" rx="10" fill="#fafbfc" stroke="#b0bec5" stroke-width="1.4" stroke-dasharray="6,4"/>` +
      `<text x="${x0 + 10}" y="${y0 + 19}" font-family="Helvetica,Arial,sans-serif" font-size="16" font-weight="bold" fill="#546e7a">${esc(f.label)}</text>`;
  }).join("");
  // Khung nhóm dưới cùng, rồi tới cạnh, rồi bảng (bảng do Graphviz vẽ, nằm sau trong SVG nên ở trên).
  svg = svg.replace(/(<g id="graph0"[^>]*>\s*<title>[^<]*<\/title>\s*<polygon[^>]*\/>)/, `$1${frames}${paths}`);
  return svg;
}

const only = process.argv.slice(2);
for (const [name, cfg] of Object.entries(FIGS)) {
  if (only.length && !only.includes(name)) continue;
  console.log(saveSvg(cfg.out, await erSvg(join(HERE, "er", `${cfg.src ?? name}.dbml`), cfg)));
}
