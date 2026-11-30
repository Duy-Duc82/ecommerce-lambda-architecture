// Vẽ các biểu đồ UML (use case, state, sequence, activity) của báo cáo bằng PlantUML.
// Cần Java và plantuml.jar 1.2024.7 (Maven Central: net.sourceforge.plantuml:plantuml:1.2024.7).
// Không cần Graphviz: use case và state dùng `!pragma layout smetana`.
// Chạy: PLANTUML_JAR=<đường dẫn jar> node build-uml.mjs [tên ...]
//   -> svg/<tên>.svg và ../<tên>.pdf (thư mục figures/ của báo cáo)
import { readdirSync, existsSync, mkdirSync } from "node:fs";
import { execFileSync } from "node:child_process";
import { join } from "node:path";
import { HERE, SVG_DIR } from "./style.mjs";
import { svgToPdf } from "./svg2pdf.mjs";

const jar = process.env.PLANTUML_JAR ?? join(HERE, "plantuml.jar");
if (!existsSync(jar)) throw new Error(`Không thấy PlantUML: ${jar} (đặt PLANTUML_JAR)`);
const UML = join(HERE, "uml");
const want = process.argv.slice(2);
const files = readdirSync(UML)
  .filter((f) => f.endsWith(".puml"))
  .filter((f) => !want.length || want.includes(f.replace(/\.puml$/, "")));
mkdirSync(SVG_DIR, { recursive: true });
execFileSync("java", ["-Djava.awt.headless=true", "-jar", jar, "-charset", "UTF-8", "-tsvg", "-o", SVG_DIR,
  ...files.map((f) => join(UML, f))], { stdio: "inherit" });
for (const f of files) console.log(svgToPdf(join(SVG_DIR, f.replace(/\.puml$/, ".svg"))));
