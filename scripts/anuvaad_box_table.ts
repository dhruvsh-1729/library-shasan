// A box file's स्वरूप anuvaad as a box-format table (Sahebji, 6 Dec 2026),
// from the rows scripts/anuvaad_box_file.ts saved (`<out>.rows.json`; a box
// run in parts with --part gives several, put back in the box's order):
//
//   npx tsx --env-file=.env scripts/anuvaad_box_table.ts <rows.json>[,<rows.json>…] <out.pdf> ["title"]

import { readFileSync, writeFileSync } from "node:fs";
import { buildBoxAnuvaadPdf, type BoxAnuvaadRow } from "@/lib/anuvaad/box-table-pdf";

const [inputs, output, title] = process.argv.slice(2);
const files = inputs.split(",").map((f) => JSON.parse(readFileSync(f, "utf8")) as { vishay: string; rows: Array<BoxAnuvaadRow | null> });
// parts made with --part k/n, given in k order: row i of part k was the box's chosen row k + n·i
const n = files.length;
const all: Array<BoxAnuvaadRow | null> = [];
files.forEach((f, k) => f.rows.forEach((r, i) => (all[k + n * i] = r)));
const rows = all.filter((r): r is BoxAnuvaadRow => !!r);
buildBoxAnuvaadPdf({ title: title || files[0].vishay || "ગુજરાતી અનુવાદ", rows }).then((pdf) => {
  writeFileSync(output, pdf);
  console.error(`wrote ${output}: ${rows.length} rows (${all.length - rows.length} missing)`);
});
