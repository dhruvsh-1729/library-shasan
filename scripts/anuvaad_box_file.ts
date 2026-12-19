// One box file → its anuvaad PDF, the way /anuvaad (box files, "both") makes
// it, without the browser: the box pages the chosen rows stand on first, then
// for each row the library book's Gujarati (our own part bold + underlined),
// a horizontal rule, and the new anuvaad of the box text under it.
//
//   npx tsx --env-file=.env scripts/anuvaad_box_file.ts <box.pdf> <out.pdf> [--vt स्व.]
//
// --vt keeps only rows of that V.T (Maharaj Saheb, 4 Dec 2026: "स्वरूप से ही
// काम करना है, वहाँ स्व. लिखा होगा").

import { readFileSync, writeFileSync } from "node:fs";
import { PDFDocument } from "pdf-lib";
import { boxFromTextLayer } from "@/lib/anuvaad/box-text-layer";
import { parseBoxPages } from "@/lib/anuvaad/box";
import { locatePassage } from "@/lib/anuvaad/locate";
import { bookMarkup, choosePlace } from "@/lib/anuvaad/book-place";
import { translatePassage } from "@/lib/anuvaad/translate";
import { buildAnuvaadPdf, type AnuvaadPdfSection } from "@/lib/anuvaad/pdf";
import { parseAnuvaad } from "@/lib/anuvaad/markup";

const [input, output, ...rest] = process.argv.slice(2);
const vtAt = rest.indexOf("--vt");
const vt = vtAt >= 0 ? rest[vtAt + 1] : "";
// --vishay 10.13.8: only the rows under that vishay band (19 Dec 2026: "10.13.8 ka hi anuvaad chahiye")
const vishayAt = rest.indexOf("--vishay");
const onlyVishay = vishayAt >= 0 ? rest[vishayAt + 1] : "";
// --part k/n: only every n-th chosen row from the k-th (0-based), to run a long box in several processes
const partAt = rest.indexOf("--part");
const [partK, partN] = partAt >= 0 ? rest[partAt + 1].split("/").map(Number) : [0, 1];
const PARALLEL = Number(process.env.ANUVAAD_PARALLEL) || 3;

const lettersOf = (t: string) => t.replace(/[^ऀ-ॿ]/g, "");
const withoutHeads = (m = "") => m.split("\n").filter((l) => !/^#\s+/.test(l) && !/^\**\s*વિષય\s*\**\s*[:：]/.test(l)).join("\n");

async function retry<T>(job: () => Promise<T>, tries = 3): Promise<T> {
  for (let i = 0; ; i += 1) {
    try {
      return await job();
    } catch (error) {
      if (i + 1 >= tries) throw error;
      await new Promise((r) => setTimeout(r, 6000 * (i + 1)));
    }
  }
}

async function main() {
  const bytes = new Uint8Array(readFileSync(input));
  const box = await boxFromTextLayer(bytes);
  if (!box) throw new Error("no box text layer");
  const parsed = parseBoxPages(box.pages.map((markdown, i) => ({ page: i + 1, markdown })));
  const all = parsed.rows.map((r) => ({ ...r, vishay: r.vishay || parsed.vishay }));
  const rows = all.filter((r) => r.shastraPath.trim() && (!vt || r.vt.trim() === vt) && (!onlyVishay || (r.vishay ?? "").startsWith(`${onlyVishay} `))).filter((_, i) => i % partN === partK);
  console.error(`${input}: ${all.length} rows, ${rows.length} chosen${vt ? ` (V.T ${vt})` : ""}`);

  const sections: Array<AnuvaadPdfSection | null> = rows.map(() => null);
  // every row's pieces, so the PDF can be laid out again (box table) without new calls
  const saved: unknown[] = rows.map(() => null);
  const saveRows = () => writeFileSync(`${output}.rows.json`, JSON.stringify({ input, vishay: parsed.vishay, rows: saved }, null, 1));
  const report: string[] = [];
  const queue = rows.map((r, i) => i);
  await Promise.all(
    Array.from({ length: PARALLEL }, async () => {
      for (let i = queue.shift(); i !== undefined; i = queue.shift()) {
        const row = rows[i];
        // a one-line passage is looked up through the longer passage that holds it
        const own = lettersOf(row.shastraPath);
        const holder = own.length >= 15 && own.length < 120 ? all.find((r) => r.shastraPath !== row.shastraPath && r.shastraPath.length > row.shastraPath.length && lettersOf(r.shastraPath).includes(own)) : undefined;
        const by = holder ? { passage: holder.shastraPath, granth: holder.granth } : { passage: row.shastraPath, granth: row.granth };
        let place = null;
        let book = null;
        if ((by.passage.match(/[ऀ-ॿ]/g)?.length ?? 0) >= 20) {
          const places = await retry(() => locatePassage(by.passage, 3, by.granth)).catch(() => []);
          if (places.length) {
            let found = choosePlace(places, row);
            if (!found.book && holder) found = choosePlace(places, { granth: by.granth, shastraPath: by.passage });
            ({ place, book } = found);
          }
        }
        const ai = await retry(() => translatePassage({ vishay: row.vishay ?? "", granth: row.granth, passage: row.shastraPath })).catch((e) => {
          console.error(`Sr ${row.sr}: new anuvaad failed: ${e instanceof Error ? e.message : e}`);
          return null;
        });
        const aiMarkup = ai ? `(નવો અનુવાદ${row.granth ? `: ${row.granth}` : ""})\n${ai.markup}` : "";
        const caption = row.sr ? `Sr. ${row.sr}` : "";
        saved[i] = {
          sr: row.sr, vt: row.vt, granth: row.granth, shastraPath: row.shastraPath, vishay: row.vishay, pubRem: row.pubRem, inRem: row.inRem,
          place: place ? { granthName: place.granthName, bookNumber: place.bookNumber ?? "", page: place.page, printedPage: place.printedPage, pages: place.pages.map((p) => ({ page: p.page, printedPage: p.printedPage })) } : null,
          bookPages: book?.pages ?? null,
          bookMarkup: place && book ? withoutHeads(bookMarkup(place, book)) : "",
          aiMarkup: aiMarkup ? withoutHeads(aiMarkup) : "",
        };
        saveRows();
        if (place && book) {
          sections[i] = { caption, blocks: parseAnuvaad(withoutHeads(bookMarkup(place, book))), ...(aiMarkup ? { aside: parseAnuvaad(withoutHeads(aiMarkup)) } : {}) };
        } else if (aiMarkup) {
          // no book Gujarati: the new anuvaad is all of our text, so it is underlined throughout
          const blocks = parseAnuvaad(withoutHeads(aiMarkup)).map((b, k) => (k > 0 && b.kind === "para" ? { kind: "main" as const, text: b.text } : b));
          sections[i] = { caption, blocks };
        } else {
          sections[i] = { caption, blocks: parseAnuvaad(`(અનુવાદ થઈ શક્યો નથી)\n| ${row.shastraPath.replace(/\s+/g, " ")}`) };
        }
        report.push(`Sr ${row.sr}\t${row.vishay}\t${place && book ? `book: ${place.granthName} p.${place.printedPage ?? place.page}` : "no book"}\t${ai ? "new ok" : "NEW FAILED"}`);
        console.error(`  Sr ${row.sr} done (${place && book ? "book+new" : "new only"})`);
      }
    })
  );

  const anuvaad = await buildAnuvaadPdf(sections.filter((s): s is AnuvaadPdfSection => !!s && s.blocks.length > 0), { ofTotal: true, continuous: true });
  const out = await PDFDocument.create();
  out.setTitle("ગુજરાતી અનુવાદ");
  const src = await PDFDocument.load(bytes, { ignoreEncryption: true });
  const wanted = new Set(rows.flatMap((r) => r.pages));
  const indices = src.getPageIndices().filter((i) => wanted.has(i + 1));
  for (const p of await out.copyPages(src, indices)) out.addPage(p);
  const tr = await PDFDocument.load(anuvaad);
  for (const p of await out.copyPages(tr, tr.getPageIndices())) out.addPage(p);
  writeFileSync(output, await out.save());
  writeFileSync(`${output}.report.tsv`, report.sort((a, b) => parseInt(a.slice(3)) - parseInt(b.slice(3))).join("\n") + "\n");
  console.error(`wrote ${output}: ${indices.length} box pages + ${tr.getPageCount()} anuvaad pages`);
}

main().catch((e) => {
  console.error(e);
  process.exit(1);
});
