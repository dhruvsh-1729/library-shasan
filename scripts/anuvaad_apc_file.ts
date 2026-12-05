// One APC file → its granth-pages PDF the way Maharaj Saheb asked on 5 Dec
// 2026 (see lib/anuvaad/apc-pages): a report page first (which kram have the
// book's Gujarati, which got a new anuvaad, which were not found), then for
// each kram only the library pages (±2, its text underlined) and, where the
// book has no Gujarati of it, the new anuvaad below them.
//
//   npx tsx --env-file=.env scripts/anuvaad_apc_file.ts <apc.pdf> <out.pdf>

import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { PDFDocument } from "pdf-lib";
import { type ApcEntry, parseApcPages } from "@/lib/anuvaad/apc";
import { locatePassage, type LocatedPassage } from "@/lib/anuvaad/locate";
import { choosePlace } from "@/lib/anuvaad/book-place";
import type { BookText } from "@/lib/anuvaad/book-text";
import { translatePassage } from "@/lib/anuvaad/translate";
import { ocrPdf } from "@/lib/anuvaad/ocr";
import { buildAnuvaadPdf } from "@/lib/anuvaad/pdf";
import { parseAnuvaad } from "@/lib/anuvaad/markup";
import { appendApcEntryPages } from "@/lib/anuvaad/apc-pages";
import { fillMissingNumbers, apcReportMarkup, apcNewAnuvaadMarkup, bookMainText, type ApcOutcome } from "@/lib/anuvaad/apc-report";

const [input, output] = process.argv.slice(2);
const PARALLEL = 3;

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

async function textLayer(bytes: Uint8Array) {
  const pdfjs = await import("pdfjs-dist/legacy/build/pdf.mjs");
  const doc = await pdfjs.getDocument({ data: bytes.slice(0) }).promise;
  const pages: Array<{ page: number; text: string }> = [];
  for (let n = 1; n <= doc.numPages; n += 1) {
    const content = await (await doc.getPage(n)).getTextContent();
    const rows = new Map<number, Array<{ x: number; s: string }>>();
    for (const item of content.items) {
      if (!("str" in item) || !item.str) continue;
      const y = Math.round(item.transform[5] / 3) * 3;
      const row = rows.get(y) ?? [];
      row.push({ x: item.transform[4], s: item.str });
      rows.set(y, row);
    }
    const lines = [...rows.entries()].sort((a, b) => b[0] - a[0]).map(([, row]) => row.sort((a, b) => a.x - b.x).map((r) => r.s).join(" ").replace(/\s+/g, " ").trim());
    pages.push({ page: n, text: lines.join("\n") });
  }
  // a text layer whose vowel signs come before their letters ("ि क") is not Unicode as printed: read the pages instead
  const all = pages.map((p) => p.text).join("\n");
  const devanagari = all.match(/[ऀ-ॿ]/g)?.length ?? 0;
  const broken = (all.match(/(?:^|\s)[ा-ौ]/gm)?.length ?? 0) > devanagari * 0.01;
  if (devanagari >= 10 * doc.numPages && !broken) return pages;
  console.error("text layer unusable: reading the pages");
  const cache = `${output}.pages.json`;
  if (existsSync(cache)) return JSON.parse(readFileSync(cache, "utf8")) as typeof pages;
  const read = await ocrPdf(bytes, "hi-IN", (d, t) => console.error(`  read ${d}/${t}`));
  const got = read.map((text, i) => ({ page: i + 1, text }));
  writeFileSync(cache, JSON.stringify(got));
  return got;
}

type Done = { entry: ApcEntry; place: LocatedPassage | null; book: BookText | null; anuvaad: string | null };

async function main() {
  const bytes = new Uint8Array(readFileSync(input));
  const entries = fillMissingNumbers(parseApcPages(await textLayer(bytes)));
  if (process.env.PARSE_ONLY) {
    for (const e of entries) console.log(`${e.no}\t${e.pages.join(",")}\t${e.granth}\t${e.text.slice(0, 60)}`);
    return;
  }
  console.error(`${input}: ${entries.length} entries`);
  const done: Array<Done | null> = entries.map(() => null);
  const queue = entries.map((_, i) => i);
  await Promise.all(
    Array.from({ length: PARALLEL }, async () => {
      for (let i = queue.shift(); i !== undefined; i = queue.shift()) {
        const entry = entries[i];
        const places = await retry(() => locatePassage(entry.text, 3, entry.granth)).catch(() => []);
        const found = places.length ? choosePlace(places, { granth: [entry.granth, entry.adhyay].filter(Boolean).join(", "), shastraPath: entry.text }) : { place: null, book: null };
        let anuvaad: string | null = null;
        if (!found.book) {
          const ai = await retry(() => translatePassage({ vishay: "", granth: entry.granth, passage: entry.text })).catch((e) => {
            console.error(`kr ${entry.no}: new anuvaad failed: ${e instanceof Error ? e.message : e}`);
            return null;
          });
          anuvaad = ai?.markup ?? null;
        }
        done[i] = { entry, place: found.place, book: found.book, anuvaad };
        console.error(`  kr ${entry.no}: ${found.place ? `${found.place.granthName} p${found.place.page}` : "not found"}${found.book ? " +book" : anuvaad ? " +new" : ""}`);
      }
    })
  );

  const out = await PDFDocument.create();
  out.setTitle(process.argv[4] || output.replace(/^.*\//, "").replace(/ - granth pages\.pdf$/i, "").replace(/\.pdf$/i, ""));
  const outcomes: ApcOutcome[] = [];
  const body = await PDFDocument.create();
  for (const d of done) {
    if (!d) continue;
    const { entry, place, book, anuvaad } = d;
    let pages: number[] = [];
    if (place) {
      pages = await retry(() =>
        appendApcEntryPages(body, {
          granthKey: place.granthKey,
          page: place.page,
          bookPages: book?.pages,
          passage: entry.text,
          gujarati: book ? bookMainText(book.markup) : "",
          label: `APC Kr. ${entry.no}`,
        })
      ).catch((e) => {
        console.error(`kr ${entry.no}: pages failed: ${e instanceof Error ? e.message : e}`);
        return [];
      });
    }
    if (!book && anuvaad) {
      const pdf = await PDFDocument.load(await buildAnuvaadPdf([{ caption: `(क्र.-${entry.no})`, blocks: parseAnuvaad(apcNewAnuvaadMarkup(entry, anuvaad)) }]));
      for (const p of await body.copyPages(pdf, pdf.getPageIndices())) body.addPage(p);
    }
    outcomes.push({ no: entry.no, granth: entry.granth, foundIn: place && pages.length ? `${place.granthName}${place.bookNumber ? ` (${place.bookNumber})` : ""}, PDF ${pages[0]}-${pages[pages.length - 1]}` : "", book: !!book, anuvaad: !!anuvaad, ...(place && !pages.length ? { noPdf: place.granthName } : {}) });
  }
  const report = await PDFDocument.load(await buildAnuvaadPdf([{ blocks: parseAnuvaad(apcReportMarkup(out.getTitle() ?? "APC", outcomes)) }]));
  for (const p of await out.copyPages(report, report.getPageIndices())) out.addPage(p);
  for (const p of await out.copyPages(body, body.getPageIndices())) out.addPage(p);
  writeFileSync(output, await out.save());
  console.error(`wrote ${output}: ${out.getPageCount()} pages`);
  console.error(apcReportMarkup("", outcomes));
}

main().catch((e) => {
  console.error(e);
  process.exit(1);
});
