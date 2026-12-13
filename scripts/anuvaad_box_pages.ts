// One box file → the library book's own pages for each row's ShastraPath
// (Maharaj Saheb, 9 Dec 2026, on 11.16.1: "yein sp ka mujhe book ki pdf ka sp
// chahiye +3 -3 pages"), the way the APC file is made: a report page first,
// then for each Sr. the book's PDF pages, three before and three after the
// passage's page, its text underlined in red.
//
// Every page carries "Sr. N" at its top and "n / total" at its foot (same day:
// "हर एक पेज पे कौन सा सीरियल नंबर ... स्टार्टिंग में", "पेज नंबर के बाजू में
// स्लैश करके आउट ऑफ कितने पेज").
//
//   npx tsx --env-file=.env scripts/anuvaad_box_pages.ts <box.pdf> <out.pdf> [--vt स्व.] [--around 3]

import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { PDFDocument, StandardFonts, rgb } from "pdf-lib";
import { boxFromTextLayer } from "@/lib/anuvaad/box-text-layer";
import { parseBoxPages, type BoxRow } from "@/lib/anuvaad/box";
import { locatePassage, skeleton } from "@/lib/anuvaad/locate";
import { choosePlace } from "@/lib/anuvaad/book-place";
import { buildAnuvaadPdf } from "@/lib/anuvaad/pdf";
import { parseAnuvaad } from "@/lib/anuvaad/markup";
import { appendApcEntryPages } from "@/lib/anuvaad/apc-pages";
import { bookMainText } from "@/lib/anuvaad/apc-report";
import { describeGranth, getGranthCatalog } from "@/lib/granth-catalog";

const [input, output, ...rest] = process.argv.slice(2);
const flag = (name: string) => {
  const at = rest.indexOf(name);
  return at >= 0 ? rest[at + 1] : "";
};
const vt = flag("--vt");
const around = Number(flag("--around") || 3);
const PARALLEL = 3;

const lettersOf = (t: string) => t.replace(/[^ऀ-ॿ]/g, "");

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

type Found = {
  sr: string;
  granth: string;
  shastraPath: string;
  place: { granthKey: string; granthName: string; bookNumber: string; page: number } | null;
  bookPages: number[] | null;
  gujarati: string;
  /** Found only in a book other than the one the box names: its name (no pages are cut from it). */
  otherBook?: string;
};

// The box's Granth column ends at the first Gujarati: a note printed under the
// table's last row is read into that row ("सूत्रकृतांगसूत्र ... सूत्र 10 (41) દૃષ્ટ એટલે ...").
const granthOf = (row: BoxRow) => row.granth.replace(/\s*[\u0A80-\u0AFF][\s\S]*$/, "").trim();

// Words of our book names that are not the name ("Sutra", "Part", "Shabdasha Vivechan"…)
const GENERIC = /^(?:sutra|sutram|prakaran|part|shabdasha|vivechan|gujarati|anuvad|anuwad|agam|satik|granth|tika|bhag|mool|mul|katha|shrutskandh|\d+)$/i;

/**
 * Is the book found the one the Granth column names? A word of its name
 * (consonants only, or the first six of them for a long Sanskrit compound)
 * is in the column. The search's own "named" misses books named by chapter
 * ("देशना बत्रीसी" for Deshna Dwatrinshika) or with a short name (अष्टक).
 */
export function sameBook(granthName: string, granth: string) {
  const box = skeleton(granth.replace(/\s+/g, ""));
  return granthName
    .split(/[\s·–()-]+/)
    .filter((w) => w && !GENERIC.test(w))
    .some((w) => {
      const s = skeleton(w);
      return (s.length >= 3 && box.includes(s)) || (s.length >= 7 && box.includes(s.slice(0, 6)));
    });
}

async function findRow(boxRow: BoxRow, all: BoxRow[]): Promise<Found> {
  const row = { ...boxRow, granth: granthOf(boxRow) };
  // a one-line passage is looked up through the longer passage that holds it
  const own = lettersOf(row.shastraPath);
  const holder = own.length >= 15 && own.length < 120 ? all.find((r) => r.shastraPath !== row.shastraPath && r.shastraPath.length > row.shastraPath.length && lettersOf(r.shastraPath).includes(own)) : undefined;
  const by = holder ? { passage: holder.shastraPath, granth: granthOf(holder) } : { passage: row.shastraPath, granth: row.granth };
  const base = { sr: row.sr, granth: row.granth, shastraPath: row.shastraPath };
  if ((by.passage.match(/[ऀ-ॿ]/g)?.length ?? 0) < 20) return { ...base, place: null, bookPages: null, gujarati: "" };
  const places = await retry(() => locatePassage(by.passage, 3, by.granth)).catch(() => []);
  if (!places.length) return { ...base, place: null, bookPages: null, gujarati: "" };
  let found = choosePlace(places, row);
  if (!found.book && holder) found = choosePlace(places, { granth: by.granth, shastraPath: by.passage });
  const p = found.place!;
  return {
    ...base,
    place: { granthKey: p.granthKey, granthName: p.granthName, bookNumber: p.bookNumber ?? "", page: p.page },
    bookPages: found.book?.pages ?? null,
    gujarati: found.book ? bookMainText(found.book.markup) : "",
  };
}

async function main() {
  const bytes = new Uint8Array(readFileSync(input));
  const box = await boxFromTextLayer(bytes);
  if (!box) throw new Error("no box text layer");
  const parsed = parseBoxPages(box.pages.map((markdown, i) => ({ page: i + 1, markdown })));
  const all = parsed.rows;
  const rows = all.filter((r) => r.shastraPath.trim() && (!vt || r.vt.trim() === vt));
  console.error(`${input}: ${all.length} rows, ${rows.length} chosen${vt ? ` (V.T ${vt})` : ""}, ±${around} pages`);
  if (process.env.PARSE_ONLY) {
    for (const r of rows) console.log(`${r.sr}\t${r.vt}\t${r.granth}\t${r.shastraPath.slice(0, 70)}`);
    return;
  }

  // places found are kept, so the PDF can be laid out again without searching
  const cache = `${output}.found.json`;
  const found: Array<Found | null> = existsSync(cache) ? JSON.parse(readFileSync(cache, "utf8")) : rows.map(() => null);
  const queue = rows.map((_, i) => i).filter((i) => !found[i]);
  await Promise.all(
    Array.from({ length: PARALLEL }, async () => {
      for (let i = queue.shift(); i !== undefined; i = queue.shift()) {
        found[i] = await findRow(rows[i], all);
        writeFileSync(cache, JSON.stringify(found, null, 1));
        const f = found[i]!;
        console.error(`  Sr ${f.sr}: ${f.place ? `${f.place.granthName} PDF ${f.place.page}${f.bookPages ? " +Gujarati" : ""}` : "not found"}`);
      }
    })
  );

  const body = await PDFDocument.create();
  const unmarked = new Set<string>();
  const catalog = await getGranthCatalog();
  const hasPdf = async (key: string) => !!describeGranth(catalog, key)?.pdfUrl;
  const srOfPage: string[] = [];
  const outcomes: Array<{ sr: string; text: string }> = [];
  for (const f of found) {
    if (!f) continue;
    // Maharaj Saheb, 9 Dec 2026 (Sr 18 of 11.16.1): "पार्ट अलग है और ग्रंथ अलग है". Pages of a
    // book the box does not name are not given; the report says where the text is.
    if (f.place && !sameBook(f.place.granthName, f.granth)) {
      f.otherBook = `${f.place.granthName}${f.place.bookNumber ? ` (ग्रंथ नं. ${f.place.bookNumber})` : ""}`;
      f.place = null;
    }
    let pages: number[] = [];
    if (f.place) {
      pages = await retry(() =>
        appendApcEntryPages(body, {
          granthKey: f.place!.granthKey,
          page: f.place!.page,
          bookPages: f.bookPages ?? undefined,
          passage: f.shastraPath,
          gujarati: f.gujarati,
          label: `Sr. ${f.sr}`,
          around,
          onlyIfMarked: true,
        })
      ).catch((e) => {
        console.error(`Sr ${f.sr}: pages failed: ${e instanceof Error ? e.message : e}`);
        return [];
      });
    }
    if (f.place && !pages.length && (await hasPdf(f.place.granthKey))) unmarked.add(f.sr);
    for (const _ of pages) srOfPage.push(f.sr);
    const book = f.place ? `${f.place.granthName}${f.place.bookNumber ? ` (ग्रंथ नं. ${f.place.bookNumber})` : ""}` : "";
    outcomes.push({
      sr: f.sr,
      text: f.place && pages.length
        ? `${book}, PDF ${pages[0]}–${pages[pages.length - 1]}${f.bookPages ? " · ગુજરાતી ભાષાંતર સાથે" : ""}`
        : f.place && unmarked.has(f.sr)
          ? `${book} में इसका मिलता-जुलता पाठ है, पर बॉक्स वाला पाठ उन पेजों पर नहीं मिला (भाग/स्थान अलग), इसलिए पेज नहीं दिए`
          : f.place
          ? `${book} में मिला, पर उसकी PDF लाइब्रेरी में नहीं है`
          : f.otherBook
            ? `बॉक्स का ग्रंथ (${f.granth}) लाइब्रेरी में नहीं मिला; यह पाठ ${f.otherBook} में है, इसलिए पेज नहीं दिए`
            : "लाइब्रेरी में नहीं मिला",
    });
  }

  const done = outcomes.filter((o) => o.text.includes("PDF ") && !o.text.includes("में नहीं"));
  const notDone = outcomes.filter((o) => !done.includes(o));
  const report = [
    `# ${parsed.vishay || "Box"} – ग्रंथ के पेज (${around} आगे, ${around} पीछे)`,
    `**कुल Sr.:** ${outcomes.length} · **ग्रंथ के पेज मिले:** ${done.length} · **नहीं मिले:** ${notDone.length}${notDone.length ? ` (Sr. ${notDone.map((o) => o.sr).join(", ")})` : ""}`,
    "## Sr. अनुसार",
    ...outcomes.map((o) => `- **Sr. ${o.sr}:** ${o.text}`),
    `हर Sr. के लिए ग्रंथ की PDF का पेज, ${around} पेज पहले और ${around} पेज बाद। हमारा पाठ लाल रेखा से अंडरलाइन है। हर पेज के ऊपर Sr. नंबर और नीचे पेज नंबर / कुल पेज लिखा है।`,
  ].join("\n");
  const reportPdf = await PDFDocument.load(await buildAnuvaadPdf([{ blocks: parseAnuvaad(report) }]));

  const out = await PDFDocument.create();
  out.setTitle(`${parsed.vishay || "Box"} - granth pages`);
  for (const p of await out.copyPages(reportPdf, reportPdf.getPageIndices())) out.addPage(p);
  const reportPages = out.getPageCount();
  for (const p of await out.copyPages(body, body.getPageIndices())) out.addPage(p);

  // "Sr. N" at the top of every book page, "n / total" at the foot of every page
  const font = await out.embedFont(StandardFonts.HelveticaBold);
  const plain = await out.embedFont(StandardFonts.Helvetica);
  const total = out.getPageCount();
  out.getPages().forEach((page, i) => {
    const box = page.getCropBox();
    const sr = i >= reportPages ? srOfPage[i - reportPages] : "";
    if (sr) {
      const text = `Sr. ${sr}`;
      const size = 13;
      const w = font.widthOfTextAtSize(text, size);
      const x = box.x + 14;
      const y = box.y + box.height - 20;
      page.drawRectangle({ x: x - 4, y: y - 4, width: w + 8, height: size + 6, color: rgb(1, 1, 1), opacity: 0.9 });
      page.drawText(text, { x, y, size, font, color: rgb(0.75, 0.05, 0.05) });
    }
    const n = `${i + 1} / ${total}`;
    const size = 10;
    const w = plain.widthOfTextAtSize(n, size);
    page.drawText(n, { x: box.x + box.width - w - 14, y: box.y + 6, size, font: plain, color: rgb(0.2, 0.2, 0.2) });
  });

  writeFileSync(output, await out.save());
  console.error(`wrote ${output}: ${total} pages (${reportPages} report)`);
  console.error(report);
}

main().catch((e) => {
  console.error(e);
  process.exit(1);
});
