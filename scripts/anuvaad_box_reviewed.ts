// A box file's anuvaad again, from what scripts/anuvaad_box_file.ts saved
// (<out.pdf>.rows.json) and a by-eye review of each row's library Gujarati
// (verdict JSON: keep paragraphs from..to cut at start_text / end_text, or
// drop). Only the reviewed library text is printed, all of it underlined, with
// the printed page it stands on; a dropped row gets the new anuvaad alone.
// Maharaj Saheb, 19 Dec 2026: the library anuvaad first, a horizontal line,
// the new anuvaad under it, across the full page (lib/anuvaad/pdf).
//
//   npx tsx --env-file=.env scripts/anuvaad_box_reviewed.ts <out.pdf> <final.pdf> <verdict.json>[,<verdict.json>…]
//
// The box pages are the first pages of <out.pdf> (as many as its log said).

import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { PDFDocument } from "pdf-lib";
import { getTursoClient } from "@/lib/turso";
import { buildAnuvaadPdf, type AnuvaadPdfSection } from "@/lib/anuvaad/pdf";
import { parseAnuvaad } from "@/lib/anuvaad/markup";
import { gujaratiNumber } from "@/lib/anuvaad/pages";

type Saved = {
  sr: string;
  granth: string;
  shastraPath: string;
  place: { granthName: string; bookNumber: string; pages: Array<{ page: number; printedPage: string | null }> } | null;
  bookPages: number[] | null;
  bookMarkup: string;
  aiMarkup: string;
};
type Verdict = { key: number; verdict: "keep" | "drop"; from?: number; to?: number; start_text?: string; end_text?: string; new_ok?: boolean; new_fixed?: string; remove?: string[]; skip?: number[]; note?: string };

const [made, output, verdictFiles, boxPagesArg] = process.argv.slice(2);
const squash = (t: string) => t.replace(/\s+/g, " ").trim();

/**
 * The new anuvaad without what is not Gujarati anuvaad: lines that only quote
 * the Sanskrit/Prakrit again, and Devanagari labels ("**टीका:**") left by the
 * model. The first line ("(નવો અનુવાદ: …)") stays.
 */
function cleanNew(markup: string) {
  const [head, ...rest] = markup.split("\n");
  const kept = rest
    .map((l) => l.replace(/\*\*\s*[ऀ-ॿ]+\s*[:：]\s*\*\*\s*-?\s*/g, ""))
    .filter((l) => {
      const dev = l.match(/[ऀ-ॿ]/g)?.length ?? 0;
      const gu = l.match(/[઀-૿]/g)?.length ?? 0;
      return gu > 0 && dev < gu * 1.2;
    })
    .filter((l) => l.replace(/^[-*>\s]+/, "").trim());
  return [head, ...kept].join("\n");
}

/** `text` from the first place `start` is found (spaces loose); the whole text when it is not. */
function cutFrom(text: string, start = "") {
  const s = squash(start);
  if (!s) return text;
  const at = text.indexOf(s);
  if (at >= 0) return text.slice(at);
  const head = s.split(" ").slice(0, 3).join(" ");
  const at2 = head ? text.indexOf(head) : -1;
  return at2 >= 0 ? text.slice(at2) : text;
}
function cutTo(text: string, end = "") {
  const s = squash(end);
  if (!s) return text;
  const at = text.lastIndexOf(s);
  if (at >= 0) return text.slice(0, at + s.length);
  const tail = s.split(" ").slice(-3).join(" ");
  const at2 = tail ? text.lastIndexOf(tail) : -1;
  return at2 >= 0 ? text.slice(0, at2 + tail.length) : text;
}

async function pageOf(pages: number[], snippet: string, last: boolean) {
  const words = squash(snippet).split(" ").filter((w) => w.length > 1);
  const probe = last ? words.slice(-2).join(" ") : words.slice(0, 2).join(" ");
  if (!probe || !pages.length) return null;
  const client = getTursoClient();
  const res = await client.execute({
    sql: `SELECT page_number FROM ocr_pages WHERE page_number IN (${pages.map(() => "?").join(",")}) AND replace(replace(content, char(10), ' '), '  ', ' ') LIKE ? ORDER BY page_number`,
    args: [...pages, `%${probe}%`],
  });
  const found = [...new Set(res.rows.map((r) => Number(r.page_number)))];
  if (!found.length) return null;
  return last ? found[found.length - 1] : found[0];
}

async function main() {
  const saved = JSON.parse(readFileSync(`${made}.rows.json`, "utf8")) as { rows: Array<Saved | null> };
  // the new anuvaad made again with the stronger model (scripts/anuvaad_new_again.ts), where there is one
  const again: Record<string, string> = existsSync(`${made}.new.json`) ? JSON.parse(readFileSync(`${made}.new.json`, "utf8")) : {};
  const verdicts = new Map<number, Verdict>();
  for (const f of verdictFiles.split(",").filter(Boolean)) for (const v of JSON.parse(readFileSync(f, "utf8")) as Verdict[]) verdicts.set(v.key, v);

  const sections: AnuvaadPdfSection[] = [];
  const report: string[] = [];
  for (const [key, row] of saved.rows.entries()) {
    if (!row) continue;
    const caption = row.sr ? `Sr. ${row.sr}` : "";
    const v = verdicts.get(key);
    // the reviewer's corrected new anuvaad, where the first one was wrong
    const newMarkup = again[key] ?? (v?.new_ok === false && v.new_fixed?.trim() ? v.new_fixed : row.aiMarkup);
    if (!again[key]) report.push(`  Sr ${row.sr}\tnew anuvaad NOT redone`);
    const ai = newMarkup ? parseAnuvaad(cleanNew(newMarkup)) : [];
    let library: string | null = null;
    if (row.bookMarkup && row.place && v?.verdict === "keep" && v.from !== undefined && v.to !== undefined) {
      const paras = row.bookMarkup.split("\n").slice(1).filter((l) => l.trim()).map((l) => l.replace(/^>\s?/, ""));
      const skip = new Set(v.skip ?? []);
      const kept: string[] = [];
      for (let i = v.from; i <= v.to; i += 1) {
        let p = paras[i];
        if (p === undefined) continue;
        if (i === v.from) p = cutFrom(p, v.start_text);
        if (i === v.to) p = cutTo(p, v.end_text);
        if (!skip.has(i)) kept.push(p);
      }
      // stray page heads and footnotes inside the text: "exact" or "start … end" (a run from start to end)
      for (const r of v.remove ?? []) {
        for (let i = 0; i < kept.length; i += 1) {
          const [a, b] = r.split(" … ");
          if (b !== undefined) {
            const x = kept[i].indexOf(a);
            const y = x >= 0 ? kept[i].indexOf(b, x) : -1;
            if (y >= 0) kept[i] = kept[i].slice(0, x) + kept[i].slice(y + b.length);
          } else kept[i] = kept[i].split(r).join("");
          kept[i] = kept[i].replace(/\s{2,}/g, " ").trim();
        }
      }
      if (kept.length) {
        const pdfPages = row.bookPages ?? row.place.pages.map((p) => p.page);
        const a = (await pageOf(pdfPages, kept[0], false)) ?? pdfPages[0];
        const b = (await pageOf(pdfPages, kept[kept.length - 1], true)) ?? a;
        const printed = (n: number) => Number(row.place!.pages.find((p) => p.page === n)?.printedPage?.split("-")[0]) || n;
        const [pa, pb] = [printed(a), printed(Math.max(a, b))];
        const where = pa === pb ? `પાનું ${gujaratiNumber(pa)}` : `પાનાં ${gujaratiNumber(pa)}–${gujaratiNumber(pb)}`;
        const book = `${row.place.granthName}${row.place.bookNumber ? ` (ગ્રંથ નં. ${row.place.bookNumber})` : ""}`;
        library = [`(લાઇબ્રેરી: ${book}, ${where})`, ...kept.map((p) => `> ${p}`)].join("\n");
        report.push(`Sr ${row.sr}\tlibrary: ${book}, p. ${pa}${pb !== pa ? `-${pb}` : ""}\t${v.note ?? ""}`);
      }
    }
    if (library) {
      sections.push({ caption, blocks: parseAnuvaad(library), ...(ai.length ? { aside: ai } : {}) });
    } else if (ai.length) {
      // no library text: the new anuvaad is all of our text, so it is underlined throughout
      sections.push({ caption, blocks: ai.map((b, k) => (k > 0 && b.kind === "para" ? { kind: "main" as const, text: b.text } : b)) });
      report.push(`Sr ${row.sr}\tnew only${row.bookMarkup ? ` (library dropped: ${v?.note ?? "not reviewed"})` : ""}`);
    } else {
      sections.push({ caption, blocks: parseAnuvaad(`(અનુવાદ થઈ શક્યો નથી)\n| ${squash(row.shastraPath)}`) });
      report.push(`Sr ${row.sr}\tNOTHING`);
    }
    if (v && v.new_ok === false && !again[key]) report.push(`  Sr ${row.sr}\tnew anuvaad ${v.new_fixed?.trim() ? "corrected" : "FLAGGED, not corrected"}: ${v.note ?? ""}`);
  }

  const anuvaad = await PDFDocument.load(await buildAnuvaadPdf(sections, { ofTotal: true, continuous: true }));
  const out = await PDFDocument.create();
  out.setTitle("ગુજરાતી અનુવાદ");
  const src = await PDFDocument.load(readFileSync(made), { ignoreEncryption: true });
  const boxPages = Number(boxPagesArg);
  for (const p of await out.copyPages(src, Array.from({ length: boxPages }, (_, i) => i))) out.addPage(p);
  for (const p of await out.copyPages(anuvaad, anuvaad.getPageIndices())) out.addPage(p);
  writeFileSync(output, await out.save());
  writeFileSync(`${output}.report.tsv`, report.join("\n") + "\n");
  console.error(`wrote ${output}: ${boxPages} box pages + ${anuvaad.getPageCount()} anuvaad pages`);
}

main().catch((e) => {
  console.error(e);
  process.exit(1);
});
