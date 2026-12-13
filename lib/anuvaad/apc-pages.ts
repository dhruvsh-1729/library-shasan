// The library pages an APC entry is printed on, cut from our book, with the
// entry's own text underlined on them (Maharaj Saheb and Pooja ben, 5 Dec 2026,
// on the 17.2B कथा-अकथा file):
//
//   "हमको खाली पीडीएफ के पेज ही चाहिए, वह कट किया हुआ डेटा नहीं चाहिए"
//   "pdf k +2 -2 aise total 5 pg chahiye"
//   "जो भी हमारा पार्ट है वह पीडीएफ में कुछ हाईलाइट होना चाहिए, अंडरलाइन चलेगी"
//
// So: the page the text is on, two before and two after (and the book's
// Gujarati pages when they fall further on), each printed line of the entry's
// text underlined in red from our OCR's line boxes (Turso ocr_line_boxes), and
// the lines of the book's Gujarati of it too. Server only.

import { type PDFDocument, rgb } from "pdf-lib";
import { describeGranth, getGranthCatalog } from "@/lib/granth-catalog";
import { appendRemotePages } from "@/lib/pdf-remote-pages";
import { stampLabels, stampPages } from "@/lib/pdf-stamp";
import { getTursoClient } from "@/lib/turso";
import { foldSanskrit, WORD_TOKEN_PATTERN } from "@/lib/sanskrit-fold.mjs";
import type { LineBox } from "@/lib/line-box-rings";

/** Pages before and after the entry's page. */
export const APC_AROUND = 2;
/** At most this many pages for one entry. */
export const APC_MAX_PAGES = 12;

export type ApcPagesInput = {
  granthKey: string;
  /** The PDF page the entry's text is on. */
  page: number;
  /** PDF pages of the book's own Gujarati of it, if any. */
  bookPages?: number[];
  /** The entry's śāstra text. */
  passage: string;
  /** The book's Gujarati of it (its main part), to underline as well. */
  gujarati?: string;
  /** "Kr. 5": put in the stamp at each page's foot. */
  label?: string;
  /** Pages before and after (APC: 2; box files, 9 Dec 2026: "+3 -3 pages"). */
  around?: number;
  /**
   * Give the pages only when the text is found on them to underline (box
   * files: a one-line passage can match a quotation of it in another part of
   * the book, 11.16.1 Sr 38, stabak 1 for stabak 10).
   */
  onlyIfMarked?: boolean;
};

/** The pages to print for an entry: ±2 round its page, stretched to the book's Gujarati pages. */
export function apcPageRange(page: number, bookPages: number[] = [], total = 0, around = APC_AROUND) {
  let from = Math.max(1, page - around);
  let to = page + around;
  for (const p of bookPages) {
    from = Math.min(from, Math.max(1, p));
    to = Math.max(to, p);
  }
  if (total) to = Math.min(to, total);
  to = Math.min(to, from + APC_MAX_PAGES - 1);
  return Array.from({ length: Math.max(0, to - from + 1) }, (_, i) => from + i);
}

const toDevanagari = (text: string) => text.replace(/[઀-૿]/g, (ch) => String.fromCharCode(ch.charCodeAt(0) - 0x180));
/** A line's letters only: folded, Gujarati read as Devanagari, without nasal marks, nukta, dandas, digits or spaces. */
const letters = (text: string) =>
  (foldSanskrit(toDevanagari(text)).match(WORD_TOKEN_PATTERN) ?? [])
    .join("")
    .replace(/[^ऄ-ह़ा-्ॐ-ॣ]/g, "")
    .replace(/[ँंः़]/g, "");
/** Its three-letter pieces (old Gujarati-Hindi spells a word several ways; pieces survive that, whole words do not). */
const grams = (text: string) => {
  const l = [...letters(text)];
  const out = new Set<string>();
  for (let i = 0; i + 3 <= l.length; i += 1) out.add(l.slice(i, i + 3).join(""));
  return out;
};

/**
 * Which of a page's lines belong to the text: the runs of lines whose
 * three-letter pieces are mostly the text's. Each line scores its share of
 * pieces found in the text; the best-scoring runs of lines are the text (a
 * line that shares a few letters, between two that are the text, is kept
 * with them; a line of another passage that shares a word or two is not).
 */
export function linesOfText(lines: string[], text: Set<string>) {
  const value = lines.map((line) => {
    const g = grams(line);
    if (g.size < 4) return 0;
    let hit = 0;
    for (const x of g) if (text.has(x)) hit += 1;
    return ((hit / g.size - 0.4) * Math.min(g.size, 40)) / 10;
  });
  const on = lines.map(() => false);
  const segments: Array<{ from: number; to: number; sum: number }> = [];
  // every run whose sum stays positive, scored (Kadane, keeping each run)
  let from = 0;
  let sum = 0;
  for (let i = 0; i < value.length; i += 1) {
    if (sum <= 0) {
      from = i;
      sum = 0;
    }
    sum += value[i];
    const last = segments[segments.length - 1];
    if (sum > 0) {
      if (last && last.from === from) {
        if (sum > last.sum) Object.assign(last, { to: i, sum });
      } else segments.push({ from, to: i, sum });
    }
  }
  const best = Math.max(0, ...segments.map((g) => g.sum));
  for (const g of segments) {
    if (g.sum < Math.max(0.8, best * 0.3)) continue;
    // trim lines at either end that are not the text
    let a = g.from;
    let b = g.to;
    while (a < b && value[a] <= 0) a += 1;
    while (b > a && value[b] <= 0) b -= 1;
    for (let i = a; i <= b; i += 1) on[i] = true;
  }
  return on;
}

function textLines(content: string) {
  return content.split("\n").filter((l) => l.trim());
}

type PageMarks = Map<number, LineBox[]>;

/** Line boxes to underline on each page: the passage on its page (and the next, when it runs on), the Gujarati on the book's pages. */
async function marksFor(input: ApcPagesInput, pages: number[]): Promise<PageMarks> {
  const out: PageMarks = new Map();
  let rows;
  try {
    rows = (
      await getTursoClient().execute({
        sql: `SELECT b.page_number, b.boxes, p.content FROM ocr_line_boxes b
              JOIN ocr_pages p ON p.granth_key = b.granth_key AND p.page_number = b.page_number
              WHERE b.granth_key = ? AND b.page_number IN (${pages.map(() => "?").join(",")})`,
        args: [input.granthKey, ...pages],
      })
    ).rows;
  } catch {
    return out;
  }
  const byPage = new Map(rows.map((r) => [Number(r.page_number), r]));
  const passage = grams(input.passage);
  const gujarati = input.gujarati ? grams(input.gujarati) : new Set<string>();

  const mark = (page: number, words: Set<string>) => {
    const row = byPage.get(page);
    if (!row || !words.size) return [] as boolean[];
    let boxes: LineBox[];
    try {
      boxes = JSON.parse(String(row.boxes));
    } catch {
      return [];
    }
    const lines = textLines(String(row.content ?? ""));
    if (lines.length !== boxes.length) return [];
    const on = linesOfText(lines, words);
    const kept = out.get(page) ?? [];
    on.forEach((yes, i) => {
      const [l, t, r, b] = boxes[i];
      if (yes && r > l && b > t && b - t < 0.12) kept.push(boxes[i]);
    });
    out.set(page, kept);
    return on;
  };

  const on = mark(input.page, passage);
  // the text runs on to the next page when it reaches the foot of this one
  const last = on.lastIndexOf(true);
  if (last >= 0 && last >= on.length - 4 && pages.includes(input.page + 1)) mark(input.page + 1, passage);
  for (const p of new Set(input.bookPages ?? [])) if (pages.includes(p)) mark(p, gujarati);
  return out;
}

const RED = rgb(0.85, 0.05, 0.05);

/**
 * Appends the entry's library pages to `out`, underlined and stamped.
 * Returns the PDF pages added (none when the granth has no PDF).
 */
export async function appendApcEntryPages(out: PDFDocument, input: ApcPagesInput): Promise<number[]> {
  const catalog = await getGranthCatalog();
  const described = describeGranth(catalog, input.granthKey);
  if (!described?.pdfUrl) return [];
  const total = catalog.entries.find((e) => e.granth_key === input.granthKey)?.page_count ?? 0;
  const wanted = apcPageRange(input.page, input.bookPages, total, input.around);
  const before = out.getPageCount();
  const { pages: added } = await appendRemotePages(out, described.pdfUrl, wanted);
  const kept = wanted.filter((p) => p >= 1).slice(0, added);
  const marks = await marksFor(input, kept).catch(() => new Map() as PageMarks);
  if (input.onlyIfMarked && ![...marks.values()].some((boxes) => boxes.length)) {
    for (let i = out.getPageCount() - 1; i >= before; i -= 1) out.removePage(i);
    return [];
  }
  const labels = await stampLabels(input.granthKey, kept).catch(() => new Map<number, string>());
  const pages = out.getPages().slice(before);
  pages.forEach((page, i) => {
    const boxes = marks.get(kept[i]) ?? [];
    const { width, height } = page.getSize();
    for (const [l, , r, b] of boxes) {
      const y = (1 - b) * height - 1.2;
      page.drawLine({ start: { x: l * width, y }, end: { x: r * width, y }, thickness: 1.1, color: RED, opacity: 0.85 });
    }
  });
  await stampPages(
    out,
    pages.map((page, i) => ({ page, label: [input.label ?? "", labels.get(kept[i]) ?? ""].filter(Boolean).join(" · ") }))
  );
  return kept;
}
