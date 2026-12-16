// The library pages an APC entry is printed on, cut from our book, with the
// entry's own text underlined on them (Maharaj Saheb and Pooja ben, 5 Dec 2026,
// on the 17.2B कथा-अकथा file):
//
//   "हमको खाली पीडीएफ के पेज ही चाहिए, वह कट किया हुआ डेटा नहीं चाहिए"
//   "pdf k +2 -2 aise total 5 pg chahiye"
//   "जो भी हमारा पार्ट है वह पीडीएफ में कुछ हाईलाइट होना चाहिए, अंडरलाइन चलेगी"
//
// So: the page the text is on, two before and two after (and the book's
// Gujarati pages when they fall further on), the entry's own words underlined
// in red from our OCR's line boxes (Turso ocr_line_boxes): the Sanskrit only
// (lib/anuvaad/exact-marks). Server only.

import { type PDFDocument, rgb } from "pdf-lib";
import { describeGranth, getGranthCatalog } from "@/lib/granth-catalog";
import { appendRemotePages } from "@/lib/pdf-remote-pages";
import { stampLabels, stampPages } from "@/lib/pdf-stamp";
import { getTursoClient } from "@/lib/turso";
import { exactMarks, type PrintedPage } from "@/lib/anuvaad/exact-marks";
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

function textLines(content: string) {
  return content.split("\n").filter((l) => l.trim());
}

type PageMarks = Map<number, LineBox[]>;

/** The passage's words on these pages, and how much of the passage they are (0–1). */
export async function passageOnPages(granthKey: string, pages: number[], passage: string): Promise<{ marks: PageMarks; share: number }> {
  if (!pages.length) return { marks: new Map(), share: 0 };
  const { rows } = await getTursoClient().execute({
    sql: `SELECT b.page_number, b.boxes, p.content FROM ocr_line_boxes b
          JOIN ocr_pages p ON p.granth_key = b.granth_key AND p.page_number = b.page_number
          WHERE b.granth_key = ? AND b.page_number IN (${pages.map(() => "?").join(",")})
          ORDER BY b.page_number`,
    args: [granthKey, ...pages],
  });
  const printed: PrintedPage[] = [];
  for (const row of rows) {
    let boxes: LineBox[];
    try {
      boxes = JSON.parse(String(row.boxes));
    } catch {
      continue;
    }
    const lines = textLines(String(row.content ?? ""));
    if (lines.length === boxes.length) printed.push({ page: Number(row.page_number), lines, boxes });
  }
  return exactMarks(passage, printed);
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
  const marks = (await passageOnPages(input.granthKey, kept, input.passage).catch(() => null))?.marks ?? (new Map() as PageMarks);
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
