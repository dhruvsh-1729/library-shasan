// The स्वरूप anuvaad laid out as the box file itself (Sahebji, 6 Dec 2026:
// the anuvaad "in box format, so it is easier to print and review"): the same
// landscape table as Maharaj Saheb's box files, Sr | V.T | Granth |
// ShastraPath, then the Gujarati anuvaad of each row in its own column and,
// in Rem, the page of our library's granth the passage and its Gujarati are
// on, so the rows can be tallied with the book.
//
// The anuvaad cell holds the book's own Gujarati (લાઇબ્રેરી, our part bold and
// underlined) and the new anuvaad (નવો અનુવાદ); without book Gujarati the new
// anuvaad is all of our text, so it is underlined throughout (4 Dec 2026).

import { PDFDocument, type PDFPage, rgb } from "pdf-lib";
import { A4, FontEmbedder, MARGIN, type Piece, TextDrawer, type Word, loadFaces, strokeRect, wrapPieces } from "@/lib/word-list-pdf";
import { type AnuvaadBlock, parseAnuvaad } from "@/lib/anuvaad/markup";
import { gujaratiNumber } from "@/lib/anuvaad/pages";

/** One row as scripts/anuvaad_box_file.ts saves it (`<out>.rows.json`). */
export type BoxAnuvaadRow = {
  sr: string;
  vt: string;
  granth: string;
  shastraPath: string;
  vishay?: string;
  /** Where the passage was found in our library (null: not found). */
  place: {
    granthName: string;
    bookNumber: string;
    page: number;
    printedPage: string | null;
    pages: Array<{ page: number; printedPage: string | null }>;
  } | null;
  /** PDF pages the book's Gujarati was taken from. */
  bookPages: number[] | null;
  /** "(લાઇબ્રેરી: …)" then the book's Gujarati, as markup; "" when the book has none. */
  bookMarkup: string;
  /** "(નવો અનુવાદ: …)" then the new anuvaad, as markup; "" when it failed. */
  aiMarkup: string;
};

const SIZE = 10.5;
const HEAD_SIZE = 10.5;
const TITLE_SIZE = 12;
const LEADING = 1.5;
const PAD = 3.5;
const GAP = SIZE * 0.45; // between paragraphs of a cell
const HEADERS = ["Sr.", "V.T", "Granth", "ShastraPath", "ગુજરાતી અનુવાદ", "Rem"];
const WIDTHS = [3.6, 4.2, 10, 27, 44, 11.2];

/** Printed page of a PDF page (the PDF number when the page has none). */
function printed(row: BoxAnuvaadRow, pdfPage: number) {
  return Number(row.place?.pages.find((p) => p.page === pdfPage)?.printedPage) || pdfPage;
}

function pageRange(pages: number[]) {
  const a = Math.min(...pages);
  const b = Math.max(...pages);
  return a === b ? `પાનું ${gujaratiNumber(a)}` : `પાનાં ${gujaratiNumber(a)}–${gujaratiNumber(b)}`;
}

/** Rem: the library granth and the page(s) of the passage and of its Gujarati. */
export function remLines(row: BoxAnuvaadRow): string[] {
  const place = row.place;
  if (!place) return ["ગ્રંથમાં મળ્યું નથી"];
  const lines = [place.granthName];
  if (place.bookNumber) lines.push(`ગ્રંથ નં. ${place.bookNumber}`);
  const pathPage = Number(place.printedPage) || place.page;
  const bookPages = (row.bookPages ?? []).map((p) => printed(row, p));
  if (!bookPages.length || (bookPages.length === 1 && bookPages[0] === pathPage)) {
    lines.push(pageRange([pathPage]));
  } else {
    lines.push(`પાઠ: ${pageRange([pathPage])}`);
    lines.push(`અનુવાદ: ${pageRange(bookPages)}`);
  }
  return lines;
}

/** A block as one paragraph of pieces. */
function blockPieces(block: AnuvaadBlock, allMain: boolean): Piece[] {
  switch (block.kind) {
    case "title":
    case "section":
    case "vishay":
      return [{ text: block.text, weight: "bold" }];
    case "main":
      return [{ text: block.text, weight: "bold", underline: true }];
    case "point": {
      const indent = block.level === 2 ? "  ◦ " : "• ";
      const body: Piece = allMain ? { text: block.text, weight: "bold", underline: true } : { text: block.text, weight: "regular" };
      return block.label ? [{ text: `${indent}${block.label}: `, weight: "bold" }, body] : [{ text: indent, weight: "regular" }, body];
    }
    default:
      return [allMain ? { text: block.text, weight: "bold", underline: true } : { text: block.text, weight: "regular" }];
  }
}

/** The anuvaad cell's paragraphs: a short bold label, then the text. */
export function anuvaadParagraphs(row: BoxAnuvaadRow): Piece[][] {
  const out: Piece[][] = [];
  const add = (markup: string, label: string, allMain: boolean) => {
    // the "(લાઇબ્રેરી: book, page)" line is said in Rem; here only the label
    const blocks = parseAnuvaad(markup).filter((b, i) => !(i === 0 && /^\(?\s*(લાઇબ્રેરી|નવો અનુવાદ)/.test(b.text)));
    if (!blocks.length) return;
    out.push([{ text: label, weight: "bold" }]);
    for (const b of blocks) out.push(blockPieces(b, allMain));
  };
  if (row.bookMarkup) {
    add(row.bookMarkup, "લાઇબ્રેરી:", false);
    add(row.aiMarkup, "નવો અનુવાદ:", false);
  } else {
    add(row.aiMarkup, "નવો અનુવાદ:", true);
  }
  if (!out.length) out.push([{ text: "(અનુવાદ થઈ શક્યો નથી)", weight: "regular" }]);
  return out;
}

type Line = { words: Word[]; gapBefore: number };

export async function buildBoxAnuvaadPdf(options: { title: string; rows: BoxAnuvaadRow[] }) {
  const faces = await loadFaces();
  const doc = await PDFDocument.create();
  doc.setTitle(options.title);
  doc.setProducer("Granth library anuvaad");
  const embedder = new FontEmbedder(doc);
  const text = new TextDrawer(faces, embedder);
  const [pageWidth, pageHeight] = [A4[1], A4[0]];
  const room = pageWidth - 2 * MARGIN;
  const total = WIDTHS.reduce((a, b) => a + b, 0);
  const widths = WIDTHS.map((w) => (w / total) * room);
  const reference = faces.devanagari.regular;
  const ascent = (reference.ascender / reference.upem) * SIZE;
  const lineHeight = SIZE * LEADING;
  const top = pageHeight - MARGIN;
  const bottom = MARGIN + 18;

  const cellLines = (paragraphs: Piece[][], width: number, size = SIZE): Line[] =>
    paragraphs.flatMap((pieces, p) =>
      wrapPieces(text, pieces.length ? pieces : [{ text: " ", weight: "regular" }], size, width - 2 * PAD).map((words, i) => ({ words, gapBefore: p > 0 && i === 0 ? GAP : 0 }))
    );
  const heightOf = (lines: Line[]) => lines.reduce((h, l) => h + l.gapBefore + lineHeight, 0);

  const drawCell = (page: PDFPage, lines: Line[], x: number, y: number, size: number) => {
    let at = y - PAD;
    for (const line of lines) {
      at -= line.gapBefore;
      const base = at - ascent;
      let pen = x + PAD;
      let from: number | null = null;
      let last = pen;
      const rule = (end: number) => {
        if (from === null) return;
        page.drawLine({ start: { x: from, y: base - size * 0.3 }, end: { x: end, y: base - size * 0.3 }, thickness: 0.6, color: rgb(0, 0, 0) });
        from = null;
      };
      line.words.forEach((w, k) => {
        if (k) pen += w.space;
        for (const part of w.parts) {
          const start = pen;
          pen = text.draw(page, part.runs, pen, base, size);
          if (part.underline) from ??= start;
          else rule(last);
          last = pen;
        }
      });
      rule(last);
      at -= lineHeight;
    }
  };

  const head = HEADERS.map((h, c) => cellLines([[{ text: h, weight: "bold" }]], widths[c], HEAD_SIZE));
  const headHeight = Math.max(...head.map(heightOf)) + 2 * PAD;
  let page: PDFPage = null as unknown as PDFPage;
  let y = 0;
  const newPage = () => {
    page = doc.addPage([pageWidth, pageHeight]);
    y = top;
    const titleRuns = text.layout(options.title, "bold");
    text.draw(page, titleRuns, (pageWidth - text.width(titleRuns, TITLE_SIZE)) / 2, y - TITLE_SIZE, TITLE_SIZE);
    y -= TITLE_SIZE * 2;
    let x = MARGIN;
    head.forEach((lines, c) => {
      page.drawRectangle({ x, y: y - headHeight, width: widths[c], height: headHeight, color: rgb(0.92, 0.92, 0.92), borderWidth: 0.5, borderColor: rgb(0, 0, 0) });
      drawCell(page, lines, x, y, HEAD_SIZE);
      x += widths[c];
    });
    y -= headHeight;
  };
  newPage();

  const drawBand = (label: string) => {
    const lines = cellLines([[{ text: label, weight: "bold" }]], room);
    const h = heightOf(lines) + 2 * PAD;
    if (y - h - lineHeight * 3 < bottom) newPage();
    strokeRect(page, MARGIN, y - h, room, h, 0.5);
    const w = text.width(text.layout(label, "bold"), SIZE);
    drawCell(page, lines.map((l) => ({ ...l })), MARGIN + (room - w) / 2 - PAD, y, SIZE);
    y -= h;
  };

  let band = "";
  for (const row of options.rows) {
    if (row.vishay && row.vishay !== band) {
      band = row.vishay;
      drawBand(band);
    }
    const cells: Line[][] = [
      cellLines([[{ text: row.sr, weight: "regular" }]], widths[0]),
      cellLines([[{ text: row.vt, weight: "regular" }]], widths[1]),
      cellLines([[{ text: row.granth.replace(/\s+/g, " "), weight: "regular" }]], widths[2]),
      cellLines([[{ text: row.shastraPath.replace(/\s+/g, " ").trim(), weight: "regular" }]], widths[3]),
      cellLines(anuvaadParagraphs(row), widths[4]),
      cellLines(remLines(row).map((l, i) => [{ text: l, weight: i === 0 ? "bold" : "regular" } as Piece]), widths[5]),
    ];
    // the row runs over pages a page-full at a time, each cell continuing where it stopped
    const left = cells.map((c) => [...c]);
    let first = true;
    while (left.some((c) => c.length)) {
      const free = y - bottom - 2 * PAD;
      // start a row on a new page rather than with a line or two
      if (free < lineHeight * (first ? 3 : 1)) {
        newPage();
        continue;
      }
      const slices = left.map((lines) => {
        const take: Line[] = [];
        let h = 0;
        while (lines.length) {
          const l = take.length ? lines[0] : { ...lines[0], gapBefore: 0 };
          if (h + l.gapBefore + lineHeight > free) break;
          take.push(l);
          h += l.gapBefore + lineHeight;
          lines.shift();
        }
        return take;
      });
      // a row carried over to the next page says its Sr. again
      if (!first && !slices[0].length && row.sr) slices[0] = cellLines([[{ text: row.sr, weight: "regular" }]], widths[0]);
      const height = Math.max(...slices.map(heightOf)) + 2 * PAD;
      let x = MARGIN;
      slices.forEach((lines, c) => {
        strokeRect(page, x, y - height, widths[c], height, 0.5);
        drawCell(page, lines, x, y, SIZE);
        x += widths[c];
      });
      y -= height;
      first = false;
      if (left.some((c) => c.length)) newPage();
    }
  }

  const pages = doc.getPages();
  pages.forEach((p, i) => {
    const runs = text.layout(`${i + 1} of ${pages.length}`, "regular");
    text.draw(p, runs, (pageWidth - text.width(runs, 9.5)) / 2, MARGIN - 8, 9.5);
  });
  embedder.finish();
  return doc.save({ useObjectStreams: false });
}
