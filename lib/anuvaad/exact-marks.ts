// Which words of a book's pages are the passage, letter by letter. Maharaj
// Saheb, 14 Dec 2026, on the 11.16.1 pages: only as much as the box holds is to
// be underlined, in the Sanskrit, never the Gujarati. Whole lines picked by
// their three-letter pieces (the way before) ran over onto the word-meanings
// and the Gujarati round the text. No server code.

import type { LineBox } from "@/lib/line-box-rings";

export type PrintedPage = { page: number; lines: string[]; boxes: LineBox[] };

/** Shorter runs of the same letters are chance, not the passage. */
const MIN_RUN = 9;
const GAP = -1;

/** A word's letters as compared: no nasals, virama, avagraha or doubled consonants, which editions and OCR print differently. */
function wordLetters(word: string) {
  return (
    word
      .normalize("NFC")
      .replace(/़/g, "")
      .replace(/[ङञणनम]्(?=[क-ह])/g, "")
      .replace(/[ंँः्ऽ]/g, "")
      .replace(/([क-ह])\1+/g, "$1")
      .match(/[ऄ-हा-ौॐॠ-ॣ]/g) ?? []
  );
}

const count = (text: string, re: RegExp) => text.match(re)?.length ?? 0;
const isDevanagari = (line: string) => {
  const d = count(line, /[ऀ-ॿ]/g);
  return d > 3 && d > 2 * count(line, /[઀-૿]/g);
};

/** The passage's letters: without the box's own labels (अ॰- मू॰- टी॰-) and any Gujarati note read in after it. */
function passageLetters(passage: string) {
  return passage
    .replace(/[઀-૿][\s\S]*$/, "")
    .replace(/(?:^|\s)(?:अ॰-|मू॰-|टी॰-|पञ्जिका-|मूलम्-)/g, " ")
    .split(/\s+/)
    .flatMap(wordLetters);
}

/** The longest run of letters in both, each side's used letters being GAP (-1, -2 never equal). */
function longestRun(a: Int32Array, b: Int32Array) {
  let prev = new Int32Array(b.length + 1);
  let next = new Int32Array(b.length + 1);
  const best = { a: 0, b: 0, size: 0 };
  for (let i = 0; i < a.length; i += 1) {
    const x = a[i];
    for (let j = 0; j < b.length; j += 1) {
      const n = x >= 0 && x === b[j] ? prev[j] + 1 : 0;
      next[j + 1] = n;
      if (n > best.size) {
        best.size = n;
        best.a = i - n + 1;
        best.b = j - n + 1;
      }
    }
    [prev, next] = [next, prev];
  }
  return best;
}

/** Width of a word in print, in letters (vowel signs take none). */
const printWidth = (word: string) => Math.max(1, word.replace(/\p{M}/gu, "").length);

/**
 * The boxes to underline on each page, and the share of the passage found on
 * them. Every stretch of the passage is used once, so a word-by-word gloss
 * repeating it is left alone.
 */
export function exactMarks(passage: string, pages: PrintedPage[]) {
  const marks = new Map<number, LineBox[]>();
  const wanted = passageLetters(passage);
  if (wanted.length < MIN_RUN) return { marks, share: 0 };

  const printed: string[] = [];
  const owner: Array<{ p: number; line: number; word: number } | null> = [];
  pages.forEach(({ lines }, p) => {
    lines.forEach((text, line) => {
      if (isDevanagari(text))
        text.trim().split(/\s+/).forEach((w, word) => {
          for (const ch of wordLetters(w)) {
            printed.push(ch);
            owner.push({ p, line, word });
          }
        });
      else {
        printed.push("");
        owner.push(null);
      }
    });
    printed.push("");
    owner.push(null);
  });

  const code = (ch: string) => (ch ? ch.charCodeAt(0) : GAP);
  const a = Int32Array.from(wanted, code);
  const b = Int32Array.from(printed, code);
  const covered = new Uint8Array(b.length);
  const runs: Array<{ a: number; b: number; size: number }> = [];
  for (;;) {
    const run = longestRun(a, b);
    if (run.size < MIN_RUN) break;
    runs.push(run);
    a.fill(GAP, run.a, run.a + run.size);
    b.fill(GAP, run.b, run.b + run.size);
    covered.fill(1, run.b, run.b + run.size);
  }
  // a misread letter or two between two runs that follow each other in both
  runs.sort((x, y) => x.b - y.b);
  for (let i = 1; i < runs.length; i += 1) {
    const [x, y] = [runs[i - 1], runs[i]];
    const inBook = y.b - x.b - x.size;
    const inBox = y.a - x.a - x.size;
    if (inBook > 0 && inBook <= 40 && inBox >= -3 && inBox <= 45 && Math.abs(inBook - inBox) <= 14) covered.fill(1, x.b + x.size, y.b);
  }

  const words = new Map<string, { p: number; line: number; word: number; all: number; hit: number }>();
  const onPage = pages.map(() => 0);
  owner.forEach((o, i) => {
    if (!o) return;
    const key = `${o.p}:${o.line}:${o.word}`;
    const w = words.get(key) ?? { ...o, all: 0, hit: 0 };
    w.all += 1;
    w.hit += covered[i];
    onPage[o.p] += covered[i];
    words.set(key, w);
  });
  // a page with only a stray run of the passage's letters does not hold it
  const holds = onPage.map((n) => n >= Math.min(24, wanted.length * 0.5));

  const byLine = new Map<string, number[]>();
  for (const w of words.values()) {
    if (!holds[w.p] || w.hit * 2 < w.all) continue;
    const key = `${w.p}:${w.line}`;
    byLine.set(key, [...(byLine.get(key) ?? []), w.word]);
  }
  for (const [key, on] of byLine) {
    const [p, line] = key.split(":").map(Number);
    const { page, lines, boxes } = pages[p];
    const box = boxes[line];
    if (!box) continue;
    const [l, t, r, bottom] = box;
    if (!(r > l && bottom > t && bottom - t < 0.12)) continue;
    const text = lines[line].trim().split(/\s+/);
    // where each word starts and ends, by its share of the line's letters
    const at: Array<[number, number]> = [];
    let x = 0;
    for (const w of text) {
      at.push([x, x + printWidth(w)]);
      x += printWidth(w) + 0.6;
    }
    const scale = (r - l) / Math.max(1, x - 0.6);
    const spans: Array<[number, number]> = [];
    for (const w of [...on].sort((m, n) => m - n)) {
      const last = spans[spans.length - 1];
      const between = last ? text.slice(last[1] + 1, w) : [];
      if (last && between.every((s) => !wordLetters(s).length)) last[1] = w;
      else spans.push([w, w]);
    }
    const kept = marks.get(page) ?? [];
    for (const [from, to] of spans) kept.push([l + at[from][0] * scale, t, l + at[to][1] * scale, bottom]);
    marks.set(page, kept);
  }
  const found = onPage.reduce((n, v, p) => n + (holds[p] ? v : 0), 0);
  return { marks, share: Math.min(1, found / wanted.length) };
}
