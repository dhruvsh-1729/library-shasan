// The words of an APC granth-pages PDF (Maharaj Saheb and Pooja ben, 5 Dec
// 2026): a report page of which kram were done how ("जो क्रम नंबर पर काम नहीं
// किया है, उसका रिपोर्ट"), and the new anuvaad set below a kram's pages when
// the book has no Gujarati of it ("उसके नीचे नया भाषांतर आ जाना चाहिए").
// No server code: the browser page uses it too.

import type { ApcEntry } from "@/lib/anuvaad/apc";

export type ApcOutcome = {
  no: string;
  granth: string;
  /** "Book name (196), PDF 120-124", or "" when not found in our library. */
  foundIn: string;
  /** The book's own Gujarati was found. */
  book: boolean;
  /** A new anuvaad was written. */
  anuvaad: boolean;
  /** Found in a book of ours that has no PDF to cut pages from. */
  noPdf?: string;
};

const list = (rows: ApcOutcome[]) => rows.map((r) => r.no || "?").join(", ");

/** The report, as anuvaad markup. */
export function apcReportMarkup(title: string, outcomes: ApcOutcome[]) {
  const withBook = outcomes.filter((o) => o.foundIn && o.book);
  const pagesNew = outcomes.filter((o) => o.foundIn && !o.book && o.anuvaad);
  const notFoundNew = outcomes.filter((o) => !o.foundIn && o.anuvaad);
  // (a kram found in a book without a PDF counts here too: there are no pages to print)
  const notDone = outcomes.filter((o) => !o.book && !o.anuvaad);
  // kram numbers the file skips: their entries could not be read from it
  const nos = outcomes.map((o) => Number(o.no)).filter((n) => n > 0);
  const have = new Set(nos);
  const unread = Array.from({ length: nos.length ? Math.max(...nos) : 0 }, (_, i) => i + 1).filter((n) => !have.has(n));
  const lines = [
    `# ${title ? `${title} – ` : ""}रिपोर्ट`,
    `**कुल क्रम:** ${outcomes.length}`,
    `**ग्रंथ के पेज + ग्रंथ का गुजराती भाषांतर (${withBook.length}):** ${list(withBook) || "–"}`,
    `**ग्रंथ के पेज, भाषांतर नहीं मिला – नीचे नવો અનુવાદ (${pagesNew.length}):** ${list(pagesNew) || "–"}`,
    `**लाइब्रेरी में नहीं मिला – सिर्फ નવો અનુવાદ (${notFoundNew.length}):** ${list(notFoundNew) || "–"}`,
    `**काम नहीं हुआ (${notDone.length + unread.length}):** ${[list(notDone), unread.length ? `${unread.join(", ")} (APC में शास्त्रपाठ नहीं है)` : ""].filter(Boolean).join(", ") || "–"}`,
    "## क्रम अनुसार",
    ...outcomes.map((o) => `- **क्र. ${o.no || "?"}:** ${o.foundIn || (o.noPdf ? `${o.noPdf} में मिला, पर उसकी PDF लाइब्रेरी में नहीं है` : "लाइब्रेरी में नहीं मिला")}${o.book ? " · ગુજરાતી ભાષાંતર" : o.anuvaad ? " · નવો અનુવાદ" : " · काम नहीं हुआ"}`),
    "ग्रंथ के पेज पर हमारा पाठ लाल रेखा से अंडरलाइन है। हर पेज के नीचे APC Kr. नंबर, बुक नंबर और पेज नंबर लिखा है।",
  ];
  return lines.join("\n");
}

/** The book's main part (its "> " lines) as plain text, to underline on its pages. */
export function bookMainText(markup: string) {
  return markup
    .split("\n")
    .filter((l) => /^>\s*/.test(l))
    .map((l) => l.replace(/^>\s*/, ""))
    .join("\n");
}

/** A kram's new anuvaad, all of it ours, so all of it underlined. */
export function apcNewAnuvaadMarkup(entry: Pick<ApcEntry, "granth" | "adhyay">, anuvaad: string) {
  const where = [entry.granth, entry.adhyay].filter(Boolean).join(", ");
  const body = anuvaad
    .split("\n")
    .filter((l) => l.trim() && !/^#\s+/.test(l) && !/^\**\s*વિષય\s*\**\s*[:：]/.test(l))
    .map((l) => (/^(?:#{2,}\s|[-*•]\s|\|\s|>\s|\*\*)/.test(l.trim()) ? l : `> ${l.trim()}`));
  return [`(નવો અનુવાદ${where ? `: ${where}` : ""})`, ...body].join("\n");
}

/** An entry whose "(क्र.-N)" was not read gets the number between its neighbours'. */
export function fillMissingNumbers<T extends { no: string }>(entries: T[]): T[] {
  return entries.map((e, i) => {
    if (e.no) return e;
    const before = Number(entries[i - 1]?.no);
    const after = Number(entries[i + 1]?.no);
    if (before && after && after - before === 2) return { ...e, no: String(before + 1) };
    return e;
  });
}
