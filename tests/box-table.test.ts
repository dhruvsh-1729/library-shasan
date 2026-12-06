import assert from "node:assert/strict";
import test from "node:test";
import { PDFDocument } from "pdf-lib";
import { type BoxAnuvaadRow, anuvaadParagraphs, buildBoxAnuvaadPdf, remLines } from "@/lib/anuvaad/box-table-pdf";
import { guessCategory } from "@/lib/user-files";

const place = {
  granthName: "Dharma Pariksha · Part 2",
  bookNumber: "168",
  page: 125,
  printedPage: "119",
  pages: [
    { page: 125, printedPage: "119" },
    { page: 127, printedPage: "121" },
    { page: 129, printedPage: "123" },
  ],
};

const row = (over: Partial<BoxAnuvaadRow>): BoxAnuvaadRow => ({
  sr: "1",
  vt: "स्व.",
  granth: "धर्मपरीक्षा स्वोपज्ञ टीका, गाथा 40",
  shastraPath: "यदपि-साधुभक्तस्य द्रव्यतस्तीर्थकृतोऽपि मरीचेः",
  vishay: "11.22.2 - संदिग्धउत्सूत्र",
  place,
  bookPages: [127, 129],
  bookMarkup: "(લાઇબ્રેરી: Dharma Pariksha, પાનાં ૧૨૧–૧૨૩)\nટીકાર્થ: આગળ\n> આપણો પાઠ",
  aiMarkup: "(નવો અનુવાદ: ધર્મપરીક્ષા)\nનવો પાઠ",
  ...over,
});

test("Rem gives the granth, its number and the printed pages of the passage and its Gujarati", () => {
  assert.deepEqual(remLines(row({})), ["Dharma Pariksha · Part 2", "ગ્રંથ નં. 168", "પાઠ: પાનું ૧૧૯", "અનુવાદ: પાનાં ૧૨૧–૧૨૩"]);
  // Gujarati on the passage's own page: one page line
  assert.deepEqual(remLines(row({ bookPages: [125] })).slice(2), ["પાનું ૧૧૯"]);
  // found but no book Gujarati: the passage's page still goes in Rem
  assert.deepEqual(remLines(row({ bookPages: null, bookMarkup: "" })).slice(2), ["પાનું ૧૧૯"]);
  assert.deepEqual(remLines(row({ place: null, bookPages: null, bookMarkup: "" })), ["ગ્રંથમાં મળ્યું નથી"]);
});

test("the anuvaad cell: library then new anuvaad, our part underlined; without a book all of the new one", () => {
  const both = anuvaadParagraphs(row({}));
  assert.equal(both[0][0].text, "લાઇબ્રેરી:");
  assert.ok(both.some((p) => p.some((x) => x.text === "આપણો પાઠ" && x.underline)));
  assert.ok(both.some((p) => p[0].text === "નવો અનુવાદ:"));
  assert.ok(!both.some((p) => p.some((x) => x.text.startsWith("(લાઇબ્રેરી"))), "the where-from line is said in Rem");
  const alone = anuvaadParagraphs(row({ bookMarkup: "", bookPages: null }));
  assert.equal(alone[0][0].text, "નવો અનુવાદ:");
  assert.ok(alone.slice(1).every((p) => p.every((x) => x.underline)));
});

test("the box-format PDF is a landscape table, one page or more", async () => {
  const bytes = await buildBoxAnuvaadPdf({ title: "11.22.2 - संदिग्धउत्सूत्र", rows: [row({}), row({ sr: "2", place: null, bookPages: null, bookMarkup: "" })] });
  const doc = await PDFDocument.load(bytes);
  const { width, height } = doc.getPage(0).getSize();
  assert.ok(width > height);
});

test("files kept before kinds were stored get one from their folder and name", () => {
  assert.equal(guessCategory("upload", "x.pdf"), "upload");
  assert.equal(guessCategory("ready", "17.2B कथा-अकथा APC - granth pages.pdf"), "apc");
  assert.equal(guessCategory("ready", "11.22 anuvaad.pdf"), "anuvaad");
  assert.equal(guessCategory("ready", "जीव vyutpatti.pdf"), "vyutpatti");
  assert.equal(guessCategory("parts", "Updeshmala p12-14.pdf"), "anuvaad");
});
