import type { NextApiRequest, NextApiResponse } from "next";
import { setNoStore } from "@/lib/api-cache";
import { protectApi } from "@/lib/auth-guard";
import { PERMISSIONS } from "@/lib/auth-permissions";
import { type AnuvaadPdfSection, buildAnuvaadPdf } from "@/lib/anuvaad/pdf";
import { parseAnuvaad } from "@/lib/anuvaad/markup";
import { type BoxAnuvaadRow, buildBoxAnuvaadPdf } from "@/lib/anuvaad/box-table-pdf";

// The anuvaad pages as a PDF, from what the page shows (after the reader's
// edits, sent as markup). The page puts the uploaded box pages in front of
// them; nothing is stored.

export const config = { api: { bodyParser: { sizeLimit: "8mb" }, responseLimit: false } };

const MAX_SECTIONS = 200;

function readSections(raw: unknown): AnuvaadPdfSection[] | null {
  if (!Array.isArray(raw) || !raw.length || raw.length > MAX_SECTIONS) return null;
  const sections = raw
    .map((s) => {
      const section = (s ?? {}) as Record<string, unknown>;
      const aside = section.aside ? parseAnuvaad(String(section.aside).normalize("NFC").slice(0, 60_000)) : [];
      const labels = Array.isArray(section.labels) && section.labels.length === 2 ? (section.labels.map((l) => String(l ?? "").slice(0, 120)) as [string, string]) : undefined;
      return {
        caption: String(section.caption ?? "").normalize("NFC").slice(0, 300),
        blocks: parseAnuvaad(String(section.markup ?? "").normalize("NFC").slice(0, 60_000)),
        ...(aside.length ? { aside, labels } : {}),
      };
    })
    .filter((s) => s.blocks.length);
  return sections.length ? sections : null;
}

const str = (v: unknown, max: number) => String(v ?? "").normalize("NFC").slice(0, max);
const num = (v: unknown) => (Number.isFinite(Number(v)) ? Number(v) : 0);

/** Rows for the box-format table (layout "box"), checked field by field. */
function readBoxRows(raw: unknown): BoxAnuvaadRow[] | null {
  if (!Array.isArray(raw) || !raw.length || raw.length > MAX_SECTIONS) return null;
  return raw.map((x) => {
    const r = (x ?? {}) as Record<string, unknown>;
    const p = r.place as Record<string, unknown> | null | undefined;
    return {
      sr: str(r.sr, 20),
      vt: str(r.vt, 20),
      granth: str(r.granth, 500),
      shastraPath: str(r.shastraPath, 20_000),
      vishay: str(r.vishay, 300),
      place: p
        ? {
            granthName: str(p.granthName, 300),
            bookNumber: str(p.bookNumber, 30),
            page: num(p.page),
            printedPage: p.printedPage == null ? null : str(p.printedPage, 20),
            pages: (Array.isArray(p.pages) ? p.pages : []).slice(0, 40).map((q: Record<string, unknown>) => ({ page: num(q?.page), printedPage: q?.printedPage == null ? null : str(q.printedPage, 20) })),
          }
        : null,
      bookPages: Array.isArray(r.bookPages) ? r.bookPages.slice(0, 40).map(num) : null,
      bookMarkup: str(r.bookMarkup, 60_000),
      aiMarkup: str(r.aiMarkup, 60_000),
    };
  });
}

async function handler(req: NextApiRequest, res: NextApiResponse) {
  setNoStore(res);
  if (req.method !== "POST") {
    res.setHeader("Allow", "POST");
    return res.status(405).json({ error: "Method not allowed" });
  }
  if ((req.body ?? {}).layout === "box") {
    const rows = readBoxRows(req.body.rows);
    if (!rows) return res.status(400).json({ error: "There is no anuvaad to put in the PDF." });
    const bytes = await buildBoxAnuvaadPdf({ title: str(req.body.title, 300) || "ગુજરાતી અનુવાદ", rows });
    res.setHeader("Content-Type", "application/pdf");
    res.setHeader("Content-Disposition", `attachment; filename="anuvaad-box.pdf"`);
    res.setHeader("Content-Length", String(bytes.length));
    return res.status(200).send(Buffer.from(bytes));
  }
  const sections = readSections((req.body ?? {}).sections);
  if (!sections) return res.status(400).json({ error: "There is no anuvaad to put in the PDF." });
  // "Any PDF pages" puts each original page before its anuvaad: it asks for
  // no page numbers and is told where each section starts.
  const starts: number[] = [];
  const bytes = await buildAnuvaadPdf(sections, { numbers: (req.body ?? {}).numbers !== false, ofTotal: true, continuous: (req.body ?? {}).numbers !== false, starts });
  res.setHeader("X-Section-Starts", starts.join(","));
  res.setHeader("Content-Type", "application/pdf");
  res.setHeader("Content-Disposition", `attachment; filename="anuvaad.pdf"`);
  res.setHeader("Content-Length", String(bytes.length));
  res.status(200).send(Buffer.from(bytes));
}

export default protectApi(handler, PERMISSIONS.pdfBuild);
