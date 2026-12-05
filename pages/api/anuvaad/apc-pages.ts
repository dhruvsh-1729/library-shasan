import type { NextApiRequest, NextApiResponse } from "next";
import { PDFDocument } from "pdf-lib";
import { setNoStore } from "@/lib/api-cache";
import { protectApi } from "@/lib/auth-guard";
import { PERMISSIONS } from "@/lib/auth-permissions";
import { appendApcEntryPages } from "@/lib/anuvaad/apc-pages";

// POST { granthKey, page, bookPages?, passage, gujarati?, label? } → the APC
// entry's library pages (±2, its text underlined), as one PDF (see
// lib/anuvaad/apc-pages). Header X-Pdf-Pages: the PDF page numbers given.

export const config = { api: { bodyParser: { sizeLimit: "300kb" }, responseLimit: false }, maxDuration: 120 };

const text = (value: unknown, max: number) => String(value ?? "").normalize("NFC").slice(0, max);

async function handler(req: NextApiRequest, res: NextApiResponse) {
  setNoStore(res);
  if (req.method !== "POST") return res.status(405).json({ error: "POST" });
  const body = (req.body ?? {}) as Record<string, unknown>;
  const granthKey = text(body.granthKey, 40);
  const page = Number(body.page) || 0;
  if (!granthKey || page < 1) return res.status(400).json({ error: "Which book and page?" });
  const bookPages = Array.isArray(body.bookPages) ? body.bookPages.map(Number).filter((n) => n > 0).slice(0, 12) : [];
  try {
    const out = await PDFDocument.create();
    const pages = await appendApcEntryPages(out, { granthKey, page, bookPages, passage: text(body.passage, 20_000), gujarati: text(body.gujarati, 40_000), label: text(body.label, 40) });
    if (!pages.length) return res.status(404).json({ error: "This book has no PDF to cut pages from." });
    res.setHeader("Content-Type", "application/pdf");
    res.setHeader("X-Pdf-Pages", pages.join(","));
    return res.status(200).send(Buffer.from(await out.save()));
  } catch (error) {
    console.error("apc pages failed:", error instanceof Error ? error.message : error);
    return res.status(502).json({ error: "The pages could not be cut from the PDF just now." });
  }
}

export default protectApi(handler, PERMISSIONS.libraryRead);
