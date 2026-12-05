import type { NextApiRequest, NextApiResponse } from "next";
import { Readable } from "node:stream";
import { setNoStore } from "@/lib/api-cache";
import { protectApi } from "@/lib/auth-guard";
import { PERMISSIONS } from "@/lib/auth-permissions";
import { deleteFile, getStoredFile } from "@/lib/user-files";

// GET    /api/files/<id>  the file's bytes, for the site's own pages to work
//        with. An uploaded file is only given to the site's own fetch (header
//        X-Files-Use: 1), never to a link opened or saved in the browser, so
//        it cannot be downloaded from here. A ready or parts file is given as
//        a download with ?download=1.
// DELETE /api/files/<id>

export const config = { api: { responseLimit: false }, maxDuration: 120 };

async function handler(req: NextApiRequest, res: NextApiResponse, user: { id: string }) {
  setNoStore(res);
  const id = String(req.query.id ?? "");
  if (req.method === "DELETE") {
    return (await deleteFile(user.id, id)) ? res.status(200).json({ ok: true }) : res.status(404).json({ error: "No such file." });
  }
  if (req.method !== "GET") return res.status(405).json({ error: "GET or DELETE" });
  const stored = await getStoredFile(user.id, id);
  if (!stored) return res.status(404).json({ error: "This file is not there any more (files are kept 28 days)." });
  const download = req.query.download === "1" && stored.file.folder !== "upload";
  if (!download && req.headers["x-files-use"] !== "1") {
    return res.status(403).json({ error: "Uploaded files are used on the site, not downloaded." });
  }
  const upstream = await fetch(stored.url).catch(() => null);
  if (!upstream?.ok || !upstream.body) return res.status(502).json({ error: "The file could not be read just now." });
  res.setHeader("Content-Type", stored.file.type);
  const length = upstream.headers.get("content-length");
  if (length) res.setHeader("Content-Length", length);
  res.setHeader("Content-Disposition", `${download ? "attachment" : "inline"}; filename*=UTF-8''${encodeURIComponent(stored.file.name)}`);
  res.setHeader("X-Content-Type-Options", "nosniff");
  res.status(200);
  Readable.fromWeb(upstream.body as import("node:stream/web").ReadableStream).pipe(res);
}

export default protectApi(handler, PERMISSIONS.libraryRead);
