import type { NextApiRequest, NextApiResponse } from "next";
import { setNoStore } from "@/lib/api-cache";
import { protectApi } from "@/lib/auth-guard";
import { PERMISSIONS } from "@/lib/auth-permissions";
import { MAX_FILE_BYTES, addFile, isCategory, isFolder, listFiles } from "@/lib/user-files";

// GET  /api/files[?folder=upload|parts|ready] → { files } (the caller's own, not expired)
// POST /api/files  body: the file's bytes; headers X-File-Name (URI-encoded),
//      X-File-Folder, optional X-File-Source (the uploaded file it came from)
//      and X-File-Category (which part of the site made it).
// Every query is limited to the signed-in account's own files.

export const config = { api: { bodyParser: false, responseLimit: false }, maxDuration: 120 };

const ACCEPTED = /^(application\/pdf|image\/(jpeg|png)|text\/csv|application\/vnd\.openxmlformats-officedocument\.(wordprocessingml\.document|spreadsheetml\.sheet))$/;

async function readBody(req: NextApiRequest) {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of req) {
    size += chunk.length;
    if (size > MAX_FILE_BYTES) throw new Error("too big");
    chunks.push(chunk as Buffer);
  }
  return new Uint8Array(Buffer.concat(chunks));
}

async function handler(req: NextApiRequest, res: NextApiResponse, user: { id: string }) {
  setNoStore(res);
  if (req.method === "GET") {
    const folder = isFolder(req.query.folder) ? req.query.folder : undefined;
    return res.status(200).json({ files: await listFiles(user.id, folder) });
  }
  if (req.method !== "POST") return res.status(405).json({ error: "GET or POST" });
  const folder = req.headers["x-file-folder"];
  if (!isFolder(folder)) return res.status(400).json({ error: "Choose a folder." });
  const type = String(req.headers["content-type"] ?? "").split(";")[0].trim();
  if (!ACCEPTED.test(type)) return res.status(415).json({ error: "Only PDF, JPG, PNG, CSV, Word and Excel files are kept." });
  let name = "file";
  try {
    name = decodeURIComponent(String(req.headers["x-file-name"] ?? "file"));
  } catch {
    // keep "file"
  }
  let bytes: Uint8Array;
  try {
    bytes = await readBody(req);
  } catch {
    return res.status(413).json({ error: `Files up to ${MAX_FILE_BYTES / 1024 / 1024} MB are kept.` });
  }
  if (!bytes.length) return res.status(400).json({ error: "The file is empty." });
  const source = req.headers["x-file-source"];
  const category = req.headers["x-file-category"];
  try {
    const file = await addFile(user.id, { folder, name, type, bytes, sourceId: typeof source === "string" && source ? source : null, category: isCategory(category) ? category : null });
    return res.status(201).json({ file });
  } catch (error) {
    console.error("keep file failed:", error instanceof Error ? error.message : error);
    return res.status(502).json({ error: "The file could not be kept just now. Please try again." });
  }
}

export default protectApi(handler, PERMISSIONS.libraryRead);
