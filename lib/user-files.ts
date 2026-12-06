// "My files": PDFs and photos a signed-in account keeps on the site for 28
// days, so a file uploaded from one phone is there on every device signed in
// with the same login, without sending it round on WhatsApp (Pooja ben for
// Maharaj Saheb, 2 Dec 2026: "एक ही मोबाइल में से फ़ाइल अपलोड हो जाए … डाउनलोड
// ना कर सके … जो नई फ़ाइल रेडी होती है वह एक ही जगह इकट्ठा हो जाए … ब्रेक वाली
// फ़ाइल भी एक दूसरे फ़ोल्डर में जमा हो जाए").
//
// Three folders:
//   upload — files the account chose (box files, APC files, any PDF). They can
//            be used on the site but are never handed out as a download.
//   parts  — pages cut from a book or a file while working.
//   ready  — the finished files (anuvaad, granth pages), to download and print.
//
// The bytes are kept on UploadThing; its address stays on the server (Turso
// table user_files), and every read goes through /api/files/[id] for the
// file's own account. After 28 days a file is gone: rows past expires_at are
// never listed or served, and the sweep deletes them and their UploadThing
// files. Server only.

import { UTApi } from "uploadthing/server";
import { getTursoClient } from "@/lib/turso";

export const FILE_DAYS = 28;
export const MAX_FILE_BYTES = 64 * 1024 * 1024;
export const FOLDERS = ["upload", "parts", "ready"] as const;
export type Folder = (typeof FOLDERS)[number];
export const isFolder = (v: unknown): v is Folder => typeof v === "string" && (FOLDERS as readonly string[]).includes(v);

// Which part of the site made a file (Dhruv, 6 Dec 2026: every file made on
// the site is kept and listed in History by date, sorted into its kind).
export const CATEGORIES = ["upload", "anuvaad", "apc", "pages", "box-text", "vyutpatti", "extractor", "search", "other"] as const;
export type Category = (typeof CATEGORIES)[number];
export const isCategory = (v: unknown): v is Category => typeof v === "string" && (CATEGORIES as readonly string[]).includes(v);

/** A category for a file kept before categories were stored, from its folder and name. */
export function guessCategory(folder: string, name: string): Category {
  if (folder === "upload") return "upload";
  const n = name.toLowerCase();
  if (/apc|granth pages/.test(n)) return "apc";
  if (/vyutpatti/.test(n)) return "vyutpatti";
  if (/box text/.test(n)) return "box-text";
  if (/anuvaad/.test(n)) return "anuvaad";
  if (folder === "parts") return "anuvaad"; // book pages cut on the Anuvaad page
  return "other";
}

/** What the browser sees of a file: never its storage address. */
export type UserFile = {
  id: string;
  folder: Folder;
  name: string;
  type: string;
  size: number;
  createdAt: string;
  expiresAt: string;
  /** For parts and ready files: the uploaded file they were made from, when known. */
  sourceId: string | null;
  category: Category;
};

let ut: UTApi | null = null;
const utapi = () => (ut ??= new UTApi({ token: process.env.UPLOADTHING_TOKEN }));

let ready: Promise<void> | null = null;
/** The table, made once per server start (not on every request). */
function ensureTable() {
  ready ??= (async () => {
    const db = getTursoClient();
    await db.execute(`CREATE TABLE IF NOT EXISTS user_files (
      id TEXT PRIMARY KEY,
      user_id TEXT NOT NULL,
      folder TEXT NOT NULL,
      name TEXT NOT NULL,
      type TEXT NOT NULL,
      size INTEGER NOT NULL,
      ut_key TEXT NOT NULL,
      ut_url TEXT NOT NULL,
      source_id TEXT,
      created_at TEXT NOT NULL,
      expires_at TEXT NOT NULL
    )`);
    await db.execute("CREATE INDEX IF NOT EXISTS user_files_user ON user_files (user_id, expires_at)");
    // added 6 Dec 2026; a table made before then gets the column once
    const cols = await db.execute("PRAGMA table_info(user_files)");
    if (!cols.rows.some((c) => String(c.name) === "category")) await db.execute("ALTER TABLE user_files ADD COLUMN category TEXT");
  })().catch((error) => {
    ready = null;
    throw error;
  });
  return ready;
}

const now = () => new Date().toISOString();

function toFile(row: Record<string, unknown>): UserFile {
  return {
    id: String(row.id),
    folder: String(row.folder) as Folder,
    name: String(row.name),
    type: String(row.type),
    size: Number(row.size),
    createdAt: String(row.created_at),
    expiresAt: String(row.expires_at),
    sourceId: row.source_id ? String(row.source_id) : null,
    category: isCategory(row.category) ? row.category : guessCategory(String(row.folder), String(row.name)),
  };
}

/** The account's files that have not expired, newest first. */
export async function listFiles(userId: string, folder?: Folder): Promise<UserFile[]> {
  await ensureTable();
  void sweepExpired();
  const r = await getTursoClient().execute({
    sql: `SELECT id, folder, name, type, size, created_at, expires_at, source_id, category FROM user_files
          WHERE user_id = ? AND expires_at > ? ${folder ? "AND folder = ?" : ""} ORDER BY created_at DESC LIMIT 500`,
    args: folder ? [userId, now(), folder] : [userId, now()],
  });
  return r.rows.map((row) => toFile(row as Record<string, unknown>));
}

/** Keeps a file for the account for 28 days. */
export async function addFile(userId: string, input: { folder: Folder; name: string; type: string; bytes: Uint8Array; sourceId?: string | null; category?: Category | null }): Promise<UserFile> {
  await ensureTable();
  const name = input.name.replace(/[\\/:*?"<>|\u0000-\u001f]+/g, " ").trim().slice(0, 200) || "file";
  const up = await utapi().uploadFiles(new File([input.bytes as BlobPart], name, { type: input.type || "application/octet-stream" }));
  if (up.error || !up.data) throw new Error(up.error?.message || "The file could not be stored.");
  const created = new Date();
  const expires = new Date(created.getTime() + FILE_DAYS * 86_400_000);
  const file: UserFile = {
    id: crypto.randomUUID(),
    folder: input.folder,
    name,
    type: input.type || "application/octet-stream",
    size: input.bytes.length,
    createdAt: created.toISOString(),
    expiresAt: expires.toISOString(),
    sourceId: input.sourceId ?? null,
    category: input.category ?? guessCategory(input.folder, name),
  };
  try {
    await getTursoClient().execute({
      sql: `INSERT INTO user_files (id, user_id, folder, name, type, size, ut_key, ut_url, source_id, created_at, expires_at, category)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      args: [file.id, userId, file.folder, file.name, file.type, file.size, up.data.key, up.data.ufsUrl ?? up.data.url, file.sourceId, file.createdAt, file.expiresAt, file.category],
    });
  } catch (error) {
    await utapi().deleteFiles(up.data.key).catch(() => undefined);
    throw error;
  }
  return file;
}

/** One of the account's files with its storage address (server use only), or null. */
export async function getStoredFile(userId: string, id: string) {
  await ensureTable();
  const r = await getTursoClient().execute({
    sql: "SELECT * FROM user_files WHERE id = ? AND user_id = ? AND expires_at > ?",
    args: [id, userId, now()],
  });
  const row = r.rows[0] as Record<string, unknown> | undefined;
  return row ? { file: toFile(row), url: String(row.ut_url), key: String(row.ut_key) } : null;
}

export async function deleteFile(userId: string, id: string) {
  const stored = await getStoredFile(userId, id);
  if (!stored) return false;
  await utapi().deleteFiles(stored.key).catch(() => undefined);
  await getTursoClient().execute({ sql: "DELETE FROM user_files WHERE id = ? AND user_id = ?", args: [id, userId] });
  return true;
}

let lastSweep = 0;
/** Deletes expired files from UploadThing and the table; at most once an hour per server. */
export async function sweepExpired(force = false) {
  if (!force && Date.now() - lastSweep < 3_600_000) return 0;
  lastSweep = Date.now();
  try {
    await ensureTable();
    const db = getTursoClient();
    const r = await db.execute({ sql: "SELECT id, ut_key FROM user_files WHERE expires_at <= ? LIMIT 500", args: [now()] });
    if (!r.rows.length) return 0;
    const keys = r.rows.map((row) => String(row.ut_key));
    await utapi().deleteFiles(keys);
    const ids = r.rows.map((row) => String(row.id));
    await db.execute({ sql: `DELETE FROM user_files WHERE id IN (${ids.map(() => "?").join(",")})`, args: ids });
    return ids.length;
  } catch (error) {
    console.error("user files sweep failed:", error instanceof Error ? error.message : error);
    return 0;
  }
}
