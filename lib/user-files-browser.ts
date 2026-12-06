// Browser side of "My files" (lib/user-files): keep a file chosen on this
// device for every device signed in with the same login, keep each finished
// file in "Ready", and open a kept file to work with it again.

export type Folder = "upload" | "parts" | "ready";
/** Which part of the site made a file (lib/user-files CATEGORIES). */
export type Category = "upload" | "anuvaad" | "apc" | "pages" | "box-text" | "vyutpatti" | "extractor" | "search" | "other";
export const CATEGORY_LABELS: Record<Category, string> = {
  upload: "Uploaded",
  anuvaad: "Box anuvaad",
  apc: "APC granth pages",
  pages: "Pages anuvaad",
  "box-text": "Box text",
  vyutpatti: "Vyutpatti",
  extractor: "Granth pages",
  search: "Search exports",
  other: "Other",
};
export type MyFile = {
  id: string;
  folder: Folder;
  name: string;
  type: string;
  size: number;
  createdAt: string;
  expiresAt: string;
  sourceId: string | null;
  category: Category;
};

export const CHANGED = "myfiles:changed";
const KEPT_TYPES = /^(application\/pdf|image\/(jpeg|png)|text\/csv|application\/vnd\.openxmlformats-officedocument\.(wordprocessingml\.document|spreadsheetml\.sheet))$/;
const MAX = 64 * 1024 * 1024;

/** Files opened from My files carry their id, so they are not kept a second time. */
const fromMyFiles = new WeakMap<Blob, string>();

export async function listMyFiles(folder?: Folder): Promise<MyFile[]> {
  const res = await fetch(`/api/files${folder ? `?folder=${folder}` : ""}`, { cache: "no-store" });
  if (!res.ok) throw new Error((await res.json().catch(() => ({}))).error || "Your files could not be listed.");
  return (await res.json()).files as MyFile[];
}

/** Keeps a file in My files for 28 days; null when it is not a kind that is kept or it failed. */
export async function keepFile(blob: Blob, name: string, folder: Folder, category?: Category, sourceId?: string | null): Promise<MyFile | null> {
  const lower = name.toLowerCase();
  const type = (blob.type || (lower.endsWith(".pdf") ? "application/pdf" : lower.endsWith(".csv") ? "text/csv" : "")).split(";")[0].trim();
  if (!KEPT_TYPES.test(type) || blob.size > MAX || !blob.size) return null;
  try {
    const res = await fetch("/api/files", {
      method: "POST",
      headers: {
        "Content-Type": type,
        "X-File-Name": encodeURIComponent(name),
        "X-File-Folder": folder,
        ...(category ? { "X-File-Category": category } : {}),
        ...(sourceId ? { "X-File-Source": sourceId } : {}),
      },
      body: blob,
    });
    if (!res.ok) return null;
    const { file } = (await res.json()) as { file: MyFile };
    window.dispatchEvent(new CustomEvent(CHANGED));
    return file;
  } catch {
    return null;
  }
}

/** Files chosen from this device go to "Uploaded", once (a file of the same name and size already there is not kept again). */
export async function keepUploads(files: Iterable<File>) {
  const fresh = [...files].filter((f) => !fromMyFiles.has(f));
  if (!fresh.length) return;
  const have = await listMyFiles("upload").catch(() => [] as MyFile[]);
  for (const f of fresh) {
    if (have.some((h) => h.name === f.name && h.size === f.size)) continue;
    await keepFile(f, f.name, "upload", "upload");
  }
}

/** A kept file, as a File to work with on this page. */
export async function openMyFile(file: MyFile): Promise<File> {
  const res = await fetch(`/api/files/${encodeURIComponent(file.id)}`, { headers: { "X-Files-Use": "1" }, cache: "no-store" });
  if (!res.ok) throw new Error((await res.json().catch(() => ({}))).error || "The file could not be opened.");
  const out = new File([await res.blob()], file.name, { type: file.type });
  fromMyFiles.set(out, file.id);
  return out;
}

export async function deleteMyFile(id: string) {
  const res = await fetch(`/api/files/${encodeURIComponent(id)}`, { method: "DELETE" });
  window.dispatchEvent(new CustomEvent(CHANGED));
  return res.ok;
}

export function daysLeft(file: MyFile) {
  return Math.max(0, Math.ceil((Date.parse(file.expiresAt) - Date.now()) / 86_400_000));
}

export function sizeText(bytes: number) {
  return bytes >= 1024 * 1024 ? `${(bytes / 1024 / 1024).toFixed(1)} MB` : `${Math.max(1, Math.round(bytes / 1024))} KB`;
}
