export function fileSafe(value: string) {
  return String(value || "download")
    .replace(/\.pdf$/i, "")
    .replace(/[^a-z0-9._\-\u0900-\u097f\u0a80-\u0aff]+/gi, "_")
    .replace(/^_+|_+$/g, "")
    .slice(0, 110) || "download";
}

import { type Category, keepFile } from "@/lib/user-files-browser";

/** Saves to this device; with `keep`, a copy also goes to My files (Ready) under that kind. */
export function downloadBlob(blob: Blob, filename: string, keep?: Category) {
  if (keep) void keepFile(blob, filename, "ready", keep);
  const url = URL.createObjectURL(blob);
  const anchor = document.createElement("a");
  anchor.href = url;
  anchor.download = filename;
  anchor.style.display = "none";
  document.body.appendChild(anchor);
  anchor.click();
  anchor.remove();
  // Revoking straight away can cancel the download in some browsers.
  window.setTimeout(() => URL.revokeObjectURL(url), 2000);
}

/** Prefers the file name the API already chose over rebuilding it in the browser. */
export function filenameFromResponse(response: Response, fallback: string) {
  const header = response.headers.get("Content-Disposition") || "";
  const utf8Match = header.match(/filename\*=UTF-8''([^;]+)/i);
  if (utf8Match) {
    try {
      const decoded = decodeURIComponent(utf8Match[1].trim());
      if (decoded) return decoded;
    } catch {
      // Fall through to the plain filename.
    }
  }
  const plainMatch = header.match(/filename="([^"]+)"/i);
  if (plainMatch?.[1]) return plainMatch[1];
  return fallback;
}

/** A name any phone or computer can save: no slashes or other reserved characters. */
export function cleanFileName(value: string, extension: string) {
  const base = value
    .replace(new RegExp(`\\${extension}$`, "i"), "")
    .replace(/[\\/:*?"<>|\u0000-\u001f]+/g, " ")
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, 120);
  return base ? `${base}${extension}` : "";
}
