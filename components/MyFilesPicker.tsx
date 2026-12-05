import Link from "next/link";
import { useEffect, useState } from "react";
import { CHANGED, type MyFile, daysLeft, listMyFiles, openMyFile, sizeText } from "@/lib/user-files-browser";

// "From My files": the files this login has kept (uploaded on any device),
// to work on here without choosing them from the phone again.

export function MyFilesPicker({ onPick, accept = /pdf|image/, multiple = false, disabled = false }: { onPick: (files: File[]) => void; accept?: RegExp; multiple?: boolean; disabled?: boolean }) {
  const [open, setOpen] = useState(false);
  const [files, setFiles] = useState<MyFile[] | null>(null);
  const [error, setError] = useState("");
  const [busy, setBusy] = useState("");
  const [chosen, setChosen] = useState<string[]>([]);

  useEffect(() => {
    if (!open) return;
    let live = true;
    const load = () =>
      listMyFiles("upload")
        .then((list) => live && setFiles(list.filter((f) => accept.test(f.type))))
        .catch((e) => live && setError(e instanceof Error ? e.message : "Your files could not be listed."));
    void load();
    window.addEventListener(CHANGED, load);
    return () => {
      live = false;
      window.removeEventListener(CHANGED, load);
    };
  }, [open, accept]);

  async function use(list: MyFile[]) {
    if (!list.length) return;
    setBusy(list.length > 1 ? `Opening ${list.length} files…` : `Opening ${list[0].name}…`);
    setError("");
    try {
      const out: File[] = [];
      for (const f of list) out.push(await openMyFile(f));
      setOpen(false);
      setChosen([]);
      onPick(out);
    } catch (e) {
      setError(e instanceof Error ? e.message : "The file could not be opened.");
    } finally {
      setBusy("");
    }
  }

  return (
    <>
      <button type="button" className="vyLink mfOpen" onClick={() => setOpen((v) => !v)} disabled={disabled} aria-expanded={open}>
        From My files
      </button>
      {open ? (
        <div className="mfPanel" role="dialog" aria-label="My files">
          <div className="mfHead">
            <strong>My files</strong>
            <span className="vyHint">Uploaded with this login on any device · kept 28 days</span>
            <Link className="vyLink" href="/files" target="_blank">
              Open My files
            </Link>
          </div>
          {error ? <p className="vyError">{error}</p> : null}
          {files === null && !error ? <p className="vyHint">Loading…</p> : null}
          {files?.length === 0 ? <p className="vyHint">No files yet. A file you choose here is kept for your other devices too.</p> : null}
          {files?.length ? (
            <ul className="mfList">
              {files.map((f) => (
                <li key={f.id}>
                  {multiple ? (
                    <input type="checkbox" checked={chosen.includes(f.id)} onChange={(e) => setChosen((c) => (e.target.checked ? [...c, f.id] : c.filter((x) => x !== f.id)))} aria-label={`Choose ${f.name}`} />
                  ) : null}
                  <span className="mfName">{f.name}</span>
                  <span className="mfMeta">
                    {sizeText(f.size)} · {daysLeft(f)} days left
                  </span>
                  {!multiple ? (
                    <button type="button" className="vyGo mfUse" onClick={() => void use([f])} disabled={Boolean(busy)}>
                      Use
                    </button>
                  ) : null}
                </li>
              ))}
            </ul>
          ) : null}
          {multiple && files?.length ? (
            <button type="button" className="vyGo" onClick={() => void use(files.filter((f) => chosen.includes(f.id)))} disabled={!chosen.length || Boolean(busy)}>
              Use {chosen.length || ""} chosen
            </button>
          ) : null}
          {busy ? <p className="vyHint">{busy}</p> : null}
        </div>
      ) : null}
    </>
  );
}
