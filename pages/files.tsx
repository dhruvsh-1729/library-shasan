import Head from "next/head";
import Link from "next/link";
import { useCallback, useEffect, useState } from "react";
import type { GetServerSideProps } from "next";
import { getServerSession } from "next-auth/next";
import { authOptions } from "@/lib/auth-options";
import { AppNav } from "@/components/AppNav";
import { CHANGED, type Folder, type MyFile, daysLeft, deleteMyFile, keepFile, listMyFiles, sizeText } from "@/lib/user-files-browser";

// My files (Pooja ben for Maharaj Saheb, 2 Dec 2026): what this login has
// uploaded on any device, the pages cut while working, and the finished files
// gathered in one place to print. Everything is kept 28 days, then deleted.

const FOLDERS: Array<{ key: Folder; label: string; hint: string }> = [
  { key: "upload", label: "Uploaded", hint: "Box files, APC files and PDFs chosen on any of your devices. Use them in Anuvaad; they are not downloaded." },
  { key: "parts", label: "Parts", hint: "Pages cut from a book or a file while working." },
  { key: "ready", label: "Ready", hint: "Finished anuvaad and granth-page files, to download and print." },
];

function when(iso: string) {
  return new Date(iso).toLocaleString("en-IN", { day: "numeric", month: "short", hour: "2-digit", minute: "2-digit" });
}

export default function FilesPage() {
  const [folder, setFolder] = useState<Folder>("upload");
  const [files, setFiles] = useState<MyFile[] | null>(null);
  const [error, setError] = useState("");
  const [busy, setBusy] = useState("");

  const load = useCallback(() => {
    listMyFiles()
      .then((list) => {
        setFiles(list);
        setError("");
      })
      .catch((e) => setError(e instanceof Error ? e.message : "Your files could not be listed."));
  }, []);

  useEffect(() => {
    load();
    window.addEventListener(CHANGED, load);
    // another device may add files: look again when the page comes back into view
    const onShow = () => document.visibilityState === "visible" && load();
    document.addEventListener("visibilitychange", onShow);
    return () => {
      window.removeEventListener(CHANGED, load);
      document.removeEventListener("visibilitychange", onShow);
    };
  }, [load]);

  async function upload(list: FileList | null) {
    if (!list?.length) return;
    let failed = 0;
    for (const [i, f] of Array.from(list).entries()) {
      setBusy(`Uploading ${i + 1} of ${list.length}: ${f.name}…`);
      if (!(await keepFile(f, f.name, "upload"))) failed += 1;
    }
    setBusy("");
    setError(failed ? `${failed} file(s) could not be uploaded (PDF, JPG or PNG up to 64 MB).` : "");
    setFolder("upload");
  }

  async function download(f: MyFile) {
    setBusy(`Downloading ${f.name}…`);
    try {
      const res = await fetch(`/api/files/${encodeURIComponent(f.id)}?download=1`);
      if (!res.ok) throw new Error((await res.json().catch(() => ({}))).error || "The file could not be downloaded.");
      // straight to the device, not kept a second time
      const a = document.createElement("a");
      a.href = URL.createObjectURL(await res.blob());
      a.download = f.name;
      document.body.appendChild(a);
      a.click();
      a.remove();
    } catch (e) {
      setError(e instanceof Error ? e.message : "The file could not be downloaded.");
    } finally {
      setBusy("");
    }
  }

  async function remove(f: MyFile) {
    setBusy(`Removing ${f.name}…`);
    await deleteMyFile(f.id);
    setBusy("");
  }

  const shown = (files ?? []).filter((f) => f.folder === folder);
  const current = FOLDERS.find((x) => x.key === folder)!;

  return (
    <>
      <Head>
        <title>My files</title>
      </Head>
      <div className="vyShell anShell">
        <header className="chTop">
          <strong className="chBrand">My files</strong>
          <AppNav current="anuvaad" />
        </header>
        <main className="vyMain">
          <section className="vyForm exStep mfPage">
            <p className="vyHint">
              Files here are on every device where you sign in with this login, for 28 days. After that they are deleted by themselves.
            </p>
            <div className="mfTabs" role="tablist">
              {FOLDERS.map((x) => (
                <button key={x.key} type="button" role="tab" aria-selected={folder === x.key} className={`anChip${folder === x.key ? " isOn" : ""}`} onClick={() => setFolder(x.key)}>
                  {x.label} {files ? `(${files.filter((f) => f.folder === x.key).length})` : ""}
                </button>
              ))}
            </div>
            <p className="vyHint">{current.hint}</p>
            {folder === "upload" ? (
              <label className="vyGo mfUpload">
                Upload files
                <input type="file" accept="application/pdf,image/jpeg,image/png" multiple hidden onChange={(e) => void upload(e.target.files).then(() => (e.target.value = ""))} />
              </label>
            ) : null}
            {busy ? <p className="vyHint">{busy}</p> : null}
            {error ? <p className="vyError">{error}</p> : null}
            {files === null && !error ? <p className="vyHint">Loading…</p> : null}
            {files && !shown.length ? <p className="vyHint">Nothing here yet.</p> : null}
            {shown.length ? (
              <ul className="mfList">
                {shown.map((f) => (
                  <li key={f.id}>
                    <span className="mfName">{f.name}</span>
                    <span className="mfMeta">
                      {sizeText(f.size)} · {when(f.createdAt)} · {daysLeft(f)} days left
                    </span>
                    <span className="mfActions">
                      {f.folder === "upload" ? (
                        <Link className="vyLink" href={f.name.toLowerCase().includes("apc") ? "/anuvaad?mode=apc" : "/anuvaad?mode=box"}>
                          Use in Anuvaad
                        </Link>
                      ) : (
                        <button type="button" className="vyLink" onClick={() => void download(f)} disabled={Boolean(busy)}>
                          Download
                        </button>
                      )}
                      <button type="button" className="exGhost" onClick={() => void remove(f)} disabled={Boolean(busy)}>
                        Remove
                      </button>
                    </span>
                  </li>
                ))}
              </ul>
            ) : null}
          </section>
        </main>
      </div>
    </>
  );
}

export const getServerSideProps: GetServerSideProps = async (ctx) => {
  const session = await getServerSession(ctx.req, ctx.res, authOptions);
  if (!session?.user || session.user.status !== "approved") {
    return { redirect: { destination: `/auth/signin?callbackUrl=${encodeURIComponent(ctx.resolvedUrl || "/files")}`, permanent: false } };
  }
  return { props: {} };
};
