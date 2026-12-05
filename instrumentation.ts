// Runs once when the server starts. My files (lib/user-files) are deleted 28
// days after upload: the sweep also runs whenever someone lists their files,
// but this hourly timer deletes them even when nobody opens the page.

export async function register() {
  if (process.env.NEXT_RUNTIME !== "nodejs") return;
  const { sweepExpired } = await import("@/lib/user-files");
  const run = () => void sweepExpired(true);
  setTimeout(run, 60_000);
  setInterval(run, 3_600_000).unref?.();
}
