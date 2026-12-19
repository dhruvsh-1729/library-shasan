// The new anuvaad of every row of a box run again, with a stronger model, in
// one call per row, checked for being cut off. 19 Dec 2026: a by-eye review of
// the rows made with the default model found most of them cut off part-way or
// with the meaning turned round (नोआगमतः → "આગમથી નહીં", एगूणवीसं → 21), and
// Maharaj Saheb wants the anuvaad without mistakes.
//
//   npx tsx --env-file=.env scripts/anuvaad_new_again.ts <out.pdf>   (reads/writes <out.pdf>.rows.json → <out.pdf>.new.json)

import { existsSync, readFileSync, writeFileSync } from "node:fs";

const MODEL = process.env.ANUVAAD_AGAIN_MODEL || "anthropic/claude-opus-5.5";
const PARALLEL = Number(process.env.ANUVAAD_PARALLEL) || 8;
const made = process.argv[2];

const SYSTEM = `You translate Jain scripture into Gujarati for a Jain sadhvi (Maharaj Saheb) who prints and studies it. The text you get is Sanskrit or Ardhamagadhi/Maharashtri Prakrit written in Devanagari (never read it as Hindi), sometimes with its tika, sometimes old Gujarati.

Give a complete, faithful Gujarati anuvaad of the WHOLE text, in order, sentence by sentence:
- Nothing left out (every gatha, every sentence of the tika, every name and number exactly as in the text: एगूणवीसं is 19, not 21), nothing added: no commentary, no explanation beyond what the text says, no summary at the end.
- Read Jain technical terms the way the tradition does (नोआगमतः = નોઆગમથી, भावमङ्गलम् = ભાવમંગલ, निर्युक्ति, भाष्य, चूर्णि, अनुयोग, श्रुतस्कन्ध, अध्ययन, उद्देशक, निक्षेप, द्रव्य/भाव, प्रायश्चित्त terms like अनुद्घातिक, परिहारस्थान …); keep proper names (Vajraswami, Aryarakshit …) as names.
- Gujarati as Maharaj Saheb writes it: connected prose (કારણ કે, પરંતુ, અર્થાત્, તેથી), no stacked synonyms in brackets, no invented headings or labels, no markdown symbols (no **, no #, no bullets).
- Do not repeat the Sanskrit/Prakrit text itself. Where a gatha ends, you may end its Gujarati with its number as printed, e.g. (૨૭૫૯).
- Words the text leaves out with "...." are not translated; just continue.
- If the text is already Gujarati (an old sajjhay or stavan), give its meaning in plain modern Gujarati prose.

Output only the Gujarati anuvaad: plain paragraphs, one per line, nothing before or after.`;

type Row = { sr: string; vishay?: string; granth: string; shastraPath: string; aiMarkup?: string };

async function call(user: string, maxTokens: number) {
  const res = await fetch("https://openrouter.ai/api/v1/chat/completions", {
    method: "POST",
    headers: { Authorization: `Bearer ${process.env.OPENROUTER_API_KEY}`, "Content-Type": "application/json" },
    body: JSON.stringify({ model: MODEL, temperature: 0, max_tokens: maxTokens, messages: [{ role: "system", content: SYSTEM }, { role: "user", content: user }] }),
  });
  const body = (await res.json().catch(() => null)) as { choices?: Array<{ message?: { content?: string }; finish_reason?: string }>; error?: { message?: string } } | null;
  const choice = body?.choices?.[0];
  if (!res.ok || !choice?.message?.content?.trim()) throw new Error(`${res.status} ${body?.error?.message ?? "no answer"}`);
  return { text: choice.message.content.trim(), cut: choice.finish_reason === "length" };
}

async function translate(row: Row) {
  const user = `Vishay: ${row.vishay ?? ""}\nGranth (as the box names it): ${row.granth}\n\nText:\n${row.shastraPath.replace(/\s+/g, " ").trim()}`;
  let maxTokens = 12000;
  for (let attempt = 0; attempt < 6; attempt += 1) {
    try {
      const { text, cut } = await call(user, maxTokens);
      if (cut) {
        maxTokens = 32000;
        continue;
      }
      const lines = text.split("\n").map((l) => l.replace(/^[#*\-\s>]+/, "").replace(/\*\*/g, "").trim()).filter(Boolean);
      return lines.join("\n");
    } catch (error) {
      console.error(`  Sr ${row.sr}: ${error instanceof Error ? error.message : error} (try ${attempt + 1})`);
      await new Promise((r) => setTimeout(r, 4000 * (attempt + 1)));
    }
  }
  return null;
}

async function main() {
  const saved = JSON.parse(readFileSync(`${made}.rows.json`, "utf8")) as { rows: Array<Row | null> };
  const outPath = `${made}.new.json`;
  const out: Record<string, string> = existsSync(outPath) ? JSON.parse(readFileSync(outPath, "utf8")) : {};
  const queue = saved.rows.map((r, k) => k).filter((k) => saved.rows[k] && !out[k]);
  console.error(`${made}: ${queue.length} rows to translate with ${MODEL}`);
  await Promise.all(
    Array.from({ length: PARALLEL }, async () => {
      for (let k = queue.shift(); k !== undefined; k = queue.shift()) {
        const row = saved.rows[k]!;
        const text = await translate(row);
        if (!text) {
          console.error(`  Sr ${row.sr}: FAILED`);
          continue;
        }
        out[k] = `(નવો અનુવાદ${row.granth ? `: ${row.granth.replace(/\s+/g, " ").trim()}` : ""})\n${text}`;
        writeFileSync(outPath, JSON.stringify(out, null, 1));
        console.error(`  Sr ${row.sr} done`);
      }
    })
  );
  console.error(`wrote ${outPath}: ${Object.keys(out).length} rows`);
}

main().catch((e) => {
  console.error(e);
  process.exit(1);
});
